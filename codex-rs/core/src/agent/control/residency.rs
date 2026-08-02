use super::AgentControl;
use crate::agent::AgentStatus;
use crate::codex_thread::CodexThread;
use crate::config::Config;
use crate::thread_manager::ThreadManagerState;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionSource;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::OwnedMutexGuard;
use tracing::warn;

#[derive(Default)]
pub(super) struct V2Residency {
    state: Mutex<V2ResidencyState>,
}

#[derive(Default)]
struct V2ResidencyState {
    residents: VecDeque<ThreadId>,
    evicting: HashSet<ThreadId>,
    pending_slots: usize,
    transition_gates: HashMap<ThreadId, Weak<AsyncMutex<()>>>,
}

/// Exclusive custody of one resident while it is loaded or activated.
///
/// Callers that will submit work keep this guard from before the load check until the submission
/// has entered the thread's queue. Eviction uses the same guard for its final unloadability check,
/// shutdown, and removal.
/// Exclusive custody of one V2 agent runtime transition.
///
/// Work delivery and runtime eviction hold the same guard from the final
/// loaded-state check through queue admission or shutdown, respectively.
pub struct V2AgentTransitionGuard {
    thread_id: ThreadId,
    _guard: OwnedMutexGuard<()>,
}

/// Exclusive transition custody for a fixed set of V2 agent thread IDs.
///
/// Acquisition never waits for one thread while retaining another thread's
/// guard, which keeps this safe against residency eviction's nested target and
/// candidate transitions.
pub struct V2AgentSubtreeTransitionGuard {
    _guards: Vec<OwnedMutexGuard<()>>,
}

impl V2AgentTransitionGuard {
    pub(super) fn thread_id(&self) -> ThreadId {
        self.thread_id
    }
}

pub(super) struct V2ResidencySlot {
    residency: Arc<V2Residency>,
    active: bool,
}

struct V2EvictionCandidate {
    residency: Arc<V2Residency>,
    thread_id: ThreadId,
    active: bool,
}

impl V2EvictionCandidate {
    fn removed(mut self) {
        self.residency
            .finish_eviction(self.thread_id, /*restore*/ false);
        self.active = false;
    }

    fn restore(mut self) {
        self.residency
            .finish_eviction(self.thread_id, /*restore*/ true);
        self.active = false;
    }
}

impl Drop for V2EvictionCandidate {
    fn drop(&mut self) {
        if self.active {
            self.residency
                .finish_eviction(self.thread_id, /*restore*/ true);
        }
    }
}

impl V2ResidencySlot {
    pub(super) fn commit(mut self, thread_id: ThreadId) {
        self.residency.commit_slot(thread_id);
        self.active = false;
    }
}

impl Drop for V2ResidencySlot {
    fn drop(&mut self) {
        if self.active {
            self.residency.release_pending_slot();
        }
    }
}

impl AgentControl {
    pub(super) async fn reserve_v2_residency_slot(
        &self,
        state: &Arc<ThreadManagerState>,
        config: &Config,
        protected_thread_id: Option<ThreadId>,
    ) -> CodexResult<V2ResidencySlot> {
        let capacity = config
            .effective_agent_max_threads(MultiAgentVersion::V2)
            .unwrap_or(usize::MAX);
        Arc::clone(&self.v2_residency)
            .reserve_slot(state, capacity, protected_thread_id)
            .await
    }

    pub(super) async fn touch_loaded_v2_residency(
        &self,
        state: &Arc<ThreadManagerState>,
        thread_id: ThreadId,
    ) {
        if let Ok(thread) = state.get_thread(thread_id).await
            && is_resident_candidate(thread.as_ref())
        {
            self.v2_residency.touch(thread_id);
        }
    }

    pub(super) fn forget_v2_residency(&self, thread_id: ThreadId) {
        self.v2_residency.remove(thread_id);
    }
}

impl V2Residency {
    async fn reserve_slot(
        self: Arc<Self>,
        manager: &Arc<ThreadManagerState>,
        capacity: usize,
        protected_thread_id: Option<ThreadId>,
    ) -> CodexResult<V2ResidencySlot> {
        // A terminal resident still owns its thread runtime until eviction. Reclaim every
        // unloadable runtime before admitting another resident, even when the logical residency
        // limit has spare capacity.
        while self
            .try_unload_one_resident(manager, protected_thread_id)
            .await
        {}
        loop {
            if self.try_reserve_pending_slot(capacity) {
                return Ok(V2ResidencySlot {
                    residency: self,
                    active: true,
                });
            }
            if !self
                .try_unload_one_resident(manager, protected_thread_id)
                .await
            {
                return Err(CodexErr::new(CodexErrorDetails::AgentLimitReached {
                    max_threads: capacity,
                }));
            }
        }
    }

    fn try_reserve_pending_slot(&self, capacity: usize) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .residents
            .len()
            .saturating_add(state.evicting.len())
            .saturating_add(state.pending_slots)
            >= capacity
        {
            return false;
        }
        state.pending_slots += 1;
        true
    }

    async fn try_unload_one_resident(
        self: &Arc<Self>,
        manager: &Arc<ThreadManagerState>,
        protected_thread_id: Option<ThreadId>,
    ) -> bool {
        let candidates_to_scan = self.resident_count();
        for _ in 0..candidates_to_scan {
            let Some(candidate) = self.pop_lru_candidate(protected_thread_id) else {
                return false;
            };
            let candidate_thread_id = candidate.thread_id;
            let _transition = self.activate(candidate_thread_id).await;
            let Some(candidate_thread) = manager
                .get_thread(candidate_thread_id)
                .await
                .ok()
                .filter(|thread| is_resident_candidate(thread))
            else {
                candidate.removed();
                continue;
            };
            if !is_unloadable(candidate_thread.as_ref()).await {
                candidate.restore();
                continue;
            }
            candidate_thread.ensure_rollout_materialized().await;
            if let Err(err) = candidate_thread.shutdown_and_wait().await {
                warn!(
                    "failed to shut down v2 resident thread before unloading {candidate_thread_id}: {err}"
                );
                candidate.restore();
                continue;
            }
            let _ = manager.remove_thread(&candidate_thread_id).await;
            candidate.removed();
            return true;
        }
        false
    }

    pub(super) async fn activate(&self, thread_id: ThreadId) -> V2AgentTransitionGuard {
        let gate = self.transition_gate(thread_id);
        V2AgentTransitionGuard {
            thread_id,
            _guard: gate.lock_owned().await,
        }
    }

    pub(super) async fn activate_subtree(
        &self,
        mut thread_ids: Vec<ThreadId>,
    ) -> V2AgentSubtreeTransitionGuard {
        thread_ids.sort_by_key(ToString::to_string);
        thread_ids.dedup();
        let gates = thread_ids
            .into_iter()
            .map(|thread_id| self.transition_gate(thread_id))
            .collect::<Vec<_>>();

        loop {
            let mut guards = Vec::with_capacity(gates.len());
            let mut busy_gate = None;
            for gate in &gates {
                match Arc::clone(gate).try_lock_owned() {
                    Ok(guard) => guards.push(guard),
                    Err(_) => {
                        busy_gate = Some(Arc::clone(gate));
                        break;
                    }
                }
            }
            if let Some(busy_gate) = busy_gate {
                drop(guards);
                drop(busy_gate.lock_owned().await);
                tokio::task::yield_now().await;
                continue;
            }
            return V2AgentSubtreeTransitionGuard { _guards: guards };
        }
    }

    fn transition_gate(&self, thread_id: ThreadId) -> Arc<AsyncMutex<()>> {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .transition_gates
                .retain(|_, gate| gate.strong_count() > 0);
            match state
                .transition_gates
                .get(&thread_id)
                .and_then(Weak::upgrade)
            {
                Some(gate) => gate,
                None => {
                    let gate = Arc::new(AsyncMutex::new(()));
                    state
                        .transition_gates
                        .insert(thread_id, Arc::downgrade(&gate));
                    gate
                }
            }
        }
    }

    fn resident_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .residents
            .len()
    }

    fn pop_lru_candidate(
        self: &Arc<Self>,
        protected_thread_id: Option<ThreadId>,
    ) -> Option<V2EvictionCandidate> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let candidates_to_scan = state.residents.len();
        for _ in 0..candidates_to_scan {
            let candidate_thread_id = state.residents.pop_front()?;
            if Some(candidate_thread_id) == protected_thread_id {
                state.residents.push_back(candidate_thread_id);
                continue;
            }
            state.evicting.insert(candidate_thread_id);
            return Some(V2EvictionCandidate {
                residency: Arc::clone(self),
                thread_id: candidate_thread_id,
                active: true,
            });
        }
        None
    }

    fn finish_eviction(&self, thread_id: ThreadId, restore: bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.evicting.remove(&thread_id) && restore {
            touch_resident(&mut state.residents, thread_id);
        }
    }

    fn touch(&self, thread_id: ThreadId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // An activation can acquire the transition gate just before an eviction selects the
        // same resident. Leave the in-flight marker authoritative; the blocked eviction will
        // restore and touch the resident after its final recheck observes the activation.
        if !state.evicting.contains(&thread_id) {
            touch_resident(&mut state.residents, thread_id);
        }
    }

    fn remove(&self, thread_id: ThreadId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .residents
            .retain(|resident_thread_id| *resident_thread_id != thread_id);
        state.evicting.remove(&thread_id);
    }

    fn commit_slot(&self, thread_id: ThreadId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending_slots = state.pending_slots.saturating_sub(1);
        touch_resident(&mut state.residents, thread_id);
    }

    fn release_pending_slot(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending_slots = state.pending_slots.saturating_sub(1);
    }
}

fn touch_resident(residents: &mut VecDeque<ThreadId>, thread_id: ThreadId) {
    residents.retain(|resident_thread_id| *resident_thread_id != thread_id);
    residents.push_back(thread_id);
}

fn is_resident_candidate(thread: &CodexThread) -> bool {
    thread.multi_agent_version() == Some(MultiAgentVersion::V2)
        && is_v2_resident_session_source(&thread.session_source)
}

pub(super) fn is_v2_resident_session_source(session_source: &SessionSource) -> bool {
    matches!(session_source, SessionSource::SubAgent(_))
}

async fn is_unloadable(thread: &CodexThread) -> bool {
    matches!(
        thread.agent_status().await,
        AgentStatus::Completed(_) | AgentStatus::Errored(_) | AgentStatus::Interrupted
    ) && !thread.has_active_turn_or_pending_mailbox_input().await
}

#[cfg(test)]
#[path = "residency_tests.rs"]
mod tests;
