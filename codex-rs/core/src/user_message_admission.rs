use codex_protocol::error::Result as CodexResult;
use std::collections::HashMap;
use std::sync::Mutex;
use tokio::sync::oneshot;

/// The turn that accepted a submitted user message.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UserMessageAdmission {
    /// Core installed a new turn for the submitted message.
    Started { turn_id: String },
    /// Core accepted the submitted message into an already-running turn.
    Steered { turn_id: String },
}

#[derive(Default)]
pub(crate) struct PendingUserMessageAdmissions {
    pending: Mutex<HashMap<String, oneshot::Sender<CodexResult<UserMessageAdmission>>>>,
    #[cfg(test)]
    admission_gate: tokio::sync::Mutex<()>,
    #[cfg(test)]
    committed_count: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    observed_parent_turn_ids: Mutex<Vec<Option<String>>>,
}

impl PendingUserMessageAdmissions {
    pub(crate) fn register(
        &self,
        submission_id: String,
    ) -> (
        PendingUserMessageAdmissionGuard<'_>,
        oneshot::Receiver<CodexResult<UserMessageAdmission>>,
    ) {
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(submission_id.clone(), sender);
        (
            PendingUserMessageAdmissionGuard {
                admissions: self,
                submission_id,
                committed: false,
            },
            receiver,
        )
    }

    pub(crate) fn complete(
        &self,
        submission_id: &str,
        admission: CodexResult<UserMessageAdmission>,
    ) {
        let admission_sender = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(submission_id);
        if let Some(sender) = admission_sender {
            let _ = sender.send(admission);
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    #[cfg(test)]
    pub(crate) async fn hold_admission_for_test(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.admission_gate.lock().await
    }

    #[cfg(test)]
    pub(crate) fn committed_count_for_test(&self) -> usize {
        self.committed_count
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn record_parent_turn_id_for_test(&self, parent_turn_id: Option<String>) {
        self.observed_parent_turn_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(parent_turn_id);
    }

    #[cfg(test)]
    pub(crate) fn observed_parent_turn_ids_for_test(&self) -> Vec<Option<String>> {
        self.observed_parent_turn_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn remove(&self, submission_id: &str) {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(submission_id);
    }
}

pub(crate) struct PendingUserMessageAdmissionGuard<'a> {
    admissions: &'a PendingUserMessageAdmissions,
    submission_id: String,
    committed: bool,
}

impl PendingUserMessageAdmissionGuard<'_> {
    /// Transfer ownership of the marker to the target session after the
    /// submission has entered its channel. Handler completion removes it.
    pub(crate) fn commit(mut self) {
        self.committed = true;
        #[cfg(test)]
        self.admissions
            .committed_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Drop for PendingUserMessageAdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.admissions.remove(&self.submission_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_admission_survives_waiter_cancellation_until_handler_completion() {
        let admissions = PendingUserMessageAdmissions::default();
        let (pending, receiver) = admissions.register("submission".to_string());
        pending.commit();
        drop(receiver);

        assert!(admissions.has_pending());
        admissions.complete(
            "submission",
            Ok(UserMessageAdmission::Started {
                turn_id: "turn".to_string(),
            }),
        );
        assert!(!admissions.has_pending());
    }

    #[test]
    fn uncommitted_admission_is_removed_when_send_does_not_complete() {
        let admissions = PendingUserMessageAdmissions::default();
        let (pending, _receiver) = admissions.register("submission".to_string());
        drop(pending);

        assert!(!admissions.has_pending());
    }
}
