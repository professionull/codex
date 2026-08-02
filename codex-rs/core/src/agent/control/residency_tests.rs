use super::V2Residency;
use crate::StartThreadOptions;
use crate::ThreadManager;
use crate::agent::AgentControl;
use crate::agent::AgentStatus;
use crate::codex_thread::CodexThread;
use crate::config::Config;
use crate::config::test_config;
use crate::thread_manager::ThreadManagerState;
use codex_features::Feature;
use codex_login::CodexAuth;
use codex_protocol::AgentPath;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadSource;
use codex_protocol::protocol::TurnAbortReason;
use codex_protocol::protocol::TurnAbortedEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use pretty_assertions::assert_eq;
use std::sync::Arc;
use tokio::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn activation_custody_blocks_eviction_until_delivery_is_visible() {
    let mut config = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control.upgrade().expect("thread manager should be live");
    let slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("resident slot");
    let worker =
        spawn_v2_subagent(&control, &state, config.clone(), root.thread_id, "worker").await;
    slot.commit(worker.thread_id);
    mark_thread_completed(worker.thread.as_ref()).await;

    let activation = control
        .activate_v2_agent(config.clone(), worker.thread_id)
        .await
        .expect("activate loaded worker");
    let eviction_control = control.clone();
    let eviction_state = Arc::clone(&state);
    let eviction_config = config.clone();
    let eviction = tokio::spawn(async move {
        eviction_control
            .reserve_v2_residency_slot(
                &eviction_state,
                &eviction_config,
                /*protected_thread_id*/ None,
            )
            .await
    });

    timeout(Duration::from_secs(2), async {
        while control.v2_residency.resident_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("eviction should select the worker before waiting for activation custody");
    match control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
    {
        Err(err) => assert!(matches!(
            err.details(),
            CodexErrorDetails::AgentLimitReached { max_threads: 1 }
        )),
        Ok(_) => panic!("a second reservation must count the runtime being evicted"),
    }
    worker
        .thread
        .session
        .input_queue
        .enqueue_mailbox_communication(
            InterAgentCommunication::new(
                AgentPath::root(),
                AgentPath::try_from("/root/worker").expect("worker path"),
                Vec::new(),
                "delivery won the transition".to_string(),
                /*trigger_turn*/ false,
            ),
            /*parent_turn_id*/ None,
        )
        .await;
    drop(activation);

    let err = match eviction.await.expect("eviction task should finish") {
        Err(err) => err,
        Ok(_) => panic!("pending delivery should make the only resident non-evictable"),
    };
    assert!(matches!(
        err.details(),
        CodexErrorDetails::AgentLimitReached { max_threads: 1 }
    ));
    assert!(manager.get_thread(worker.thread_id).await.is_ok());
    assert!(
        worker
            .thread
            .session
            .input_queue
            .has_pending_mailbox_items()
            .await
    );
}

#[tokio::test]
async fn activation_custody_is_scoped_per_thread() {
    let residency = V2Residency::default();
    let first = residency.activate(ThreadId::new()).await;
    let second = timeout(Duration::from_secs(1), residency.activate(ThreadId::new()))
        .await
        .expect("an unrelated thread activation must not wait for the first");

    drop((first, second));
}

#[tokio::test]
async fn subtree_custody_never_waits_while_holding_another_thread() {
    let residency = Arc::new(V2Residency::default());
    let mut thread_ids = [ThreadId::new(), ThreadId::new()];
    thread_ids.sort_by_key(ToString::to_string);
    let [first_thread_id, busy_thread_id] = thread_ids;
    let busy = residency.activate(busy_thread_id).await;
    let subtree_residency = Arc::clone(&residency);
    let subtree = tokio::spawn(async move {
        subtree_residency
            .activate_subtree(vec![first_thread_id, busy_thread_id])
            .await
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    let first = timeout(Duration::from_secs(1), residency.activate(first_thread_id))
        .await
        .expect("subtree acquisition must release earlier guards before waiting");
    drop(first);
    drop(busy);
    drop(
        timeout(Duration::from_secs(1), subtree)
            .await
            .expect("subtree custody should finish after the busy thread releases")
            .expect("subtree custody task should not panic"),
    );
}

#[tokio::test]
async fn residency_slot_reservation_eagerly_unloads_all_terminal_v2_agents_below_capacity() {
    let mut config = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.multi_agent_v2.max_concurrent_threads_per_session = 10;
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control.upgrade().expect("thread manager should be live");

    let first_slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("first resident slot");
    let first =
        spawn_v2_subagent(&control, &state, config.clone(), root.thread_id, "worker-1").await;
    first_slot.commit(first.thread_id);

    let second_slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("second resident slot");
    let second =
        spawn_v2_subagent(&control, &state, config.clone(), root.thread_id, "worker-2").await;
    second_slot.commit(second.thread_id);
    mark_thread_completed(first.thread.as_ref()).await;
    mark_thread_completed(second.thread.as_ref()).await;

    let third_slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("third resident slot should evict all terminal agents below capacity");
    assert_eq!(first.thread.agent_status().await, AgentStatus::Shutdown);
    assert_eq!(second.thread.agent_status().await, AgentStatus::Shutdown);
    for evicted_thread_id in [first.thread_id, second.thread_id] {
        match manager.get_thread(evicted_thread_id).await {
            Err(err) => match err.details() {
                CodexErrorDetails::ThreadNotFound(thread_id) => {
                    assert_eq!(*thread_id, evicted_thread_id);
                }
                _ => panic!("expected evicted thread to be missing, got {err:?}"),
            },
            Ok(_) => panic!("expected evicted thread to be missing"),
        }
    }
    let third = spawn_v2_subagent(&control, &state, config, root.thread_id, "worker-3").await;
    third_slot.commit(third.thread_id);

    assert!(manager.get_thread(root.thread_id).await.is_ok());
    assert!(manager.get_thread(third.thread_id).await.is_ok());
}

#[tokio::test]
async fn interrupted_v2_agent_is_lost_after_residency_eviction() {
    let mut config = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control.upgrade().expect("thread manager should be live");

    let first_slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("first resident slot");
    let first =
        spawn_v2_subagent(&control, &state, config.clone(), root.thread_id, "worker-1").await;
    first_slot.commit(first.thread_id);
    mark_thread_interrupted(first.thread.as_ref()).await;

    let second_slot = control
        .reserve_v2_residency_slot(&state, &config, /*protected_thread_id*/ None)
        .await
        .expect("second resident slot should evict the first interrupted idle agent");
    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
    let second =
        spawn_v2_subagent(&control, &state, config.clone(), root.thread_id, "worker-2").await;
    second_slot.commit(second.thread_id);
    mark_thread_completed(second.thread.as_ref()).await;

    let err = match control.activate_v2_agent(config, first.thread_id).await {
        Err(err) => err,
        Ok(_) => panic!("evicted interrupted agent should stay lost"),
    };
    match err.details() {
        CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
        _ => panic!("expected ThreadNotFound, got {err:?}"),
    }

    assert!(manager.get_thread(root.thread_id).await.is_ok());
    assert!(manager.get_thread(second.thread_id).await.is_ok());
    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
}

async fn spawn_v2_subagent(
    control: &AgentControl,
    state: &Arc<ThreadManagerState>,
    config: Config,
    parent_thread_id: ThreadId,
    label: &str,
) -> crate::thread_manager::NewThread {
    state
        .spawn_new_thread_with_source(
            config,
            control.clone(),
            SessionSource::SubAgent(SubAgentSource::Other(label.to_string())),
            /*history_mode*/ None,
            Some(parent_thread_id),
            /*forked_from_thread_id*/ None,
            Some(ThreadSource::Subagent),
            /*metrics_service_name*/ None,
            /*inherited_environments*/ None,
            /*inherited_exec_policy*/ None,
            /*environments*/ None,
        )
        .await
        .expect("spawn v2 subagent")
}

async fn mark_thread_completed(thread: &CodexThread) {
    let turn = thread.session.new_default_turn().await;
    thread
        .session
        .send_event(
            turn.as_ref(),
            EventMsg::TurnComplete(TurnCompleteEvent {
                turn_id: turn.sub_id.clone(),
                started_at: None,
                last_agent_message: Some("done".to_string()),
                error: None,
                completed_at: None,
                duration_ms: None,
                time_to_first_token_ms: None,
            }),
        )
        .await;
    clear_active_turn(thread).await;
}

async fn mark_thread_interrupted(thread: &CodexThread) {
    let turn = thread.session.new_default_turn().await;
    thread
        .session
        .send_event(
            turn.as_ref(),
            EventMsg::TurnAborted(TurnAbortedEvent {
                turn_id: Some(turn.sub_id.clone()),
                started_at: None,
                reason: TurnAbortReason::Interrupted,
                completed_at: None,
                duration_ms: None,
            }),
        )
        .await;
    clear_active_turn(thread).await;
}

async fn clear_active_turn(thread: &CodexThread) {
    // The fixture has no task runner to clear the turn after the terminal event.
    *thread.session.active_turn.lock().await = None;
}
