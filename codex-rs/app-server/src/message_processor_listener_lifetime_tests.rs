use super::ConnectionSessionState;
use super::MessageProcessor;
use super::MessageProcessorArgs;
use crate::analytics_utils::analytics_events_client_from_config;
use crate::config_manager::ConfigManager;
use crate::outgoing_message::ConnectionId;
use crate::outgoing_message::OutgoingEnvelope;
use crate::outgoing_message::OutgoingMessage;
use crate::outgoing_message::OutgoingMessageSender;
use crate::transport::AppServerTransport;
use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::write_models_cache;
use codex_analytics::AppServerRpcTransport;
use codex_app_server_protocol::ClientInfo;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::InitializeCapabilities;
use codex_app_server_protocol::InitializeParams;
use codex_app_server_protocol::InitializeResponse;
use codex_app_server_protocol::JSONRPCRequest;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::ThreadLoadedListParams;
use codex_app_server_protocol::ThreadLoadedListResponse;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadStatus;
use codex_app_server_protocol::ThreadUnsubscribeParams;
use codex_app_server_protocol::ThreadUnsubscribeResponse;
use codex_app_server_protocol::ThreadUnsubscribeStatus;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput;
use codex_arg0::Arg0DispatchPaths;
use codex_config::CloudConfigBundleLoader;
use codex_config::LoaderOverrides;
use codex_core::config::Config;
use codex_core::config::ConfigBuilder;
use codex_exec_server::EnvironmentManager;
use codex_feedback::CodexFeedback;
use codex_login::AuthManager;
use codex_protocol::ThreadId;
use codex_protocol::protocol::AgentStatus;
use codex_protocol::protocol::SessionSource;
use core_test_support::responses;
use serde_json::json;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::mpsc;
use wiremock::MockServer;

const TEST_CONNECTION_ID: ConnectionId = ConnectionId(11);
const PARENT_ONE: &str = "spawn the first listener lifetime worker";
const CHILD_ONE: &str = "complete the first listener lifetime task";
const CALL_ONE: &str = "spawn-listener-lifetime-worker-one";
const PARENT_TWO: &str = "spawn the second listener lifetime worker";
const CHILD_TWO: &str = "complete the second listener lifetime task";
const CALL_TWO: &str = "spawn-listener-lifetime-worker-two";
const WARM_ROOT_PROMPT: &str = "spawn the warm-root lifetime worker";
const WARM_CHILD_PROMPT: &str = "complete the warm-root lifetime task";
const WARM_CALL_ID: &str = "spawn-warm-root-lifetime-worker";
const CONSUME_COMPLETION_PROMPT: &str = "consume the queued child completion";

struct LifecycleHarness {
    _server: MockServer,
    _codex_home: TempDir,
    processor: Arc<MessageProcessor>,
    outgoing_rx: mpsc::Receiver<OutgoingEnvelope>,
    session: Arc<ConnectionSessionState>,
}

impl LifecycleHarness {
    async fn new(server: MockServer) -> Result<Self> {
        let codex_home = TempDir::new()?;
        MockResponsesConfig::new(&server.uri())
            .with_model("gpt-5.4")
            .with_provider_config("supports_websockets = false")
            .with_extra_config("[features.multi_agent_v2]\nenabled = true")
            .write(codex_home.path())?;
        write_models_cache(codex_home.path())?;
        let config = Arc::new(
            ConfigBuilder::default()
                .codex_home(codex_home.path().to_path_buf())
                .build()
                .await?,
        );
        let (processor, outgoing_rx) = build_test_processor(config).await;
        let mut harness = Self {
            _server: server,
            _codex_home: codex_home,
            processor,
            outgoing_rx,
            session: Arc::new(ConnectionSessionState::new()),
        };

        let _: InitializeResponse = harness
            .request(ClientRequest::Initialize {
                request_id: RequestId::Integer(1),
                params: InitializeParams {
                    client_info: ClientInfo {
                        name: "listener-lifetime-tests".to_string(),
                        title: None,
                        version: "0.1.0".to_string(),
                    },
                    capabilities: Some(InitializeCapabilities {
                        experimental_api: true,
                        ..Default::default()
                    }),
                },
            })
            .await;
        harness
            .processor
            .connection_initialized(TEST_CONNECTION_ID, /*request_attestation*/ false)
            .await;

        Ok(harness)
    }

    async fn request<T>(&mut self, request: ClientRequest) -> T
    where
        T: serde::de::DeserializeOwned,
    {
        let request_id = match request.id() {
            RequestId::Integer(request_id) => *request_id,
            request_id => panic!("expected integer request id, got {request_id:?}"),
        };
        self.processor
            .process_request(
                TEST_CONNECTION_ID,
                request_from_client_request(request),
                &AppServerTransport::Stdio,
                Arc::clone(&self.session),
            )
            .await;
        read_response(&mut self.outgoing_rx, request_id).await
    }

    async fn start_turn(&mut self, request_id: i64, thread_id: &str, prompt: &str) {
        let _: TurnStartResponse = self
            .request(ClientRequest::TurnStart {
                request_id: RequestId::Integer(request_id),
                params: TurnStartParams {
                    thread_id: thread_id.to_string(),
                    input: vec![UserInput::Text {
                        text: prompt.to_string(),
                        text_elements: Vec::new(),
                    }],
                    ..Default::default()
                },
            })
            .await;
        read_turn_completed_notification(&mut self.outgoing_rx, thread_id).await;
    }

    async fn shutdown(self) {
        self.processor.shutdown_threads().await;
        self.processor.drain_background_tasks().await;
    }
}

#[test]
fn v2_eviction_releases_app_server_listener_thread_reference() -> Result<()> {
    run_current_thread_test_with_stack(
        "v2_eviction_releases_app_server_listener_thread_reference",
        async {
            let server = responses::start_mock_server().await;
            mount_spawn_sequence(&server, PARENT_ONE, CHILD_ONE, CALL_ONE, "one").await?;
            mount_spawn_sequence(&server, PARENT_TWO, CHILD_TWO, CALL_TWO, "two").await?;
            let mut harness = LifecycleHarness::new(server).await?;
            let ThreadStartResponse { thread, .. } = harness
                .request(ClientRequest::ThreadStart {
                    request_id: RequestId::Integer(2),
                    params: ThreadStartParams::default(),
                })
                .await;
            let root_thread_id = ThreadId::from_string(&thread.id)?;

            harness.start_turn(3, &thread.id, PARENT_ONE).await;
            let (thread_manager, thread_state_manager, thread_watch_manager) = harness
                .processor
                .thread_processor
                .listener_lifetime_test_handles();
            let first_child_id = thread_manager
                .list_thread_ids()
                .await
                .into_iter()
                .find(|thread_id| *thread_id != root_thread_id)
                .expect("first V2 child should remain resident after completing");
            let first_child = thread_manager.get_thread(first_child_id).await?;
            let first_child_weak = Arc::downgrade(&first_child);

            harness
                .processor
                .try_attach_thread_listener(first_child_id, vec![TEST_CONNECTION_ID])
                .await;
            assert!(
                thread_state_manager
                    .current_listener_command_tx(first_child_id)
                    .is_some(),
                "the first child should have an app-server listener before eviction"
            );
            drop(first_child);

            harness.start_turn(4, &thread.id, PARENT_TWO).await;

            assert!(
                !thread_manager
                    .list_thread_ids()
                    .await
                    .contains(&first_child_id),
                "V2 eviction should remove the first child from Core's loaded map"
            );
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let listener_released = thread_state_manager
                        .current_listener_command_tx(first_child_id)
                        .is_none();
                    let thread_released = first_child_weak.upgrade().is_none();
                    let shutdown_observed = thread_watch_manager
                        .loaded_status_for_thread(&first_child_id.to_string())
                        .await
                        == ThreadStatus::NotLoaded;
                    if listener_released && thread_released && shutdown_observed {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("evicted child listener should process shutdown and release its runtime");

            harness.shutdown().await;
            Ok(())
        },
    )
}

#[test]
fn warm_root_pressure_cascades_terminal_descendants_without_losing_history() -> Result<()> {
    run_current_thread_test_with_stack(
        "warm_root_pressure_cascades_terminal_descendants_without_losing_history",
        async {
            let server = responses::start_mock_server().await;
            mount_spawn_sequence(
                &server,
                WARM_ROOT_PROMPT,
                WARM_CHILD_PROMPT,
                WARM_CALL_ID,
                "warm_root",
            )
            .await?;
            mount_completion_consuming_turn(&server).await;
            let mut harness = LifecycleHarness::new(server).await?;
            let ThreadStartResponse { thread, .. } = harness
                .request(ClientRequest::ThreadStart {
                    request_id: RequestId::Integer(20),
                    params: ThreadStartParams::default(),
                })
                .await;
            let root_thread_id = ThreadId::from_string(&thread.id)?;
            harness.start_turn(21, &thread.id, WARM_ROOT_PROMPT).await;

            let (thread_manager, _, _) = harness
                .processor
                .thread_processor
                .listener_lifetime_test_handles();
            let child_thread_id = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(child_thread_id) = thread_manager
                        .list_thread_ids()
                        .await
                        .into_iter()
                        .find(|thread_id| *thread_id != root_thread_id)
                    {
                        break child_thread_id;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("V2 child should be created");
            let child_thread = thread_manager
                .get_thread(child_thread_id)
                .await
                .expect("created child should remain loaded");
            let root_runtime = thread_manager
                .get_thread(root_thread_id)
                .await
                .expect("warm root should remain loaded");
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let child_completed = matches!(
                        child_thread.agent_status().await,
                        AgentStatus::Completed(Some(ref message)) if message == "child complete"
                    );
                    let completion_visible = root_runtime
                        .has_active_turn_or_pending_mailbox_input()
                        .await;
                    if child_completed && completion_visible {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("child completion should enter the root mailbox before consumption");
            harness
                .start_turn(22, &thread.id, CONSUME_COMPLETION_PROMPT)
                .await;

            unsubscribe(&mut harness, 23, &thread.id).await;
            let _: ThreadResumeResponse = harness
                .request(ClientRequest::ThreadResume {
                    request_id: RequestId::Integer(24),
                    params: ThreadResumeParams {
                        thread_id: child_thread_id.to_string(),
                        ..Default::default()
                    },
                })
                .await;

            let mut filler_root_ids = Vec::new();
            for request_id in 25..28 {
                let ThreadStartResponse { thread, .. } = harness
                    .request(ClientRequest::ThreadStart {
                        request_id: RequestId::Integer(request_id),
                        params: ThreadStartParams::default(),
                    })
                    .await;
                unsubscribe(&mut harness, request_id + 20, &thread.id).await;
                filler_root_ids.push(thread.id);
            }

            let ThreadStartResponse {
                thread: first_pressure,
                ..
            } = harness
                .request(ClientRequest::ThreadStart {
                    request_id: RequestId::Integer(60),
                    params: ThreadStartParams::default(),
                })
                .await;
            let loaded = loaded_thread_ids(&mut harness, 61).await;
            assert!(loaded.contains(&thread.id));
            assert!(loaded.contains(&child_thread_id.to_string()));
            assert_eq!(loaded.len(), 5);

            unsubscribe(&mut harness, 62, &first_pressure.id).await;
            unsubscribe(&mut harness, 63, &child_thread_id.to_string()).await;
            let ThreadStartResponse {
                thread: second_pressure,
                ..
            } = harness
                .request(ClientRequest::ThreadStart {
                    request_id: RequestId::Integer(64),
                    params: ThreadStartParams::default(),
                })
                .await;

            let loaded = loaded_thread_ids(&mut harness, 65).await;
            assert_eq!(loaded.len(), 4);
            assert!(!loaded.contains(&thread.id));
            assert!(!loaded.contains(&child_thread_id.to_string()));
            assert!(loaded.contains(&second_pressure.id));
            assert_eq!(
                filler_root_ids
                    .iter()
                    .filter(|thread_id| loaded.contains(thread_id))
                    .count(),
                2
            );

            let ThreadReadResponse { thread: child, .. } = harness
                .request(ClientRequest::ThreadRead {
                    request_id: RequestId::Integer(66),
                    params: ThreadReadParams {
                        thread_id: child_thread_id.to_string(),
                        include_turns: true,
                    },
                })
                .await;
            assert_eq!(child.status, ThreadStatus::NotLoaded);
            assert!(
                child
                    .turns
                    .iter()
                    .any(|turn| turn.status == TurnStatus::Completed)
            );
            assert_eq!(
                loaded_thread_ids(&mut harness, 67).await,
                loaded,
                "durable thread/read must not reload an evicted child runtime"
            );

            harness.shutdown().await;
            Ok(())
        },
    )
}

async fn unsubscribe(harness: &mut LifecycleHarness, request_id: i64, thread_id: &str) {
    let response: ThreadUnsubscribeResponse = harness
        .request(ClientRequest::ThreadUnsubscribe {
            request_id: RequestId::Integer(request_id),
            params: ThreadUnsubscribeParams {
                thread_id: thread_id.to_string(),
            },
        })
        .await;
    assert_eq!(response.status, ThreadUnsubscribeStatus::Unsubscribed);
}

async fn loaded_thread_ids(harness: &mut LifecycleHarness, request_id: i64) -> Vec<String> {
    let response: ThreadLoadedListResponse = harness
        .request(ClientRequest::ThreadLoadedList {
            request_id: RequestId::Integer(request_id),
            params: ThreadLoadedListParams::default(),
        })
        .await;
    response.data
}

fn run_current_thread_test_with_stack<F>(name: &str, future: F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    const TEST_STACK_SIZE_BYTES: usize = 8 * 1024 * 1024;

    let handle = std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(TEST_STACK_SIZE_BYTES)
        .spawn(move || -> Result<()> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(Box::pin(future))
        })?;

    match handle.join() {
        Ok(result) => result,
        Err(_) => Err(anyhow::anyhow!("{name} thread panicked")),
    }
}

async fn mount_spawn_sequence(
    server: &MockServer,
    parent_prompt: &'static str,
    child_prompt: &'static str,
    call_id: &'static str,
    response_suffix: &'static str,
) -> Result<()> {
    let spawn_args = serde_json::to_string(&json!({
        "message": child_prompt,
        "task_name": format!("listener_lifetime_{response_suffix}"),
    }))?;
    responses::mount_sse_once_match(
        server,
        move |request: &wiremock::Request| {
            let body = String::from_utf8_lossy(&request.body);
            body.contains(parent_prompt) && !body.contains(call_id)
        },
        responses::sse(vec![
            responses::ev_response_created(&format!("parent-spawn-{response_suffix}")),
            responses::ev_function_call_with_namespace(
                call_id,
                "collaboration",
                "spawn_agent",
                &spawn_args,
            ),
            responses::ev_completed(&format!("parent-spawn-{response_suffix}")),
        ]),
    )
    .await;
    responses::mount_sse_once_match(
        server,
        move |request: &wiremock::Request| {
            let body = String::from_utf8_lossy(&request.body);
            body.contains(child_prompt) && !body.contains(call_id)
        },
        responses::sse(vec![
            responses::ev_response_created(&format!("child-work-{response_suffix}")),
            responses::ev_assistant_message(
                &format!("child-message-{response_suffix}"),
                "child complete",
            ),
            responses::ev_completed(&format!("child-work-{response_suffix}")),
        ]),
    )
    .await;
    responses::mount_sse_once_match(
        server,
        move |request: &wiremock::Request| String::from_utf8_lossy(&request.body).contains(call_id),
        responses::sse(vec![
            responses::ev_response_created(&format!("parent-complete-{response_suffix}")),
            responses::ev_assistant_message(
                &format!("parent-message-{response_suffix}"),
                "parent complete",
            ),
            responses::ev_completed(&format!("parent-complete-{response_suffix}")),
        ]),
    )
    .await;
    Ok(())
}

async fn mount_completion_consuming_turn(server: &MockServer) {
    responses::mount_sse_once_match(
        server,
        move |request: &wiremock::Request| {
            let body = String::from_utf8_lossy(&request.body);
            body.contains(CONSUME_COMPLETION_PROMPT)
                && body.contains("Message Type: FINAL_ANSWER")
                && body.contains("child complete")
        },
        responses::sse(vec![
            responses::ev_response_created("response-completion-consumed"),
            responses::ev_assistant_message("message-completion-consumed", "completion consumed"),
            responses::ev_completed("response-completion-consumed"),
        ]),
    )
    .await;
}

fn request_from_client_request(request: ClientRequest) -> JSONRPCRequest {
    serde_json::from_value(serde_json::to_value(request).expect("serialize client request"))
        .expect("client request should convert to JSON-RPC")
}

async fn build_test_processor(
    config: Arc<Config>,
) -> (Arc<MessageProcessor>, mpsc::Receiver<OutgoingEnvelope>) {
    let (outgoing_tx, outgoing_rx) = mpsc::channel(1024);
    let auth_manager =
        AuthManager::shared_from_config(config.as_ref(), /*enable_codex_api_key_env*/ false).await;
    let config_manager = ConfigManager::new(
        config.codex_home.to_path_buf(),
        Vec::new(),
        LoaderOverrides::default(),
        /*strict_config*/ false,
        CloudConfigBundleLoader::default(),
        Arg0DispatchPaths::default(),
        Arc::new(codex_config::NoopThreadConfigLoader),
    );
    let analytics_events_client =
        analytics_events_client_from_config(Arc::clone(&auth_manager), config.as_ref());
    let outgoing = Arc::new(OutgoingMessageSender::new(
        outgoing_tx,
        analytics_events_client.clone(),
    ));
    let processor = Arc::new(MessageProcessor::new(MessageProcessorArgs {
        outgoing,
        analytics_events_client,
        arg0_paths: Arg0DispatchPaths::default(),
        config,
        config_manager,
        environment_manager: Arc::new(EnvironmentManager::default_for_tests()),
        feedback: CodexFeedback::new(),
        log_db: None,
        state_db: None,
        config_warnings: Vec::new(),
        session_source: SessionSource::VSCode,
        auth_manager,
        installation_id: "11111111-1111-4111-8111-111111111111".to_string(),
        code_mode_session_provider: None,
        rpc_transport: AppServerRpcTransport::Stdio,
        remote_control_handle: None,
        plugin_startup_tasks: crate::PluginStartupTasks::Start,
    }));
    (processor, outgoing_rx)
}

async fn read_response<T: serde::de::DeserializeOwned>(
    outgoing_rx: &mut mpsc::Receiver<OutgoingEnvelope>,
    request_id: i64,
) -> T {
    loop {
        let envelope = tokio::time::timeout(Duration::from_secs(10), outgoing_rx.recv())
            .await
            .expect("timed out waiting for response")
            .expect("outgoing channel closed");
        let OutgoingEnvelope::ToConnection {
            connection_id,
            message,
            ..
        } = envelope
        else {
            continue;
        };
        if connection_id != TEST_CONNECTION_ID {
            continue;
        }
        let OutgoingMessage::Response(response) = message else {
            continue;
        };
        if response.id != RequestId::Integer(request_id) {
            continue;
        }
        return serde_json::from_value(
            serde_json::to_value(response.result).expect("response payload should serialize"),
        )
        .expect("response payload should deserialize");
    }
}

async fn read_turn_completed_notification(
    outgoing_rx: &mut mpsc::Receiver<OutgoingEnvelope>,
    thread_id: &str,
) {
    loop {
        let envelope = tokio::time::timeout(Duration::from_secs(10), outgoing_rx.recv())
            .await
            .expect("timed out waiting for turn/completed notification")
            .expect("outgoing channel closed");
        let message = match envelope {
            OutgoingEnvelope::ToConnection {
                connection_id,
                message,
                ..
            } if connection_id == TEST_CONNECTION_ID => message,
            OutgoingEnvelope::Broadcast { message } => message,
            _ => continue,
        };
        let OutgoingMessage::AppServerNotification(notification) = message else {
            continue;
        };
        if let ServerNotification::TurnCompleted(completed) = notification.notification
            && completed.thread_id == thread_id
        {
            return;
        }
    }
}
