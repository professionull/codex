//! Launch MCP stdio servers and return the transport rmcp should use.
//!
//! This module owns the "where does the server process run?" decision:
//!
//! - [`LocalStdioServerLauncher`] starts the configured command as a child of
//!   the orchestrator process.
//! - [`ExecutorStdioServerLauncher`] starts the configured command through the
//!   executor process API.
//!
//! Both paths return [`StdioServerTransport`], so `RmcpClient` can hand the
//! resulting byte stream to rmcp without knowing where the process lives. The
//! executor-specific byte adaptation lives in `executor_process_transport`.

use std::collections::HashMap;
use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::LazyLock;
#[cfg(unix)]
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
#[cfg(unix)]
use std::thread::sleep;
#[cfg(unix)]
use std::thread::spawn;
#[cfg(unix)]
use std::time::Duration;

use anyhow::Result;
use anyhow::anyhow;
use codex_config::types::McpServerEnvVar;
use codex_exec_server::ExecBackend;
use codex_exec_server::ExecEnvPolicy;
use codex_exec_server::ExecParams;
use codex_exec_server::ExecProcess;
use codex_protocol::config_types::ShellEnvironmentPolicyInherit;
use codex_utils_path_uri::LegacyAppPathString;
use codex_utils_path_uri::PathUri;
#[cfg(unix)]
use codex_utils_pty::process_group::kill_process_group;
#[cfg(unix)]
use codex_utils_pty::process_group::terminate_process_group;
use futures::FutureExt;
use futures::future::BoxFuture;
use rmcp::service::RoleClient;
use rmcp::service::RxJsonRpcMessage;
use rmcp::service::TxJsonRpcMessage;
use rmcp::transport::Transport;
use rmcp::transport::child_process::TokioChildProcess;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use tokio::process::Command;
#[cfg(unix)]
use tokio::sync::OwnedSemaphorePermit;
#[cfg(unix)]
use tokio::sync::Semaphore;
use tracing::info;
use tracing::warn;

use crate::executor_process_transport::ExecutorProcessTransport;
use crate::local_stdio_transport::LocalStdioTransport;
use crate::program_resolver;
use crate::protocol_mode::McpProtocolMode;
use crate::startup_error::resource_exhausted_io_error;
use crate::utils::create_env_for_mcp_server;
use crate::utils::create_env_overlay_for_remote_mcp_server;
use crate::utils::remote_mcp_env_var_names;

// General purpose public code.

/// Launches an MCP stdio server and returns the transport for rmcp.
///
/// This trait is the boundary between MCP lifecycle code and process placement.
/// `RmcpClient` owns MCP operations such as `initialize` and `tools/list`; the
/// launcher owns starting the configured command and producing an rmcp
/// [`Transport`] over the server's stdin/stdout bytes.
pub trait StdioServerLauncher: private::Sealed + Send + Sync {
    /// Start the configured stdio server and return its rmcp-facing transport.
    fn launch(
        &self,
        command: StdioServerCommand,
    ) -> BoxFuture<'static, io::Result<StdioServerTransport>>;
}

/// Command-line process shape shared by stdio server launchers.
#[derive(Clone)]
pub struct StdioServerCommand {
    program: OsString,
    args: Vec<OsString>,
    env: Option<HashMap<OsString, OsString>>,
    env_vars: Vec<McpServerEnvVar>,
    cwd: Option<String>,
    protocol_mode: McpProtocolMode,
}

/// Client-side rmcp transport for a launched MCP stdio server.
///
/// The concrete process placement stays private to this module. `RmcpClient`
/// only sees the standard rmcp transport abstraction and can pass this value
/// directly to `rmcp::service::serve_client`.
pub struct StdioServerTransport {
    inner: StdioServerTransportInner,
    process: StdioServerProcessHandle,
    // The permit follows the transport that owns the parent-side stdio pipes,
    // rather than the cloned process handle retained by `RmcpClient`.
    #[cfg(unix)]
    _local_stdio_budget_permit: Option<Arc<OwnedSemaphorePermit>>,
}

enum StdioServerTransportInner {
    LocalLegacy(TokioChildProcess),
    LocalModern(LocalStdioTransport),
    Executor(ExecutorProcessTransport),
}

impl Transport<RoleClient> for StdioServerTransport {
    type Error = io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = std::result::Result<(), Self::Error>> + Send + 'static {
        // Both variants already implement rmcp's transport contract. This
        // wrapper keeps process placement private while leaving rmcp's send
        // semantics unchanged.
        match &mut self.inner {
            StdioServerTransportInner::LocalLegacy(transport) => transport.send(item).boxed(),
            StdioServerTransportInner::LocalModern(transport) => transport.send(item).boxed(),
            StdioServerTransportInner::Executor(transport) => transport.send(item).boxed(),
        }
    }

    fn receive(&mut self) -> impl Future<Output = Option<RxJsonRpcMessage<RoleClient>>> + Send {
        // rmcp reads from the same transport shape for both placements. The
        // executor variant turns pushed process-output events back into the
        // line-delimited JSON stream expected by rmcp.
        match &mut self.inner {
            StdioServerTransportInner::LocalLegacy(transport) => transport.receive().boxed(),
            StdioServerTransportInner::LocalModern(transport) => transport.receive().boxed(),
            StdioServerTransportInner::Executor(transport) => transport.receive().boxed(),
        }
    }

    async fn close(&mut self) -> std::result::Result<(), Self::Error> {
        self.process.terminate().await?;
        match &mut self.inner {
            StdioServerTransportInner::LocalLegacy(transport) => transport.close().await,
            StdioServerTransportInner::LocalModern(transport) => transport.close().await,
            StdioServerTransportInner::Executor(transport) => transport.close().await,
        }
    }
}

impl StdioServerTransport {
    pub(crate) fn process_handle(&self) -> StdioServerProcessHandle {
        self.process.clone()
    }
}

impl StdioServerCommand {
    /// Build the stdio process parameters before choosing where the process
    /// runs.
    pub(super) fn new(
        program: OsString,
        args: Vec<OsString>,
        env: Option<HashMap<OsString, OsString>>,
        env_vars: Vec<McpServerEnvVar>,
        cwd: Option<String>,
        protocol_mode: McpProtocolMode,
    ) -> Self {
        Self {
            program,
            args,
            env,
            env_vars,
            cwd,
            protocol_mode,
        }
    }
}

// Local public implementation.

/// Starts MCP stdio servers as local child processes.
///
/// This is the existing behavior for local MCP servers: the orchestrator
/// process spawns the configured command and rmcp talks to the child's local
/// stdin/stdout pipes directly.
#[derive(Clone)]
pub struct LocalStdioServerLauncher {
    fallback_cwd: PathBuf,
}

impl LocalStdioServerLauncher {
    /// Creates a local stdio launcher.
    ///
    /// `fallback_cwd` is used when the MCP server config omits `cwd`, so
    /// relative commands resolve from the caller's runtime working directory.
    pub fn new(fallback_cwd: PathBuf) -> Self {
        Self { fallback_cwd }
    }
}

impl StdioServerLauncher for LocalStdioServerLauncher {
    fn launch(
        &self,
        command: StdioServerCommand,
    ) -> BoxFuture<'static, io::Result<StdioServerTransport>> {
        let fallback_cwd = self.fallback_cwd.clone();
        async move {
            // Keep synchronous program resolution and process creation from blocking the
            // caller's startup deadline.
            tokio::task::spawn_blocking(move || Self::launch_server(command, fallback_cwd))
                .await
                .map_err(io::Error::other)?
        }
        .boxed()
    }
}

// Local private implementation.

#[cfg(unix)]
const PROCESS_GROUP_TERM_GRACE_PERIOD: Duration = Duration::from_secs(2);

// Keep enough descriptors available for turns, rollout persistence, network clients, and
// diagnostics. A local stdio server owns three parent-side pipes on macOS and typically an
// additional pidfd on Linux. This is a last-resort process-wide guard; normal thread lifecycle
// cleanup should release permits well before this budget is reached.
#[cfg(unix)]
const MIN_RESERVED_PROCESS_FDS: usize = 96;
#[cfg(target_os = "linux")]
const LOCAL_STDIO_FDS_PER_SERVER: usize = 4;
#[cfg(all(unix, not(target_os = "linux")))]
const LOCAL_STDIO_FDS_PER_SERVER: usize = 3;

#[cfg(unix)]
static LOCAL_STDIO_PROCESS_BUDGET: LazyLock<io::Result<Option<Arc<Semaphore>>>> = LazyLock::new(
    || {
        local_stdio_server_capacity()
            .map(|capacity| capacity.map(|capacity| Arc::new(Semaphore::new(capacity))))
            .map_err(|error| {
                resource_exhausted_io_error(format!(
                    "local MCP stdio process budget exhausted; unable to read the process file-descriptor limit: {error}"
                ))
            })
    },
);

// Serialize the live descriptor count with local MCP process creation. The semaphore bounds
// resident cohorts, while this gate prevents concurrent launches from admitting against the
// same pre-spawn descriptor snapshot.
#[cfg(unix)]
static LOCAL_STDIO_ADMISSION_GATE: Mutex<()> = Mutex::new(());

#[cfg(unix)]
fn local_stdio_soft_fd_limit() -> io::Result<Option<usize>> {
    let mut limit = std::mem::MaybeUninit::<libc::rlimit>::uninit();
    // SAFETY: getrlimit initializes `limit` when it returns zero.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limit.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call above initialized `limit`.
    let soft_limit = unsafe { limit.assume_init() }.rlim_cur;
    if soft_limit == libc::RLIM_INFINITY {
        return Ok(None);
    }
    usize::try_from(soft_limit)
        .map(Some)
        .map_err(|_| io::Error::other("soft file-descriptor limit exceeded usize"))
}

#[cfg(unix)]
fn local_stdio_server_capacity() -> io::Result<Option<usize>> {
    local_stdio_soft_fd_limit().map(|limit| limit.map(local_stdio_server_capacity_for_limit))
}

#[cfg(unix)]
fn local_stdio_server_capacity_for_limit(soft_limit: usize) -> usize {
    let reserved = local_stdio_reserved_fd_headroom(soft_limit);
    soft_limit
        .saturating_sub(reserved)
        .checked_div(LOCAL_STDIO_FDS_PER_SERVER)
        .unwrap_or_default()
}

#[cfg(unix)]
fn local_stdio_reserved_fd_headroom(soft_limit: usize) -> usize {
    MIN_RESERVED_PROCESS_FDS.max(soft_limit / 4)
}

#[cfg(target_os = "macos")]
fn current_process_open_fd_count() -> io::Result<usize> {
    let entry_size = std::mem::size_of::<libc::proc_fdinfo>();
    let mut entry_capacity = 64usize;

    loop {
        let buffer_size = entry_capacity
            .checked_mul(entry_size)
            .and_then(|size| libc::c_int::try_from(size).ok())
            .ok_or_else(|| io::Error::other("open file-descriptor count exceeded c_int"))?;
        let mut entries =
            Vec::<std::mem::MaybeUninit<libc::proc_fdinfo>>::with_capacity(entry_capacity);
        // SAFETY: proc_pidinfo writes at most `buffer_size` bytes into the allocation whose
        // capacity was computed from the same entry count. The entries are never read.
        let bytes = unsafe {
            libc::proc_pidinfo(
                libc::getpid(),
                libc::PROC_PIDLISTFDS,
                0,
                entries.as_mut_ptr().cast(),
                buffer_size,
            )
        };
        if bytes <= 0 {
            return Err(io::Error::last_os_error());
        }
        let bytes = usize::try_from(bytes)
            .map_err(|_| io::Error::other("negative open file-descriptor byte count"))?;
        if bytes < usize::try_from(buffer_size).unwrap_or_default() {
            return Ok(bytes / entry_size);
        }
        entry_capacity = entry_capacity
            .checked_mul(2)
            .ok_or_else(|| io::Error::other("open file-descriptor count overflowed usize"))?;
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn current_process_open_fd_count() -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    let fd_directory = "/proc/self/fd";
    #[cfg(not(target_os = "linux"))]
    let fd_directory = "/dev/fd";

    let mut count = 0usize;
    for entry in std::fs::read_dir(fd_directory)? {
        entry?;
        count = count.saturating_add(1);
    }
    // Reading the descriptor directory temporarily opens one descriptor which appears in its
    // own listing. It is closed before this count is used for admission.
    Ok(count.saturating_sub(1))
}

#[cfg(unix)]
fn local_stdio_admission_preserves_headroom(
    soft_limit: usize,
    current_open_fds: usize,
    additional_fds: usize,
) -> bool {
    let reserved = local_stdio_reserved_fd_headroom(soft_limit);
    current_open_fds.saturating_add(additional_fds) <= soft_limit.saturating_sub(reserved)
}

#[cfg(unix)]
fn ensure_local_stdio_fd_headroom(additional_fds: usize) -> io::Result<()> {
    let Some(soft_limit) = local_stdio_soft_fd_limit().map_err(|error| {
        resource_exhausted_io_error(format!(
            "local MCP stdio process budget exhausted; unable to read the process file-descriptor limit: {error}"
        ))
    })? else {
        return Ok(());
    };
    let current_open_fds = current_process_open_fd_count().map_err(|error| {
        resource_exhausted_io_error(format!(
            "local MCP stdio process budget exhausted; unable to count open file descriptors: {error}"
        ))
    })?;
    if local_stdio_admission_preserves_headroom(soft_limit, current_open_fds, additional_fds) {
        return Ok(());
    }

    Err(resource_exhausted_io_error(format!(
        "local MCP stdio process budget exhausted; refusing launch with {current_open_fds} open file descriptors, {additional_fds} additional descriptors, soft limit {soft_limit}, and {} descriptors reserved",
        local_stdio_reserved_fd_headroom(soft_limit)
    )))
}

#[cfg(unix)]
fn acquire_local_stdio_budget_permit() -> io::Result<Option<Arc<OwnedSemaphorePermit>>> {
    let budget = LOCAL_STDIO_PROCESS_BUDGET
        .as_ref()
        .map_err(|error| resource_exhausted_io_error(error.to_string()))?;
    let Some(budget) = budget else {
        return Ok(None);
    };
    Arc::clone(budget)
        .try_acquire_owned()
        .map(Arc::new)
        .map(Some)
        .map_err(|_| {
            resource_exhausted_io_error(
                "local MCP stdio process budget exhausted; refusing to consume reserved file-descriptor headroom",
            )
        })
}

#[cfg(unix)]
struct LocalProcessTerminator {
    process_group_id: u32,
}

#[cfg(windows)]
struct LocalProcessTerminator {
    pid: u32,
}

#[cfg(not(any(unix, windows)))]
struct LocalProcessTerminator;

#[derive(Clone)]
pub(crate) struct StdioServerProcessHandle {
    inner: Arc<StdioServerProcessHandleInner>,
}

struct StdioServerProcessHandleInner {
    program_name: String,
    kind: StdioServerProcessKind,
    terminated: AtomicBool,
}

enum StdioServerProcessKind {
    Local(Option<LocalProcessTerminator>),
    Executor(Arc<dyn ExecProcess>),
}

mod private {
    pub trait Sealed {}
}

impl private::Sealed for LocalStdioServerLauncher {}

impl LocalStdioServerLauncher {
    fn launch_server(
        command: StdioServerCommand,
        fallback_cwd: PathBuf,
    ) -> io::Result<StdioServerTransport> {
        #[cfg(unix)]
        let local_stdio_budget_permit = acquire_local_stdio_budget_permit()?;
        let StdioServerCommand {
            program,
            args,
            env,
            env_vars,
            cwd,
            protocol_mode,
        } = command;
        let program_name = program.to_string_lossy().into_owned();
        let envs = create_env_for_mcp_server(env, &env_vars).map_err(io::Error::other)?;
        let cwd = cwd.map(PathBuf::from).unwrap_or(fallback_cwd);
        let resolved_program =
            program_resolver::resolve(program, &envs, &cwd).map_err(io::Error::other)?;

        let mut command = Command::new(resolved_program);
        command
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .current_dir(cwd)
            .env_clear()
            .envs(envs)
            .args(args);
        #[cfg(unix)]
        command.process_group(0);

        #[cfg(unix)]
        let local_stdio_admission_guard = LOCAL_STDIO_ADMISSION_GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(unix)]
        ensure_local_stdio_fd_headroom(LOCAL_STDIO_FDS_PER_SERVER)?;

        let (transport, stderr, process_id) = match protocol_mode {
            McpProtocolMode::Legacy => {
                let (transport, stderr) = TokioChildProcess::builder(command)
                    .stderr(Stdio::piped())
                    .spawn()?;
                let process_id = transport.id();
                (
                    StdioServerTransportInner::LocalLegacy(transport),
                    stderr,
                    process_id,
                )
            }
            McpProtocolMode::V20260728 => {
                let (transport, stderr) =
                    LocalStdioTransport::spawn(command, program_name.clone())?;
                let process_id = transport.id();
                (
                    StdioServerTransportInner::LocalModern(transport),
                    stderr,
                    process_id,
                )
            }
        };
        let process = StdioServerProcessHandle::local(
            program_name.clone(),
            process_id.map(LocalProcessTerminator::new),
        );
        #[cfg(unix)]
        ensure_local_stdio_fd_headroom(0)?;
        #[cfg(unix)]
        drop(local_stdio_admission_guard);

        if let Some(stderr) = stderr {
            #[cfg(unix)]
            let local_stdio_budget_permit = local_stdio_budget_permit.clone();
            tokio::spawn(async move {
                // Keep the budget charged until the separately owned stderr
                // pipe has reached EOF and its reader is dropped.
                #[cfg(unix)]
                let _local_stdio_budget_permit = local_stdio_budget_permit;
                let mut reader = BufReader::new(stderr).lines();
                loop {
                    match reader.next_line().await {
                        Ok(Some(line)) => {
                            info!("MCP server stderr ({program_name}): {line}");
                        }
                        Ok(None) => break,
                        Err(error) => {
                            warn!("Failed to read MCP server stderr ({program_name}): {error}");
                            break;
                        }
                    }
                }
            });
        }

        Ok(StdioServerTransport {
            inner: transport,
            process,
            #[cfg(unix)]
            _local_stdio_budget_permit: local_stdio_budget_permit,
        })
    }
}

impl LocalProcessTerminator {
    fn new(process_group_id: u32) -> Self {
        #[cfg(unix)]
        {
            Self { process_group_id }
        }
        #[cfg(windows)]
        {
            Self {
                pid: process_group_id,
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = process_group_id;
            Self
        }
    }

    #[cfg(unix)]
    fn terminate(&self) {
        let process_group_id = self.process_group_id;
        let should_escalate = match terminate_process_group(process_group_id) {
            Ok(exists) => exists,
            Err(error) => {
                warn!("Failed to terminate MCP process group {process_group_id}: {error}");
                false
            }
        };
        if should_escalate {
            spawn(move || {
                sleep(PROCESS_GROUP_TERM_GRACE_PERIOD);
                if let Err(error) = kill_process_group(process_group_id) {
                    warn!("Failed to kill MCP process group {process_group_id}: {error}");
                }
            });
        }
    }

    #[cfg(windows)]
    fn terminate(&self) {
        let _ = std::process::Command::new("taskkill")
            .arg("/PID")
            .arg(self.pid.to_string())
            .arg("/T")
            .arg("/F")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    #[cfg(not(any(unix, windows)))]
    fn terminate(&self) {}
}

impl StdioServerProcessHandle {
    fn local(program_name: String, terminator: Option<LocalProcessTerminator>) -> Self {
        Self {
            inner: Arc::new(StdioServerProcessHandleInner {
                program_name,
                kind: StdioServerProcessKind::Local(terminator),
                terminated: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) fn executor(program_name: String, process: Arc<dyn ExecProcess>) -> Self {
        Self {
            inner: Arc::new(StdioServerProcessHandleInner {
                program_name,
                kind: StdioServerProcessKind::Executor(process),
                terminated: AtomicBool::new(false),
            }),
        }
    }

    pub(crate) async fn terminate(&self) -> io::Result<()> {
        if self.inner.terminated.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        match &self.inner.kind {
            StdioServerProcessKind::Local(Some(terminator)) => {
                terminator.terminate();
                Ok(())
            }
            StdioServerProcessKind::Local(None) => Ok(()),
            StdioServerProcessKind::Executor(process) => match process.terminate().await {
                Ok(()) => Ok(()),
                Err(error) => {
                    self.inner.terminated.store(false, Ordering::Release);
                    Err(io::Error::other(error))
                }
            },
        }
    }
}

impl Drop for StdioServerProcessHandleInner {
    fn drop(&mut self) {
        if self.terminated.swap(true, Ordering::AcqRel) {
            return;
        }

        match &self.kind {
            StdioServerProcessKind::Local(Some(terminator)) => {
                terminator.terminate();
            }
            StdioServerProcessKind::Local(None) => {}
            StdioServerProcessKind::Executor(process) => {
                let process = Arc::clone(process);
                let program_name = self.program_name.clone();
                let Ok(handle) = tokio::runtime::Handle::try_current() else {
                    warn!(
                        "Could not schedule remote MCP server process termination on drop ({}): no Tokio runtime is available",
                        self.program_name
                    );
                    return;
                };

                std::mem::drop(handle.spawn(async move {
                    if let Err(error) = process.terminate().await {
                        warn!(
                            "Failed to terminate remote MCP server process on drop ({program_name}): {error}"
                        );
                    }
                }));
            }
        }
    }
}

// Remote public implementation.

/// Starts MCP stdio servers through the executor process API.
///
/// MCP framing still runs in the orchestrator. The executor only owns the
/// child process and transports raw stdin/stdout/stderr bytes, so it does not
/// need to know about MCP methods such as `initialize` or `tools/list`.
#[derive(Clone)]
pub struct ExecutorStdioServerLauncher {
    exec_backend: Arc<dyn ExecBackend>,
}

impl ExecutorStdioServerLauncher {
    /// Creates a stdio server launcher backed by the executor process API.
    pub fn new(exec_backend: Arc<dyn ExecBackend>) -> Self {
        Self { exec_backend }
    }
}

impl StdioServerLauncher for ExecutorStdioServerLauncher {
    fn launch(
        &self,
        command: StdioServerCommand,
    ) -> BoxFuture<'static, io::Result<StdioServerTransport>> {
        let exec_backend = Arc::clone(&self.exec_backend);
        async move { Self::launch_server(command, exec_backend).await }.boxed()
    }
}

// Remote private implementation.

impl private::Sealed for ExecutorStdioServerLauncher {}

impl ExecutorStdioServerLauncher {
    async fn launch_server(
        command: StdioServerCommand,
        exec_backend: Arc<dyn ExecBackend>,
    ) -> io::Result<StdioServerTransport> {
        let StdioServerCommand {
            program,
            args,
            env,
            env_vars,
            cwd,
            protocol_mode: _,
        } = command;
        let Some(cwd) = cwd else {
            return Err(io::Error::other(
                "executor stdio server requires an explicit cwd",
            ));
        };
        let cwd: PathUri = LegacyAppPathString::from_path(Path::new(&cwd))
            .try_into()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
        let program_name = program.to_string_lossy().into_owned();
        let envs = create_env_overlay_for_remote_mcp_server(env, &env_vars);
        let remote_env_vars = remote_mcp_env_var_names(&env_vars);
        // The executor protocol carries argv/env as UTF-8 strings. Local stdio can
        // accept arbitrary OsString values because it calls the OS directly; remote
        // stdio must reject non-Unicode command, argument, or environment data
        // before sending an executor request.
        let argv = Self::process_api_argv(&program, &args).map_err(io::Error::other)?;
        let env = Self::process_api_env(envs).map_err(io::Error::other)?;
        let process_id = ExecutorProcessTransport::next_process_id();
        // Start the MCP server process on the executor with raw pipes. `tty=false`
        // keeps stdout as a clean protocol stream, while `pipe_stdin=true` lets
        // rmcp write JSON-RPC requests after the process starts.
        let started = exec_backend
            .start(ExecParams {
                process_id,
                argv,
                cwd,
                env_policy: Some(Self::remote_env_policy(&remote_env_vars)),
                env,
                tty: false,
                pipe_stdin: true,
                arg0: None,
                sandbox: None,
                enforce_managed_network: false,
                managed_network: None,
                network_proxy: None,
            })
            .await
            .map_err(io::Error::other)?;

        let process =
            StdioServerProcessHandle::executor(program_name.clone(), Arc::clone(&started.process));
        Ok(StdioServerTransport {
            inner: StdioServerTransportInner::Executor(ExecutorProcessTransport::new(
                started.process,
                program_name,
            )),
            process,
            #[cfg(unix)]
            _local_stdio_budget_permit: None,
        })
    }

    fn process_api_argv(program: &OsString, args: &[OsString]) -> Result<Vec<String>> {
        let mut argv = Vec::with_capacity(args.len() + 1);
        argv.push(Self::os_string_to_process_api_string(
            program.clone(),
            "command",
        )?);
        for arg in args {
            argv.push(Self::os_string_to_process_api_string(
                arg.clone(),
                "argument",
            )?);
        }
        Ok(argv)
    }

    fn process_api_env(env: HashMap<OsString, OsString>) -> Result<HashMap<String, String>> {
        env.into_iter()
            .map(|(key, value)| {
                Ok((
                    Self::os_string_to_process_api_string(key, "environment variable name")?,
                    Self::os_string_to_process_api_string(value, "environment variable value")?,
                ))
            })
            .collect()
    }

    fn os_string_to_process_api_string(value: OsString, label: &str) -> Result<String> {
        value
            .into_string()
            .map_err(|_| anyhow!("{label} must be valid Unicode for remote MCP stdio"))
    }

    fn remote_env_policy(remote_env_vars: &[String]) -> ExecEnvPolicy {
        let include_only = if remote_env_vars.is_empty() {
            Vec::new()
        } else {
            // `source = "remote"` means the value is read from the executor's
            // environment, not copied from Codex. Start from `All` only so the
            // named remote variable is available to the filter below; the
            // effective child env is still limited by `include_only`.
            crate::utils::DEFAULT_ENV_VARS
                .iter()
                .map(|name| (*name).to_string())
                .chain(remote_env_vars.iter().cloned())
                .collect()
        };
        ExecEnvPolicy {
            inherit: if remote_env_vars.is_empty() {
                ShellEnvironmentPolicyInherit::Core
            } else {
                ShellEnvironmentPolicyInherit::All
            },
            ignore_default_excludes: true,
            exclude: Vec::new(),
            r#set: HashMap::new(),
            include_only,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_protocol::config_types::EnvironmentVariablePattern;
    use codex_protocol::config_types::ShellEnvironmentPolicy;
    use codex_protocol::shell_environment;

    #[cfg(unix)]
    #[test]
    fn local_stdio_budget_preserves_process_fd_headroom() {
        assert_eq!(local_stdio_server_capacity_for_limit(64), 0);
        assert_eq!(
            local_stdio_server_capacity_for_limit(256),
            160 / LOCAL_STDIO_FDS_PER_SERVER
        );
        assert_eq!(
            local_stdio_server_capacity_for_limit(1024),
            768 / LOCAL_STDIO_FDS_PER_SERVER
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_stdio_admission_accounts_for_live_process_fds() {
        let highest_safe_current_count =
            256 - local_stdio_reserved_fd_headroom(256) - LOCAL_STDIO_FDS_PER_SERVER;
        assert!(local_stdio_admission_preserves_headroom(
            256,
            highest_safe_current_count,
            LOCAL_STDIO_FDS_PER_SERVER
        ));
        assert!(!local_stdio_admission_preserves_headroom(
            256,
            highest_safe_current_count + 1,
            LOCAL_STDIO_FDS_PER_SERVER
        ));
        assert!(current_process_open_fd_count().unwrap() >= 3);
    }

    #[cfg(unix)]
    #[test]
    fn local_stdio_admission_refuses_before_spawn_under_low_rlimit() {
        let temp_dir = tempfile::tempdir().unwrap();
        let marker = temp_dir.path().join("spawned");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("stdio_server_launcher::tests::local_stdio_admission_low_rlimit_helper")
            .arg("--nocapture")
            .env("CODEX_TEST_LOCAL_STDIO_LOW_RLIMIT", &marker)
            .output()
            .unwrap();

        assert!(
            output.status.success(),
            "low-RLIMIT helper failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!marker.exists(), "refused command must not be spawned");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_stdio_admission_low_rlimit_helper() {
        let Some(marker) = std::env::var_os("CODEX_TEST_LOCAL_STDIO_LOW_RLIMIT") else {
            return;
        };

        let mut limit = std::mem::MaybeUninit::<libc::rlimit>::uninit();
        // SAFETY: getrlimit initializes `limit` when it returns zero.
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limit.as_mut_ptr()) },
            0
        );
        // SAFETY: the successful call above initialized `limit`.
        let mut limit = unsafe { limit.assume_init() };
        let test_soft_limit =
            libc::rlim_t::try_from(MIN_RESERVED_PROCESS_FDS + LOCAL_STDIO_FDS_PER_SERVER).unwrap();
        assert!(test_soft_limit <= limit.rlim_max);
        limit.rlim_cur = test_soft_limit;
        // SAFETY: `limit` is initialized and keeps the existing hard limit.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        assert_eq!(local_stdio_server_capacity().unwrap(), Some(1));

        let command = StdioServerCommand::new(
            "/usr/bin/touch".into(),
            vec![marker.clone()],
            None,
            Vec::new(),
            None,
            McpProtocolMode::Legacy,
        );
        let result = LocalStdioServerLauncher::new(std::env::current_dir().unwrap())
            .launch(command)
            .await;
        let error = match result {
            Ok(_) => panic!("live descriptor accounting admitted an unsafe spawn"),
            Err(error) => error,
        };
        let message = error.to_string();
        assert!(message.contains("open file descriptors"), "{message}");
        assert!(message.contains("descriptors reserved"), "{message}");
        assert!(!Path::new(&marker).exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sequential_local_stdio_cohorts_reuse_budget_with_retained_process_handles() {
        let budget = Arc::new(Semaphore::new(1));
        let mut retained_processes = Vec::new();

        for _ in 0..8 {
            let permit = Arc::new(Arc::clone(&budget).try_acquire_owned().unwrap());
            let mut command = Command::new("/bin/sh");
            command
                .arg("-c")
                .arg("sleep 60")
                .kill_on_drop(true)
                .process_group(0);
            let (inner, stderr) = LocalStdioTransport::spawn(command, "test".to_string()).unwrap();
            let stderr_permit = Arc::clone(&permit);
            let stderr_task = tokio::spawn(async move {
                let _stderr_permit = stderr_permit;
                let mut reader = BufReader::new(stderr.expect("stderr pipe")).lines();
                while reader.next_line().await.unwrap().is_some() {}
            });
            let process_id = inner.id().expect("spawned process id");
            let process = StdioServerProcessHandle::local(
                "test".to_string(),
                Some(LocalProcessTerminator::new(process_id)),
            );
            let mut transport = StdioServerTransport {
                inner: StdioServerTransportInner::LocalModern(inner),
                process: process.clone(),
                _local_stdio_budget_permit: Some(permit),
            };
            retained_processes.push(process);

            assert_eq!(budget.available_permits(), 0);
            retained_processes
                .last()
                .unwrap()
                .terminate()
                .await
                .unwrap();
            assert_eq!(budget.available_permits(), 0);
            transport.close().await.unwrap();
            stderr_task.await.unwrap();
            assert_eq!(budget.available_permits(), 0);
            drop(transport);
            assert_eq!(budget.available_permits(), 1);
        }

        assert_eq!(retained_processes.len(), 8);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_stdio_budget_stays_charged_through_process_group_escalation() {
        let budget = Arc::new(Semaphore::new(1));
        let permit = Arc::new(Arc::clone(&budget).try_acquire_owned().unwrap());
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg("trap '' TERM; printf 'ready\\n' >&2; while :; do sleep 60; done")
            .kill_on_drop(true)
            .process_group(0);
        let (inner, stderr) = LocalStdioTransport::spawn(command, "test".to_string()).unwrap();
        let stderr_permit = Arc::clone(&permit);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let stderr_task = tokio::spawn(async move {
            let _stderr_permit = stderr_permit;
            let mut ready_tx = Some(ready_tx);
            let mut reader = BufReader::new(stderr.expect("stderr pipe")).lines();
            while let Some(line) = reader.next_line().await.unwrap() {
                if line == "ready"
                    && let Some(ready_tx) = ready_tx.take()
                {
                    let _ = ready_tx.send(());
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(2), ready_rx)
            .await
            .expect("child readiness timeout")
            .expect("child readiness sender dropped");

        let process_id = inner.id().expect("spawned process id");
        let process = StdioServerProcessHandle::local(
            "test".to_string(),
            Some(LocalProcessTerminator::new(process_id)),
        );
        let mut transport = StdioServerTransport {
            inner: StdioServerTransportInner::LocalModern(inner),
            process: process.clone(),
            _local_stdio_budget_permit: Some(permit),
        };

        let termination_started = tokio::time::Instant::now();
        process.terminate().await.unwrap();
        let close_task = tokio::spawn(async move {
            transport.close().await.unwrap();
            transport
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!close_task.is_finished());
        assert_eq!(budget.available_permits(), 0);

        let transport = tokio::time::timeout(Duration::from_secs(5), close_task)
            .await
            .expect("process-group escalation timeout")
            .unwrap();
        assert!(termination_started.elapsed() >= PROCESS_GROUP_TERM_GRACE_PERIOD);
        stderr_task.await.unwrap();
        assert_eq!(budget.available_permits(), 0);
        drop(transport);
        assert_eq!(budget.available_permits(), 1);
    }

    #[test]
    fn remote_env_policy_uses_core_env_without_remote_source_vars() {
        let policy = ExecutorStdioServerLauncher::remote_env_policy(&[]);

        assert_eq!(policy.inherit, ShellEnvironmentPolicyInherit::Core);
        assert!(policy.include_only.is_empty());
    }

    #[test]
    fn remote_env_policy_includes_remote_source_vars_without_full_env() {
        let policy = ExecutorStdioServerLauncher::remote_env_policy(&["REMOTE_TOKEN".to_string()]);

        assert_eq!(policy.inherit, ShellEnvironmentPolicyInherit::All);
        assert!(
            policy.include_only.contains(&"REMOTE_TOKEN".to_string()),
            "remote source var should be included in executor env policy"
        );
        assert!(
            policy
                .include_only
                .contains(&crate::utils::DEFAULT_ENV_VARS[0].to_string()),
            "remote default env vars should remain available"
        );
    }

    #[test]
    fn remote_env_policy_effectively_filters_unrequested_vars() {
        let exec_policy =
            ExecutorStdioServerLauncher::remote_env_policy(&["REMOTE_TOKEN".to_string()]);
        let policy = ShellEnvironmentPolicy {
            inherit: exec_policy.inherit,
            ignore_default_excludes: exec_policy.ignore_default_excludes,
            exclude: exec_policy
                .exclude
                .iter()
                .map(|pattern| EnvironmentVariablePattern::new_case_insensitive(pattern))
                .collect(),
            r#set: exec_policy.r#set,
            include_only: exec_policy
                .include_only
                .iter()
                .map(|pattern| EnvironmentVariablePattern::new_case_insensitive(pattern))
                .collect(),
            use_profile: false,
        };

        let env = shell_environment::create_env_from_vars(
            [
                ("PATH".to_string(), "/remote/bin".to_string()),
                ("REMOTE_TOKEN".to_string(), "remote-secret".to_string()),
                (
                    "UNREQUESTED_SECRET".to_string(),
                    "must-not-pass".to_string(),
                ),
            ],
            &policy,
            /*thread_id*/ None,
        );

        assert_eq!(env.get("PATH").map(String::as_str), Some("/remote/bin"));
        assert_eq!(
            env.get("REMOTE_TOKEN").map(String::as_str),
            Some("remote-secret")
        );
        assert!(!env.contains_key("UNREQUESTED_SECRET"));
    }
}
