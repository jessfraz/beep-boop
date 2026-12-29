mod mail;
mod state;

use agent_cli::{
    background::BackgroundSettings,
    config::{self, ClientConfig},
    context::ContextStore,
    discovery, host,
    host::effects::{Admission, Capacity, HostEffects},
    instructions, jobs,
    protocol::{
        AuthStatus, CoordinatorBootstrap, CoordinatorSettings, ImportPhase, RuntimeCommand,
        RuntimeEventKind, SearchMode, TaskId, WorkerLaunch,
    },
    rex::RexClient,
    runtime::{FrameReader, decode_coordinator_event},
    service, usage,
};
use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use std::{
    env,
    fs::OpenOptions,
    io::ErrorKind,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::UnixStream,
    process::{Child, Command},
    time::{Instant, sleep, timeout},
};

#[derive(Parser)]
#[command(
    name = "beep-boop",
    version,
    about = "Background source routing and scheduled work",
    subcommand_required = true,
    arg_required_else_help = true
)]
struct Arguments {
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    runtime: Option<PathBuf>,
    #[arg(long, global = true)]
    instructions: Option<PathBuf>,
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// Connect to a coordinator through Tailscale or an existing SSH host.
    #[arg(long, global = true)]
    coordinator: Option<String>,
    /// Emit one typed event per JSON line; a response may contain multiple events.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<Action>,
}

#[derive(Subcommand)]
enum Action {
    /// Create private TOML settings without overwriting an existing file.
    Init,
    /// Apply declarative preferences while preserving private machine settings.
    Config {
        #[command(subcommand)]
        command: ConfigAction,
    },
    /// Install the headless Messages reader in the local Rex server.
    Rex {
        #[command(subcommand)]
        command: RexAction,
    },
    Login,
    Status,
    Logout,
    Usage,
    /// Show background source coverage and checkpoints.
    Sources {
        /// Show retained work, review throughput, and active source claims.
        #[arg(long)]
        diagnostics: bool,
    },
    /// Validate or reconcile Git-managed scheduled jobs, independently of sources.
    Jobs {
        #[command(subcommand)]
        command: JobsAction,
    },
    /// Read actionable notices retained by the coordinator.
    Notices {
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Show shared settings and registered machines.
    Nodes,
    /// List the native Codex threads on a registered machine.
    CodexThreads {
        #[arg(long = "host")]
        host_id: String,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long)]
        archived: bool,
    },
    /// Inspect owned worktrees or collect eligible merged worktrees.
    Resources {
        #[command(subcommand)]
        command: ResourcesAction,
    },
    /// Search and read stored task conversations.
    Tasks {
        #[command(subcommand)]
        command: TasksAction,
    },
    /// Import local Codex history without creating tasks or Rex sessions.
    Import {
        #[command(subcommand)]
        command: ImportAction,
    },
    /// Search indexed native Codex history.
    History {
        #[command(subcommand)]
        command: HistoryAction,
    },
    /// Run this machine's coordinator or registered worker service.
    Serve {
        #[arg(long, default_value_t = agent_cli::tailnet::DEFAULT_PORT, value_parser = clap::value_parser!(u16).range(1..))]
        tailnet_port: u16,
        #[arg(long, hide = true, conflicts_with = "tailnet_port")]
        local_only: bool,
        #[arg(long)]
        no_sources: bool,
        #[arg(long, hide = true)]
        coordinator_only: bool,
    },
    /// Keep this worker connected and collect eligible owned worktrees.
    Maintain {
        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u16).range(60..=3600))]
        interval_seconds: u16,
    },
    /// Bridge stdin/stdout to this machine's local coordinator.
    #[command(hide = true)]
    Rpc,
    Mail {
        #[command(subcommand)]
        command: MailAction,
    },
    #[command(hide = true)]
    MessagesRead {
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        argv: Vec<String>,
    },
}

#[derive(Subcommand)]
enum TasksAction {
    /// Release verified deleted private chats from their tasks using an audited JSON manifest.
    RetirePrivateCodex {
        manifest: PathBuf,
    },
    /// Verify a departed worker and reconcile retained private evidence without replaying prior actions.
    ReconcileLegacy {
        task_id: TaskId,
    },
    /// Route this task to an existing native Codex thread on its owning machine.
    BindCodex {
        task_id: TaskId,
        #[arg(long = "host")]
        host_id: String,
        #[arg(long = "thread")]
        thread_id: String,
    },
    List,
    Search {
        query: String,
    },
    Read {
        task_id: TaskId,
    },
    /// Stop current background work or cancel an idle workflow's follow-up.
    Stop {
        task_id: TaskId,
    },
    /// Revoke one interrupted or uncertain allocation by its exact ID.
    Recover {
        task_id: TaskId,
        #[arg(long)]
        allocation_id: String,
        #[arg(long)]
        agent_id: Option<String>,
    },
}

#[derive(Subcommand)]
enum ImportAction {
    Codex {
        /// Restrict import to these registered host IDs or names.
        #[arg(long = "host")]
        hosts: Vec<String>,
        /// Prefer this registered host for indexing; compute falls back locally.
        #[arg(long, value_name = "NAME_OR_ID", value_parser = clap::builder::NonEmptyStringValueParser::new())]
        embedding_host: Option<String>,
    },
    Status,
    /// Resume existing history indexing parked by the restart limit.
    RetryIndex,
}

#[derive(Subcommand)]
enum HistoryAction {
    Search {
        query: String,
        #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..=50))]
        limit: u32,
        #[arg(long, value_enum, default_value_t = SearchMode::Semantic)]
        mode: SearchMode,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    Apply { settings: PathBuf },
}

#[derive(Subcommand)]
enum RexAction {
    Install,
}

#[derive(Subcommand)]
enum ResourcesAction {
    List,
    Collect,
}

#[derive(Subcommand)]
enum JobsAction {
    /// Run an applied job now, choosing a schedule when it has several.
    Run {
        #[arg(value_parser = |value: &str| jobs::JobId::try_from(value.to_owned()))]
        job_id: jobs::JobId,
        #[arg(long = "schedule", value_parser = |value: &str| jobs::ScheduleId::try_from(value.to_owned()))]
        schedule_id: Option<jobs::ScheduleId>,
        /// Current request for this fresh job run.
        #[arg(long, value_parser = clap::builder::NonEmptyStringValueParser::new())]
        input: Option<String>,
        /// Forward the final result as a requested report, even if routine.
        #[arg(long)]
        notify: bool,
    },
    /// Validate the complete job catalog and preview upcoming occurrences.
    Check {
        #[arg(long = "directory")]
        directories: Vec<PathBuf>,
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u16).range(1..=100))]
        next: u16,
    },
    /// Reconcile the complete catalog; built-in source timers are unaffected.
    Sync {
        #[arg(long = "directory")]
        directories: Vec<PathBuf>,
    },
    /// List the applied jobs and their next occurrences.
    List,
    /// Show coordinator background work and retained errors.
    Status,
    /// Show an applied job's prompt, model and schedules.
    Get { id: String },
    /// Resume an interrupted run parked by the restart limit.
    Retry { id: String },
}

#[derive(Subcommand)]
enum MailAction {
    Accounts,
    Search {
        query: String,
        #[arg(long)]
        namespace: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u16,
        #[arg(long)]
        cursor: Option<String>,
    },
}

struct Wire {
    reader: Box<dyn AsyncRead + Unpin + Send>,
    writer: Box<dyn AsyncWrite + Unpin + Send>,
    child: Option<Child>,
}

struct WatchGuard(tokio::task::JoinHandle<()>);
impl Drop for WatchGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn job_directories(config: &ClientConfig, explicit: Vec<PathBuf>) -> Result<Vec<PathBuf>> {
    if explicit.is_empty() {
        ensure!(
            !config.job_directories.is_empty(),
            "Configure job_directories or pass --directory; use an empty directory to remove all managed jobs"
        );
        return Ok(config.job_directories.clone());
    }
    explicit
        .into_iter()
        .map(|path| std::path::absolute(path).map_err(Into::into))
        .collect()
}

fn startup_jobs(config: &ClientConfig) -> Option<Vec<jobs::ScheduledJob>> {
    if config.job_directories.is_empty() {
        return None;
    }
    match jobs::load(&config.job_directories) {
        Ok(jobs) => Some(jobs),
        Err(error) => {
            eprintln!(
                "Scheduled job validation failed; previously applied jobs are retained: {error:#}"
            );
            None
        }
    }
}

impl Wire {
    fn local(stream: UnixStream) -> Self {
        let (reader, writer) = stream.into_split();
        Self {
            reader: Box::new(reader),
            writer: Box::new(writer),
            child: None,
        }
    }
}

fn runtime_script(explicit: Option<PathBuf>) -> PathBuf {
    explicit
        .or_else(|| env::var_os("AGENT_RUNTIME_PATH").map(PathBuf::from))
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("runtime/dist/src/bridge.js")
        })
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = Arguments::parse();
    let action = arguments.command.take().context("Expected a subcommand")?;
    match action {
        Action::MessagesRead { argv } => {
            let output = agent_cli::sources::messages_read::capture(&argv).await?;
            println!("{}", serde_json::to_string(&output)?);
            return Ok(());
        }
        Action::Rex {
            command: RexAction::Install,
        } => {
            let installed =
                agent_cli::rex::install::install(agent_cli::rex::source::MODULE).await?;
            if arguments.json {
                println!("{}", serde_json::to_string(&installed)?);
            } else {
                println!("Messages reads configured through Rex Server");
            }
            return Ok(());
        }
        Action::Config {
            command: ConfigAction::Apply { settings },
        } => {
            let path = arguments
                .config
                .clone()
                .map(Ok)
                .unwrap_or_else(config::default_path)?;
            let result = config::apply(&path, &settings)?;
            if arguments.json {
                println!("{}", serde_json::to_string(&result)?);
            } else {
                println!(
                    "{} {}",
                    if result.changed {
                        "Updated"
                    } else {
                        "Unchanged"
                    },
                    result.path.display()
                );
            }
            return Ok(());
        }
        Action::Init => {
            let path = arguments
                .config
                .clone()
                .map(Ok)
                .unwrap_or_else(config::default_path)?;
            config::initialize(&path, arguments.coordinator.as_deref())?;
            println!("Created {}", path.display());
            return Ok(());
        }
        Action::Jobs {
            command: JobsAction::Check { directories, next },
        } => {
            let config = config::load(arguments.config.as_deref())?;
            let jobs = jobs::load(&job_directories(&config, directories)?)?;
            let now = jobs::UtcMillis::now()?;
            #[derive(serde::Serialize)]
            struct Preview {
                job_id: jobs::JobId,
                schedule_id: jobs::ScheduleId,
                timezone: jobs::TimezoneId,
                occurrences: Vec<jobs::UtcMillis>,
            }
            let mut previews = Vec::new();
            for job in jobs {
                for schedule in &job.schedules {
                    previews.push(Preview {
                        job_id: job.id.clone(),
                        schedule_id: schedule.id.clone(),
                        timezone: job.timezone.clone(),
                        occurrences: jobs::preview(
                            schedule,
                            &job.timezone,
                            now,
                            usize::from(next),
                        )?,
                    });
                }
            }
            println!("{}", serde_json::to_string_pretty(&previews)?);
            return Ok(());
        }
        Action::Mail { command } => {
            match command {
                MailAction::Accounts => println!(
                    "{}",
                    serde_json::to_string_pretty(&mail::accounts().await?)?
                ),
                MailAction::Search {
                    query,
                    namespace,
                    limit,
                    cursor,
                } => println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &mail::search(&query, namespace.as_deref(), limit, cursor.as_deref())
                            .await?
                    )?
                ),
            }
            return Ok(());
        }
        _ => {}
    }
    let directory = state::directory(arguments.state_dir.clone())?;
    let script = runtime_script(arguments.runtime.clone());
    let mut config = config::load(arguments.config.as_deref())?;
    config.launch = Some(worker_launch(&arguments, &config, &directory, &script)?);
    let coordinator = arguments
        .coordinator
        .clone()
        .or_else(|| env::var("AGENT_COORDINATOR").ok())
        .or_else(|| config.coordinator.clone());
    if let Some(value) = &coordinator {
        config::validate_coordinator(value)?;
    }
    let client = crate::ClientContext {
        config: &config,
        coordinator: coordinator.as_deref(),
        script: &script,
        directory: &directory,
    };
    if let Action::Serve {
        tailnet_port,
        local_only,
        no_sources,
        coordinator_only,
    } = action
    {
        ensure!(
            !coordinator_only || coordinator.is_none(),
            "The coordinator service cannot use a worker configuration"
        );
        if coordinator.is_some() {
            ensure!(
                !local_only,
                "A worker profile cannot start a second local coordinator"
            );
            return worker_service(client, 300).await;
        }
        if !no_sources {
            configure_messages(&config.sources).await;
        }
        let policy =
            agent_cli::tailnet::PeerPolicy::new(&config.trusted_nodes, &config.trusted_user_ids)?;
        let daemon = agent_cli::tailnet::Daemon::new(config.tailscale_socket.as_deref())?;
        let contexts = ContextStore::load(&config.context_repositories)?;
        let global = arguments
            .instructions
            .clone()
            .unwrap_or(instructions::default_path()?);
        let node = match discovery::local_node(
            None,
            config
                .launch
                .clone()
                .context("Missing local launch metadata")?,
            config.node_name.as_deref(),
            &daemon,
        )
        .await
        {
            Ok(node) => Some(node),
            Err(_) => {
                eprintln!(
                    "Local Rex is unavailable; this coordinator has no local worker until restarted."
                );
                None
            }
        };
        let bootstrap = CoordinatorBootstrap {
            settings: CoordinatorSettings {
                model: config.model.clone(),
                instructions: instructions::global(&global)?,
                context_repositories: contexts.repositories().to_vec(),
                sources: config.sources.clone(),
            },
            node,
            background: Some(BackgroundSettings {
                poll_interval_seconds: u32::try_from(config.poll_interval_seconds)?,
                sources: !no_sources,
                jobs: startup_jobs(&config),
            }),
        };
        return service::serve_configured(
            &script,
            &directory,
            (!local_only).then_some(tailnet_port),
            policy,
            daemon,
            bootstrap,
        )
        .await;
    }
    if matches!(action, Action::Rpc) {
        ensure!(
            coordinator.is_none(),
            "RPC must run on the selected coordinator"
        );
        return service::relay(
            local_connection(&script, &directory, arguments.config.as_deref()).await?,
        )
        .await;
    }
    if let Action::Maintain { interval_seconds } = action {
        ensure!(
            coordinator.is_some(),
            "Worker service requires a selected remote coordinator"
        );
        return worker_service(client, interval_seconds).await;
    }
    let command = match action {
        Action::Login => RuntimeCommand::Login,
        Action::Status => RuntimeCommand::Status,
        Action::Usage => RuntimeCommand::Usage {
            provider: environment(client).await?.model.provider,
        },
        Action::Logout => RuntimeCommand::Logout,
        Action::Sources { diagnostics } => {
            if diagnostics {
                RuntimeCommand::SourceDiagnostics
            } else {
                RuntimeCommand::SourceStates
            }
        }
        Action::Jobs { command } => match command {
            JobsAction::Run {
                job_id,
                schedule_id,
                input,
                notify,
            } => RuntimeCommand::RunJob {
                job_id,
                schedule_id,
                request_id: uuid::Uuid::new_v4().to_string(),
                input,
                notify: notify.then_some(true),
            },
            JobsAction::Sync { directories } => {
                ensure!(
                    coordinator.is_none(),
                    "Run jobs sync on the coordinator in the checkout that owns the job files; client paths cannot select the coordinator's working directory"
                );
                RuntimeCommand::SyncJobs {
                    jobs: jobs::load(&job_directories(&config, directories)?)?,
                }
            }
            JobsAction::List => RuntimeCommand::ListJobs,
            JobsAction::Status => RuntimeCommand::JobStatus,
            JobsAction::Get { id } => RuntimeCommand::ReadJob {
                job_id: jobs::JobId::try_from(id)?,
            },
            JobsAction::Retry { id } => RuntimeCommand::RetryJob {
                job_id: jobs::JobId::try_from(id)?,
            },
            JobsAction::Check { .. } => bail!("Job checks must run locally"),
        },
        Action::Import { command } => match command {
            ImportAction::Codex {
                hosts,
                embedding_host,
            } => RuntimeCommand::ImportCodex {
                hosts,
                embedding_host,
            },
            ImportAction::Status => RuntimeCommand::ImportStatus,
            ImportAction::RetryIndex => RuntimeCommand::RetryHistoryIndex,
        },
        Action::History { command } => match command {
            HistoryAction::Search { query, limit, mode } => {
                RuntimeCommand::SearchHistory { query, limit, mode }
            }
        },
        Action::CodexThreads {
            host_id,
            cursor,
            archived,
        } => RuntimeCommand::CodexThreads {
            host_id,
            cursor,
            archived,
        },
        Action::Notices { cursor } => RuntimeCommand::ListNotices { cursor },
        Action::Nodes => RuntimeCommand::Environment { telemetry: false },
        Action::Resources { command } => match command {
            ResourcesAction::List => RuntimeCommand::ListResources,
            ResourcesAction::Collect => RuntimeCommand::CollectResources {
                host_id: RexClient::new(None).whoami().await?.host_id.to_string(),
            },
        },
        Action::Tasks { command } => match command {
            TasksAction::RetirePrivateCodex { manifest } => {
                RuntimeCommand::RetirePrivateCodexChats {
                    chats: serde_json::from_reader(
                        std::fs::File::open(&manifest)
                            .context("Open the private chat retirement manifest")?,
                    )
                    .context("Read the private chat retirement manifest")?,
                }
            }
            TasksAction::Stop { task_id } => RuntimeCommand::StopTask { task_id },
            TasksAction::ReconcileLegacy { task_id } => {
                RuntimeCommand::ReconcileLegacyWorker { task_id }
            }
            TasksAction::BindCodex {
                task_id,
                host_id,
                thread_id,
            } => RuntimeCommand::BindCodexThread {
                task_id,
                host_id,
                thread_id,
            },
            TasksAction::List => return list_tasks(client, arguments.json).await,
            TasksAction::Search { query } => RuntimeCommand::SearchTasks { query },
            TasksAction::Read { task_id } => RuntimeCommand::ReadTask { task_id },
            TasksAction::Recover {
                task_id,
                allocation_id,
                agent_id,
            } => RuntimeCommand::RevokeAllocation {
                task_id,
                allocation_id,
                agent_id,
            },
        },
        _ => bail!("Unsupported client command"),
    };
    let importing = matches!(command, RuntimeCommand::ImportCodex { .. });
    let mut partial = None;
    let mut last_progress = None;
    request(client, &command, |event| {
        if let RuntimeEventKind::ImportProgress { progress } = &event {
            if importing && matches!(progress.phase, ImportPhase::Partial) {
                partial = Some(progress.gap_count);
            }
            let key = (
                std::mem::discriminant(&progress.phase),
                progress.threads_seen / 100,
                progress
                    .threads_imported
                    .saturating_add(progress.threads_unchanged)
                    / 100,
                progress.items_added / 1000,
            );
            if !arguments.json && last_progress.replace(key) == Some(key) {
                return Ok(());
            }
        }
        display(&event, arguments.json)
    })
    .await?;
    if let Some(gaps) = partial {
        bail!(
            "History import is partial ({gaps} gaps); committed history and checkpoints are retained"
        );
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct ClientContext<'a> {
    config: &'a ClientConfig,
    coordinator: Option<&'a str>,
    script: &'a Path,
    directory: &'a Path,
}

async fn list_tasks(client: ClientContext<'_>, json: bool) -> Result<()> {
    let mut cursor = String::new();
    let mut tasks = Vec::new();
    loop {
        let mut page = None;
        request(
            client,
            &RuntimeCommand::ListTasks {
                cursor: Some(cursor.clone()),
            },
            |event| {
                let RuntimeEventKind::Tasks { tasks, cursor } = event else {
                    bail!("Unexpected task inventory response");
                };
                ensure!(
                    page.replace((tasks, cursor)).is_none(),
                    "Unexpected extra task inventory page"
                );
                Ok(())
            },
        )
        .await?;
        let (records, next) =
            page.context("Coordinator completed without a task inventory page")?;
        tasks.extend(records);
        let Some(next) = next else { break };
        ensure!(next != cursor, "Task inventory cursor did not advance");
        cursor = next;
    }
    // The coordinator reads immutable admission slots in bounded pages. Keep
    // the CLI's single result and last-updated order for all existing callers.
    tasks.sort_by(|left, right| {
        right.updated_at.cmp(&left.updated_at).then_with(|| {
            uuid::Uuid::from(left.id.clone()).cmp(&uuid::Uuid::from(right.id.clone()))
        })
    });
    display(
        &RuntimeEventKind::Tasks {
            tasks,
            cursor: None,
        },
        json,
    )
}

async fn environment(client: ClientContext<'_>) -> Result<CoordinatorSettings> {
    let mut settings = None;
    request(
        client,
        &RuntimeCommand::Environment { telemetry: false },
        |event| {
            if let RuntimeEventKind::Environment {
                settings: selected, ..
            } = event
            {
                settings = Some(selected);
            }
            Ok(())
        },
    )
    .await?;
    settings.context("Coordinator returned no shared settings")
}

fn service_notice(message: impl std::fmt::Display) {
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    eprintln!("[{timestamp}] {message}");
}

async fn configure_messages(sources: &[agent_cli::sources::SourceConfig]) {
    if sources.iter().any(|source| {
        matches!(
            source,
            agent_cli::sources::SourceConfig::Messages { enabled: true, .. }
        )
    }) && let Err(error) = agent_cli::rex::install::install(agent_cli::rex::source::MODULE).await
    {
        service_notice(format_args!("Messages Rex setup is unavailable: {error}"));
    }
}

async fn worker_service(client: ClientContext<'_>, interval: u16) -> Result<()> {
    let ClientContext {
        config,
        coordinator,
        script,
        directory,
    } = client;
    ensure!(
        coordinator.is_some(),
        "A worker needs a selected coordinator"
    );
    let daemon = agent_cli::tailnet::Daemon::new(config.tailscale_socket.as_deref())?;
    let executor = Arc::new(
        host::Executor::with_tailscale(directory, daemon.clone())
            .with_browser(script, config.browser.clone()),
    );
    let mut delay = 1;
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    loop {
        // Registration owns no effects yet, so shutdown can cancel this setup.
        let register = async {
            let node = discovery::local_node(
                coordinator,
                config
                    .launch
                    .clone()
                    .context("Missing worker launch metadata")?,
                config.node_name.as_deref(),
                &daemon,
            )
            .await?;
            let settings = environment(client).await?;
            configure_messages(&settings.sources).await;
            let mut wire = connection(client, false).await?;
            write_command(
                &mut *wire.writer,
                &RuntimeCommand::ConnectWorker { node: node.clone() },
            )
            .await?;
            let mut reader = FrameReader::new(BufReader::new(wire.reader));
            let frame = reader
                .next_frame()
                .await?
                .context("Coordinator closed the worker registration")?;
            ensure!(
                matches!(
                    decode_coordinator_event(&frame)?,
                    RuntimeEventKind::WorkerReady { .. }
                ),
                "Coordinator did not accept this worker"
            );
            Ok::<_, anyhow::Error>((node, reader, wire.writer, wire.child))
        };
        let registered = tokio::select! {
            registered = register => registered,
            signal = &mut shutdown => { signal?; return Ok(()); }
        };
        if let Ok((node, mut reader, mut writer, child)) = registered {
            delay = 1;
            service_notice(format_args!("Worker connected as {}.", node.name));
            // Collection needs another connection while this one serves effects.
            let profile = config.clone();
            let target = coordinator.map(str::to_owned);
            let runtime = script.to_owned();
            let state = directory.to_owned();
            let collection = WatchGuard(tokio::spawn(async move {
                let client = ClientContext {
                    config: &profile,
                    coordinator: target.as_deref(),
                    script: &runtime,
                    directory: &state,
                };
                loop {
                    if request(
                        client,
                        &RuntimeCommand::CollectResources {
                            host_id: node.host_id.clone(),
                        },
                        |_| Ok(()),
                    )
                    .await
                    .is_err()
                    {
                        service_notice(
                            "Worker cleanup could not complete; saved ownership is retained.",
                        );
                    }
                    sleep(Duration::from_secs(interval.into())).await;
                }
            }));
            let mut effects = HostEffects::new(Capacity::RegisteredWorker);
            let result = async {
                loop {
                    tokio::select! {
                        signal = &mut shutdown => { signal?; return Ok::<_, anyhow::Error>(true); }
                        completed = effects.next(), if !effects.is_empty() => {
                            let reply = completed?.context("Worker effect queue closed")?;
                            write_command(&mut *writer, &RuntimeCommand::HostReply { call_id: reply.call_id, result: reply.result }).await?;
                        }
                        frame = reader.next_frame() => {
                            let frame = frame?.context("Coordinator closed the worker connection")?;
                            match decode_coordinator_event(&frame)? {
                                RuntimeEventKind::HostCancel { call_id } => { effects.cancel(&call_id); }
                                RuntimeEventKind::HostCall { call_id, command } => {
                                    let executor = executor.clone();
                                    if let Admission::Rejected(reply) = effects.spawn(call_id, |cancelled| async move {
                                        executor.execute_cancelled(*command, cancelled).await
                                    })? {
                                        write_command(&mut *writer, &RuntimeCommand::HostReply { call_id: reply.call_id, result: reply.result }).await?;
                                    }
                                }
                                _ => bail!("Unexpected event on the registered worker connection"),
                            }
                        }
                    }
                }
            }.await;
            drop(collection);
            // Reconnecting must not abandon a write admitted by this connection.
            let mut draining = effects.shutdown();
            let mut drained = Ok(());
            while let Some(reply) = draining.next().await {
                let delivery = match reply {
                    Ok(reply) => {
                        write_command(
                            &mut *writer,
                            &RuntimeCommand::HostReply {
                                call_id: reply.call_id,
                                result: reply.result,
                            },
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                drained = drained.and(delivery);
            }
            let closed = close_connection(&mut *writer, child).await;
            if result.as_ref().is_ok_and(|stopped| *stopped) {
                return result.map(|_| ()).and(drained).and(closed);
            }
        }
        service_notice(format_args!(
            "Worker connection unavailable; retrying in {delay}s. Saved work is retained."
        ));
        tokio::select! {
            _ = sleep(Duration::from_secs(delay)) => {}
            signal = &mut shutdown => { signal?; return Ok(()); }
        }
        delay = (delay * 2).min(30);
    }
}

fn worker_launch(
    arguments: &Arguments,
    config: &ClientConfig,
    directory: &Path,
    script: &Path,
) -> Result<WorkerLaunch> {
    let instructions = arguments
        .instructions
        .clone()
        .unwrap_or(instructions::default_path()?);
    Ok(WorkerLaunch {
        state_dir: Some(
            std::path::absolute(directory)?
                .to_string_lossy()
                .into_owned(),
        ),
        runtime: Some(std::path::absolute(script)?.to_string_lossy().into_owned()),
        config: config
            .path
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned()),
        instructions: Some(
            std::path::absolute(instructions)?
                .to_string_lossy()
                .into_owned(),
        ),
        model: None,
    })
}

async fn local_connection(
    script: &Path,
    directory: &Path,
    config_path: Option<&Path>,
) -> Result<UnixStream> {
    match service::connect(directory).await {
        Ok(stream) => return Ok(stream),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) => {}
        Err(error) => return Err(error).context("Could not connect to the local coordinator"),
    }
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(directory.join("coordinator.log"))?;
    let mut command = local_service_command(&config::program()?, script, directory, config_path);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log));
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command
        .spawn()
        .context("Could not start the local coordinator")?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(stream) = service::connect(directory).await {
            return Ok(stream);
        }
        if let Some(status) = child.try_wait()? {
            // A simultaneous client may have won the writer lock.
            if let Ok(stream) = service::connect(directory).await {
                return Ok(stream);
            }
            bail!("Coordinator exited with {status}; see its private coordinator.log");
        }
        ensure!(
            Instant::now() < deadline,
            "Coordinator startup timed out; inspect its private log before retrying"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

fn local_service_command(
    program: &Path,
    script: &Path,
    directory: &Path,
    config_path: Option<&Path>,
) -> Command {
    let mut command = Command::new(program);
    if let Some(path) = config_path {
        command.arg("--config").arg(path);
    }
    command
        .arg("--state-dir")
        .arg(directory)
        .arg("--runtime")
        .arg(script)
        .arg("serve")
        .arg("--local-only");
    command
}

fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

async fn connection(client: ClientContext<'_>, login: bool) -> Result<Wire> {
    let ClientContext {
        config,
        coordinator,
        script,
        directory,
    } = client;
    let Some(coordinator) = coordinator else {
        return Ok(Wire::local(
            local_connection(script, directory, config.path.as_deref()).await?,
        ));
    };
    if let Some(address) = coordinator.strip_prefix("tailscale://") {
        let address = config::tailnet_address(address)?;
        let policy =
            agent_cli::tailnet::PeerPolicy::new(&config.trusted_nodes, &config.trusted_user_ids)?;
        let daemon = agent_cli::tailnet::Daemon::new(config.tailscale_socket.as_deref())?;
        let stream = agent_cli::tailnet::connect(address, &policy, &daemon).await?;
        let (reader, writer) = stream.into_split();
        return Ok(Wire {
            reader: Box::new(reader),
            writer: Box::new(writer),
            child: None,
        });
    }
    let mut command = Command::new("ssh");
    command.args(["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]);
    if login {
        command.args([
            "-o",
            "ExitOnForwardFailure=yes",
            "-L",
            "1455:127.0.0.1:1455",
        ]);
    }
    let remote = format!(
        "{} rpc",
        quoted(
            config
                .coordinator_program
                .as_deref()
                .unwrap_or(env!("CARGO_PKG_NAME"))
        )
    );
    command
        .arg("--")
        .arg(coordinator)
        .arg(remote)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .context("Could not start the coordinator SSH connection")?;
    let reader = child.stdout.take().context("SSH output is unavailable")?;
    let writer = child.stdin.take().context("SSH input is unavailable")?;
    Ok(Wire {
        reader: Box::new(reader),
        writer: Box::new(writer),
        child: Some(child),
    })
}

async fn write_command(
    writer: &mut (dyn AsyncWrite + Unpin + Send),
    command: &RuntimeCommand,
) -> Result<()> {
    let mut bytes = serde_json::to_vec(command)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

async fn close_connection(
    writer: &mut (dyn AsyncWrite + Unpin + Send),
    child: Option<Child>,
) -> Result<()> {
    let stopped = writer.shutdown().await.map_err(anyhow::Error::from);
    let reaped = async {
        if let Some(mut child) = child {
            match timeout(Duration::from_secs(3), child.wait()).await {
                Ok(status) => ensure!(status?.success(), "Coordinator SSH connection failed"),
                Err(_) => {
                    child.kill().await?;
                    child.wait().await?;
                }
            }
        }
        Ok(())
    }
    .await;
    stopped.and(reaped)
}

async fn request(
    client: ClientContext<'_>,
    command: &RuntimeCommand,
    mut receive: impl FnMut(RuntimeEventKind) -> Result<()>,
) -> Result<()> {
    let login = matches!(command, RuntimeCommand::Login);
    let mut wire = connection(client, login).await?;
    let relay_needed = match (
        login,
        client
            .coordinator
            .and_then(|value| value.strip_prefix("tailscale://")),
    ) {
        (true, Some(address)) => {
            let address = config::tailnet_address(address)?;
            let daemon =
                agent_cli::tailnet::Daemon::new(client.config.tailscale_socket.as_deref())?;
            address.ip() != agent_cli::tailnet::self_address(0, &daemon).await?.ip()
        }
        _ => false,
    };
    let mut callback = if relay_needed {
        Some(agent_cli::callback::CallbackRelay::bind()?)
    } else {
        None
    };
    let result = async {
        write_command(&mut *wire.writer, command).await?;
        let mut reader = FrameReader::new(BufReader::new(wire.reader));
        let mut received = false;
        loop {
            let frame = tokio::select! {
                frame = reader.next_frame() => frame?.context("Coordinator disconnected; saved work is retained")?,
                target = async {
                    match callback.as_mut() {
                        Some(callback) => callback.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    write_command(&mut *wire.writer, &RuntimeCommand::OAuthCallback { target: target? }).await?;
                    continue;
                }
            };
            match decode_coordinator_event(&frame)? {
                RuntimeEventKind::Done => {
                    ensure!(
                        received || matches!(command, RuntimeCommand::BindCodexThread { .. } | RuntimeCommand::StopTask { .. } | RuntimeCommand::RetirePrivateCodexChats { .. }),
                        "Coordinator completed without a result"
                    );
                    return Ok(());
                }
                RuntimeEventKind::Failure { message, .. } => bail!("{message}"),
                RuntimeEventKind::HostCall { .. } => {
                    bail!("Unexpected host call on a client connection");
                }
                RuntimeEventKind::AuthorizationUrl { url } => {
                    ensure!(url.starts_with("https://auth.openai.com/"), "Unexpected authorization host");
                    let status = std::process::Command::new("open")
                        .args(["-a", "Google Chrome", &url])
                        .status()
                        .context("Could not open Chrome for ChatGPT sign-in")?;
                    ensure!(status.success(), "Chrome did not open");
                    eprintln!("Finish ChatGPT sign-in in Chrome.");
                }
                event => receive(event)?,
            }
            received = true;
        }
    }.await;
    let closed = close_connection(&mut *wire.writer, wire.child).await;
    result.and(closed)
}

fn display(event: &RuntimeEventKind, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(event)?);
        return Ok(());
    }
    match event {
        RuntimeEventKind::ImportProgress { progress } => {
            println!(
                "{}: {} imported, {} unchanged, {} seen; {} items added, {} assets, {} gaps",
                import_phase_name(&progress.phase),
                progress.threads_imported,
                progress.threads_unchanged,
                progress.threads_seen,
                progress.items_added,
                progress.assets_saved,
                progress.gap_count
            );
            if matches!(progress.phase, ImportPhase::Complete | ImportPhase::Partial) {
                for gap in progress.gaps.iter().take(3) {
                    eprintln!("  {gap}");
                }
                if progress.gaps.len() > 3 {
                    eprintln!(
                        "  {} more gaps; use --json for details.",
                        progress.gaps.len() - 3
                    );
                }
            }
        }
        RuntimeEventKind::SavedMatches { matches, gaps } => {
            for found in matches {
                let Some(source) = &found.imported else {
                    continue;
                };
                println!(
                    "{}  {}
  host {}  thread {}
{}
",
                    found.title,
                    source.thread.cwd,
                    source.host_id.as_deref().unwrap_or("unknown"),
                    source.thread.id,
                    found.excerpt.chars().take(240).collect::<String>()
                );
            }
            for gap in gaps.iter().take(3) {
                eprintln!("Search coverage: {gap}");
            }
            if gaps.len() > 3 {
                eprintln!(
                    "{} more retrieval gaps; use --json for details.",
                    gaps.len() - 3
                );
            }
        }
        RuntimeEventKind::AuthStatus { status } => match status {
            AuthStatus::SignedOut => println!("Not signed in. Run beep-boop login."),
            AuthStatus::NeedsSignIn { .. } => {
                println!("ChatGPT needs sign-in. Run beep-boop login.")
            }
            AuthStatus::Connected { account, .. } => println!(
                "Using ChatGPT plan{}.",
                account
                    .email
                    .as_ref()
                    .map(|email| format!(": {email}"))
                    .unwrap_or_default()
            ),
        },
        RuntimeEventKind::Usage { usage } => {
            print!("{}", usage::format_status(usage, SystemTime::now()))
        }
        RuntimeEventKind::Tasks { tasks, .. } => {
            for task in tasks {
                println!("{}  {}", task.id, task.title);
            }
        }
        RuntimeEventKind::Resources { resources } => {
            println!("{}", agent_cli::resources::format_inventory(resources));
        }
        RuntimeEventKind::Notices { notices, cursor } => {
            if notices.is_empty() {
                println!("No actionable notices on this page.");
            }
            for notice in notices {
                if let Some(task_id) = &notice.task_id {
                    println!("{}  task {task_id}", notice.id);
                } else {
                    println!("{}", notice.id);
                }
                println!("{}", notice.text);
            }
            if let Some(cursor) = cursor {
                println!("Continue with --cursor {cursor}");
            }
        }
        RuntimeEventKind::CodexThreads { page } => {
            println!("{}", serde_json::to_string_pretty(page)?);
        }
        RuntimeEventKind::Sources { sources } => {
            println!("{}", agent_cli::source_view::format(sources));
        }
        RuntimeEventKind::SourceDiagnostics { diagnostics } => {
            println!("{}", serde_json::to_string_pretty(diagnostics)?);
        }
        event @ (RuntimeEventKind::JobsSynced { .. }
        | RuntimeEventKind::JobStatus { .. }
        | RuntimeEventKind::JobRun { .. }
        | RuntimeEventKind::ScheduledJobs { .. }
        | RuntimeEventKind::ScheduledJob { .. }) => {
            if let Some(text) = agent_cli::job_view::event(event) {
                println!("{text}");
            }
        }
        RuntimeEventKind::Task { task, history } => println!("{}\n\n{history}", task.title),
        RuntimeEventKind::Environment {
            nodes,
            online_host_ids,
            ..
        } => {
            for node in nodes {
                println!(
                    "{}  {}  {}",
                    node.host_id,
                    node.name,
                    if online_host_ids.contains(&node.host_id) {
                        "online"
                    } else {
                        "offline"
                    }
                );
            }
        }
        RuntimeEventKind::Notice { text, .. } => println!("{text}"),
        _ => {}
    }
    Ok(())
}
fn import_phase_name(phase: &ImportPhase) -> &'static str {
    match phase {
        ImportPhase::Discovering => "Discovering",
        ImportPhase::Importing => "Importing",
        ImportPhase::Indexing => "Indexing",
        ImportPhase::Complete => "Complete",
        ImportPhase::Partial => "Partial",
    }
}

#[cfg(test)]
mod tests {
    use crate::{Action, Arguments, local_service_command};
    use clap::Parser;
    use std::path::Path;
    #[test]
    fn serve_defaults_to_the_tailnet_port_and_rejects_invalid_or_conflicting_overrides() {
        let parsed = Arguments::try_parse_from(["agent", "serve"]).unwrap();
        assert!(matches!(
            parsed.command,
            Some(Action::Serve {
                tailnet_port: 43_187,
                local_only: false,
                ..
            })
        ));
        let parsed =
            Arguments::try_parse_from(["agent", "serve", "--tailnet-port", "50000"]).unwrap();
        assert!(matches!(
            parsed.command,
            Some(Action::Serve {
                tailnet_port: 50_000,
                local_only: false,
                ..
            })
        ));
        let parsed = Arguments::try_parse_from(["agent", "serve", "--local-only"]).unwrap();
        assert!(matches!(
            parsed.command,
            Some(Action::Serve {
                local_only: true,
                ..
            })
        ));
        for arguments in [
            vec!["agent", "serve", "--tailnet-port", "0"],
            vec!["agent", "serve", "--tailnet-port", "65536"],
            vec!["agent", "serve", "--local-only", "--tailnet-port", "43187"],
        ] {
            assert!(Arguments::try_parse_from(arguments).is_err());
        }
    }

    #[test]
    fn implicit_local_startup_preserves_paths_and_selects_only_the_unix_transport() {
        let program = Path::new("/example/agent");
        let script = Path::new("/example/runtime with spaces/bridge.js");
        let state = Path::new("/example/private state");
        let config = Path::new("/example/private config.toml");
        for selected in [None, Some(config)] {
            let command = local_service_command(program, script, state, selected);
            let native = command.as_std();
            let parsed = Arguments::try_parse_from(
                std::iter::once(native.get_program()).chain(native.get_args()),
            )
            .unwrap();
            assert_eq!(parsed.runtime.as_deref(), Some(script));
            assert_eq!(parsed.state_dir.as_deref(), Some(state));
            assert_eq!(parsed.config.as_deref(), selected);
            assert!(matches!(
                parsed.command,
                Some(Action::Serve {
                    local_only: true,
                    no_sources: false,
                    ..
                })
            ));
        }
    }
}
