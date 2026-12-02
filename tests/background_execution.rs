//! Scheduled work uses the real coordinator, Rust broker and an isolated Codex daemon.
use agent_cli::{
    background::{self, BackgroundSettings},
    broker::Broker,
    codex::{Codex, TurnState},
    jobs::{JobSchedule, ScheduledJob},
    models::ModelSelection,
    protocol::{
        AgentNode, CoordinatorBootstrap, CoordinatorSettings, RuntimeCommand, RuntimeEventKind,
        TaskId, TaskRecord, WorkerLaunch,
    },
    runtime::{Runtime, RuntimeCall},
};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

struct BackgroundOwner(tokio::task::JoinHandle<anyhow::Result<()>>);
impl Drop for BackgroundOwner {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn collect(mut call: RuntimeCall) -> Vec<RuntimeEventKind> {
    let mut events = Vec::new();
    loop {
        let event = timeout(Duration::from_secs(8), call.events.recv())
            .await
            .expect("The runtime request did not finish")
            .expect("The runtime request closed without its terminal event");
        if let RuntimeEventKind::Failure { message, .. } = &event {
            panic!("Runtime request failed: {message}");
        }
        if matches!(event, RuntimeEventKind::Done) {
            return events;
        }
        assert!(
            !matches!(event, RuntimeEventKind::HostCall { .. }),
            "Background effects must retain their background transport owner"
        );
        events.push(event);
    }
}

async fn task(runtime: &Runtime, id: &TaskId) -> (TaskRecord, String) {
    collect(
        runtime
            .request(RuntimeCommand::ReadTask {
                task_id: id.clone(),
            })
            .await
            .unwrap(),
    )
    .await
    .into_iter()
    .find_map(|event| match event {
        RuntimeEventKind::Task { task, history } => Some((*task, history)),
        _ => None,
    })
    .expect("The task must retain its native conversation")
}

fn job(id: &str, prompt: &str, directory: &Path) -> ScheduledJob {
    ScheduledJob {
        priority: agent_cli::jobs::JobPriority::Normal,
        mail_routes: None,
        id: id.to_owned().try_into().unwrap(),
        title: format!("Background {id}"),
        prompt: prompt.into(),
        model: ModelSelection::default(),
        timezone: "Etc/UTC".to_owned().try_into().unwrap(),
        cwd: directory.to_string_lossy().into_owned(),
        revision: "fixture".into(),
        schedules: vec![JobSchedule {
            id: "daily".to_owned().try_into().unwrap(),
            recurrence: "DTSTART:20990101T090000Z\nRRULE:FREQ=DAILY"
                .to_owned()
                .try_into()
                .unwrap(),
            focus: None,
            prompt: None,
        }],
    }
}

#[tokio::test]
async fn scheduled_jobs_use_separate_native_turns_and_reconcile_a_user_stop() {
    // The broker discovers the daemon using CODEX_HOME. Run its entire process
    // inside an isolated profile so no test can connect to a developer's daemon.
    let Ok(fixture) = std::env::var("BEEP_BOOP_SCHEDULED_TEST_ROOT") else {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "scheduled_jobs_use_separate_native_turns_and_reconcile_a_user_stop",
                "--nocapture",
            ])
            .env("BEEP_BOOP_SCHEDULED_TEST_ROOT", dir.path())
            .env("CODEX_HOME", dir.path().join("codex"))
            .env("OPENAI_API_KEY", "")
            .env_remove("AGENT_COORDINATOR")
            .status()
            .unwrap();
        assert!(result.success(), "isolated scheduled-job test failed");
        return;
    };
    timeout(Duration::from_secs(65), exercise(Path::new(&fixture)))
        .await
        .expect("native jobs did not settle");
}

async fn exercise(root: &Path) {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = std::env::var_os("AGENT_RUNTIME_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo.join("runtime/dist/src/bridge.js"));
    let mut model = Command::new("node")
        .arg(repo.join("tests/fixtures/codex-scheduled-model.cjs"))
        .arg(root)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let port: u16 = BufReader::new(model.stdout.take().unwrap())
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap()
        .parse()
        .unwrap();
    let home = root.join("codex");
    let sockets = home.join("app-server-control");
    fs::create_dir_all(&sockets).unwrap();
    fs::write(
        home.join("config.toml"),
        format!(
            r#"model = "fixture"
model_provider = "fixture"
[model_providers.fixture]
name = "fixture"
base_url = "http://127.0.0.1:{port}/v1"
wire_api = "responses"
stream_max_retries = 0
request_max_retries = 0
"#
        ),
    )
    .unwrap();
    let mut daemon = Command::new("codex")
        .args(["app-server", "--listen"])
        .arg(format!(
            "unix://{}",
            sockets.join("app-server-control.sock").display()
        ))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", &home)
        .env("CODEX_HOME", &home)
        .current_dir(root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut observer = loop {
        if let Some(code) = daemon.try_wait().unwrap() {
            panic!("isolated Codex daemon exited: {code}");
        }
        if sockets.join("app-server-control.sock").exists()
            && let Ok(client) = Codex::connect().await
        {
            break client;
        }
        sleep(Duration::from_millis(30)).await;
    };
    let instructions = root.join("AGENTS.md");
    fs::write(&instructions, "Use only the synthetic source.").unwrap();
    let host_id = "11111111-1111-4111-8111-111111111111";
    let bootstrap = CoordinatorBootstrap {
        node: Some(AgentNode {
            host_id: host_id.into(),
            name: "fixture".into(),
            home_directory: root.to_string_lossy().into_owned(),
            agent_program: "/fixture/agent".into(),
            rex_server: None,
            coordinator: None,
            capabilities: None,
            machine: None,
            launch: WorkerLaunch {
                instructions: Some(instructions.to_string_lossy().into_owned()),
                state_dir: None,
                runtime: None,
                config: None,
                model: None,
            },
        }),
        settings: CoordinatorSettings {
            model: ModelSelection::default(),
            instructions: String::new(),
            context_repositories: vec![],
            sources: vec![],
        },
        background: None,
    };
    let runtime = Arc::new(Runtime::start(&script, root).unwrap());
    collect(
        runtime
            .request(RuntimeCommand::ConfigureCoordinator {
                bootstrap: bootstrap.clone(),
            })
            .await
            .unwrap(),
    )
    .await;
    collect(
        runtime
            .request(RuntimeCommand::SetConnectedNodes {
                host_ids: vec![host_id.into()],
            })
            .await
            .unwrap(),
    )
    .await;
    let alpha = job("alpha", "scheduled-alpha-fixture", root);
    let beta = job("beta", "scheduled-beta-fixture", root);
    let broker = Arc::new(Broker::new(Some(&bootstrap), root).unwrap());
    let running = runtime.clone();
    let background = BackgroundOwner(tokio::spawn(async move {
        background::run(
            running,
            broker,
            BackgroundSettings {
                poll_interval_seconds: 60,
                sources: false,
                jobs: Some(vec![alpha, beta]),
            },
        )
        .await
    }));
    timeout(Duration::from_secs(8), async {
        loop {
            let events = collect(runtime.request(RuntimeCommand::ListJobs).await.unwrap()).await;
            if events.iter().any(|event| {
                matches!(event, RuntimeEventKind::ScheduledJobs { jobs } if jobs.len() == 2)
            }) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut ids = Vec::new();
    for name in ["alpha", "beta"] {
        ids.push(
            collect(
                runtime
                    .request(RuntimeCommand::RunJob {
                        job_id: name.to_owned().try_into().unwrap(),
                        schedule_id: None,
                        request_id: format!("manual-{name}"),
                        input: None,
                    })
                    .await
                    .unwrap(),
            )
            .await
            .into_iter()
            .find_map(|event| match event {
                RuntimeEventKind::JobRun { run } => Some(run.task_id),
                _ => None,
            })
            .unwrap(),
        );
    }

    for job in ["alpha", "beta"] {
        while !root.join(format!("{job}.requests")).exists() {
            sleep(Duration::from_millis(30)).await;
        }
    }
    #[derive(serde::Deserialize)]
    struct NativeTurn {
        thread_id: String,
        turn_id: String,
    }
    let mut native = Vec::new();
    for id in ["alpha", "beta"] {
        let data = fs::read_to_string(root.join(format!("{id}.requests"))).unwrap();
        let turn: NativeTurn =
            serde_json::from_str(&data).expect("exactly one native model request");
        native.push((turn.thread_id, turn.turn_id));
    }
    assert_ne!(native[0].0, native[1].0);
    observer
        .interrupt_turn(&native[0].0, &native[0].1)
        .await
        .unwrap();
    assert!(matches!(
        observer
            .turn_state(&native[1].0, &native[1].1)
            .await
            .unwrap(),
        TurnState::Running
    ));
    fs::write(root.join("beta.release"), "").unwrap();
    loop {
        let (alpha, _) = task(&runtime, &ids[0]).await;
        let (beta, _) = task(&runtime, &ids[1]).await;
        if alpha.pending.is_empty() && beta.pending.is_empty() {
            assert!(
                alpha.summary.to_lowercase().contains("interrupt"),
                "{}",
                alpha.summary
            );
            assert!(
                beta.summary.contains("Completed beta fixture."),
                "{}",
                beta.summary
            );
            break;
        }
        sleep(Duration::from_millis(70)).await;
    }
    assert!(matches!(
        observer
            .turn_state(&native[0].0, &native[0].1)
            .await
            .unwrap(),
        TurnState::Interrupted
    ));
    assert!(matches!(
        observer
            .turn_state(&native[1].0, &native[1].1)
            .await
            .unwrap(),
        TurnState::Completed { .. }
    ));
    background.0.abort();
    while Arc::strong_count(&runtime) > 1 {
        sleep(Duration::from_millis(10)).await;
    }
    Arc::try_unwrap(runtime)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    daemon.kill().await.unwrap();
    model.kill().await.unwrap();
}
