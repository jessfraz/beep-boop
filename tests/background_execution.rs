//! Real scheduled Pi workers execute locally. Only their model responses are synthetic.
use agent_cli::{
    background::{self, BackgroundSettings},
    broker::Broker,
    jobs::{JobSchedule, ScheduledJob},
    models::ModelSelection,
    protocol::{
        AgentNode, CoordinatorBootstrap, CoordinatorSettings, RuntimeCommand, RuntimeEventKind,
        TaskId, TaskRecord, WorkerLaunch,
    },
    runtime::{Runtime, RuntimeCall},
};
use serde::Serialize;
use std::{fs, path::Path, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};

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
        inbox_exclusions: None,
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

#[derive(Serialize)]
struct CommandArguments {
    program: &'static str,
    args: Vec<String>,
    cwd: String,
    timeout_seconds: u16,
}

#[derive(Serialize)]
#[serde(untagged)]
enum ModelStep {
    Tool {
        tool: &'static str,
        args: CommandArguments,
    },
    Text {
        text: String,
    },
}

fn steps(root: &Path, job: &str) -> [ModelStep; 2] {
    let hold = r#"
        const fs = require('node:fs');
        const name = process.argv[1];
        fs.appendFileSync(name + '.started', process.pid + '\n');
        const timer = setInterval(() => {
            if (fs.existsSync(name + '.release')) {
                clearInterval(timer);
                console.log('local diagnostic ' + name);
            }
        }, 20);
    "#;
    [
        ModelStep::Tool {
            tool: "exec",
            args: CommandArguments {
                program: "node",
                args: vec!["-e".into(), hold.into(), job.into()],
                cwd: root.to_string_lossy().into_owned(),
                timeout_seconds: 40,
            },
        },
        ModelStep::Text {
            text: format!("Completed {job} fixture."),
        },
    ]
}

async fn started(root: &Path, job: &str) -> i32 {
    timeout(Duration::from_secs(12), async {
        loop {
            if let Ok(record) = fs::read_to_string(root.join(format!("{job}.started")))
                && record.ends_with('\n')
            {
                return record
                    .trim()
                    .parse()
                    .expect("exactly one real tool invocation");
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a scheduled Pi tool did not start")
}

#[tokio::test]
async fn scheduled_pi_jobs_keep_local_logs_and_stop_independently() {
    let Ok(fixture) = std::env::var("BEEP_BOOP_SCHEDULED_TEST_ROOT") else {
        let dir = tempfile::tempdir().unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "scheduled_pi_jobs_keep_local_logs_and_stop_independently",
                "--nocapture",
            ])
            .env("BEEP_BOOP_SCHEDULED_TEST_ROOT", dir.path())
            .env("HOME", dir.path())
            .env("CODEX_HOME", dir.path().join("codex"))
            .env_remove("OPENAI_API_KEY")
            .env_remove("AGENT_COORDINATOR")
            .status()
            .unwrap();
        assert!(result.success(), "isolated scheduled-job test failed");
        return;
    };
    timeout(Duration::from_secs(65), exercise(Path::new(&fixture)))
        .await
        .expect("background Pi jobs did not settle");
}

async fn exercise(root: &Path) {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
    let fixture = repo.join("runtime/dist/test/fixtures/coordinator-runtime.js");
    assert!(fixture.is_file(), "build the runtime tests first");
    let queue = std::collections::BTreeMap::from([
        ("scheduled-alpha-fixture", steps(root, "alpha")),
        ("scheduled-beta-fixture", steps(root, "beta")),
    ]);
    let queue_path = root.join("model-steps.json");
    fs::write(&queue_path, serde_json::to_vec(&queue).unwrap()).unwrap();
    let script = root.join("fixture.mjs");
    fs::write(&script, format!(
        "process.env.OPENAI_API_KEY='synthetic-fixture';\nprocess.env.AGENT_TEST_MODEL_QUEUE={};\nawait import({});\n",
        serde_json::to_string(&queue_path).unwrap(), serde_json::to_string(&fixture).unwrap()
    )).unwrap();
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
                        notify: None,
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

    let alpha = started(root, "alpha").await;
    let beta = started(root, "beta").await;
    assert_ne!(alpha, beta);
    // The stop must return after the running tool has been interrupted.
    collect(
        runtime
            .request(RuntimeCommand::StopTask {
                task_id: ids[0].clone(),
            })
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(unsafe { libc::kill(alpha, 0) }, -1);
    assert_eq!(unsafe { libc::kill(beta, 0) }, 0);
    fs::write(root.join("beta.release"), "").unwrap();
    loop {
        let (alpha, _) = task(&runtime, &ids[0]).await;
        let (beta, _) = task(&runtime, &ids[1]).await;
        if alpha.pending.is_empty()
            && beta.pending.is_empty()
            && beta.summary.contains("Completed beta fixture.")
        {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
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

    let restarted = Runtime::start(&script, root).unwrap();
    let (alpha, _) = task(&restarted, &ids[0]).await;
    let (beta, log) = task(&restarted, &ids[1]).await;
    assert_ne!(alpha.conversation_id, beta.conversation_id);
    assert!(
        beta.summary.contains("Completed beta fixture."),
        "{}",
        beta.summary
    );
    assert!(
        log.contains("local diagnostic beta") && log.contains("Completed beta fixture."),
        "the local log must include the tool output and the final answer after restart"
    );
    assert!(
        !root.join("codex/sessions").exists(),
        "scheduled work created a native Codex transcript"
    );
    restarted.close().await.unwrap();
}
