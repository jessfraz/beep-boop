use std::{
    fs,
    future::{Future, pending},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    broker::Broker,
    host::effects::{Admission, Capacity, HostEffects},
    protocol::{CoordinatorBootstrap, RuntimeCommand, RuntimeEventKind},
};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    task::JoinSet,
};

use crate::runtime::{FrameReader, Runtime, ShutdownSignal};

const SOCKET_NAME: &str = "agent.sock";

pub async fn connect(state: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(state.join(SOCKET_NAME)).await
}

/// SSH carries this same local protocol without another database or listener.
pub async fn relay(stream: UnixStream) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();
    let mut input = tokio::io::stdin();
    let mut output = tokio::io::stdout();
    let incoming = async {
        tokio::io::copy(&mut input, &mut writer).await?;
        writer.shutdown().await?;
        Ok::<(), io::Error>(())
    };
    let outgoing = async {
        tokio::io::copy(&mut reader, &mut output).await?;
        output.flush().await?;
        Ok::<(), io::Error>(())
    };
    tokio::pin!(incoming, outgoing);
    tokio::select! {
        result = &mut incoming => { result?; outgoing.await?; }
        result = &mut outgoing => { result?; }
    }
    Ok(())
}

pub async fn serve(script: &Path, state: &Path) -> Result<()> {
    serve_until(script, state, shutdown_signal()).await
}

pub async fn serve_tailnet(
    script: &Path,
    state: &Path,
    port: u16,
    policy: crate::tailnet::PeerPolicy,
    daemon: crate::tailnet::Daemon,
) -> Result<()> {
    serve_with_transport(
        script,
        state,
        Some(port),
        policy,
        daemon,
        None,
        shutdown_signal(),
    )
    .await
}

pub async fn serve_configured(
    script: &Path,
    state: &Path,
    port: Option<u16>,
    policy: crate::tailnet::PeerPolicy,
    daemon: crate::tailnet::Daemon,
    bootstrap: CoordinatorBootstrap,
) -> Result<()> {
    serve_with_transport(
        script,
        state,
        port,
        policy,
        daemon,
        Some(bootstrap),
        shutdown_signal(),
    )
    .await
}

#[derive(Clone, Copy)]
enum ShutdownReason {
    Signal(ShutdownSignal),
    #[cfg(test)]
    Requested,
}

async fn shutdown_signal() -> Result<ShutdownReason> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal = tokio::select! {
        result = tokio::signal::ctrl_c() => { result?; ShutdownSignal::Sigint }
        _ = terminate.recv() => ShutdownSignal::Sigterm,
    };
    Ok(ShutdownReason::Signal(signal))
}

async fn serve_until(
    script: &Path,
    state: &Path,
    shutdown: impl Future<Output = Result<ShutdownReason>>,
) -> Result<()> {
    serve_with_transport(
        script,
        state,
        None,
        crate::tailnet::PeerPolicy::new(&[], &[])?,
        crate::tailnet::Daemon::default(),
        None,
        shutdown,
    )
    .await
}

async fn serve_with_transport(
    script: &Path,
    state: &Path,
    port: Option<u16>,
    policy: crate::tailnet::PeerPolicy,
    daemon: crate::tailnet::Daemon,
    bootstrap: Option<CoordinatorBootstrap>,
    shutdown: impl Future<Output = Result<ShutdownReason>>,
) -> Result<()> {
    tokio::pin!(shutdown);
    // Claim the writer before deciding an old socket is stale.
    let background = bootstrap
        .as_ref()
        .and_then(|value| value.background.clone());
    let owner = Runtime::start(script, state)?;
    let broker = match Broker::with_tailscale(bootstrap.as_ref(), state, daemon.clone()) {
        Ok(broker) => Arc::new(broker),
        Err(error) => {
            owner.close().await?;
            return Err(error);
        }
    };
    if let Some(bootstrap) = bootstrap {
        let initialized = tokio::select! {
            biased;
            result = &mut shutdown => {
                if let Ok(ShutdownReason::Signal(signal)) = &result {
                    owner.record_shutdown(*signal);
                }
                owner.close().await?;
                return result.map(|_| ());
            }
            result = crate::broker::initialize(&owner, bootstrap) => result,
        };
        if let Err(error) = initialized {
            owner.close().await?;
            return Err(error);
        }
    }
    let (listener, socket) = match SocketOwner::bind(state.join(SOCKET_NAME)) {
        Ok(bound) => bound,
        Err(error) => {
            owner.close().await?;
            return Err(error);
        }
    };
    let owner = Arc::new(owner);
    let tailnet = match port {
        Some(port) => match crate::tailnet::listen(port, &daemon).await {
            Ok(listener) => Some(listener),
            Err(error) => {
                drop(listener);
                drop(socket);
                Arc::try_unwrap(owner)
                    .map_err(|_| anyhow::anyhow!("Coordinator ownership leaked"))?
                    .close()
                    .await?;
                return Err(error);
            }
        },
        None => None,
    };
    let mut clients = JoinSet::new();
    let mut background = background.map(|settings| {
        let runtime = owner.clone();
        let broker = broker.clone();
        tokio::spawn(async move { crate::background::run(runtime, broker, settings).await })
    });
    let result = loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let runtime = owner.clone();
                    let broker = broker.clone();
                    clients.spawn(async move { handle(stream, runtime, broker).await });
                }
                Err(error) => break Err(error.into()),
            },
            accepted = async {
                match &tailnet {
                    Some(listener) => listener.accept().await,
                    None => pending().await,
                }
            } => match accepted {
                Ok((stream, peer)) => {
                    let local = match stream.local_addr() {
                        Ok(local) => local,
                        Err(error) => break Err(error.into()),
                    };
                    let runtime = owner.clone();
                    let policy = policy.clone();
                    let daemon = daemon.clone();
                    let broker = broker.clone();
                    clients.spawn(async move {
                        authenticated(stream, runtime, broker, peer, crate::tailnet::validate_connection(local, peer, &policy, &daemon)).await
                    });
                }
                Err(error) => break Err(error.into()),
            },
            _ = owner.stopped() => {
                break Err(anyhow::anyhow!("The Pi runtime stopped; saved work is retained"));
            }
            result = async {
                match &mut background {
                    Some(task) => task.await,
                    None => pending().await,
                }
            } => {
                background = None;
                break Err(anyhow::anyhow!("The background transport stopped; saved work is retained: {result:?}"));
            },
            result = &mut shutdown => {
                if let Ok(ShutdownReason::Signal(signal)) = &result {
                    owner.record_shutdown(*signal);
                }
                break result.map(|_| ());
            },
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    };
    drop(listener);
    drop(tailnet);
    // Stop admission while Pi remains alive to persist real effect receipts.
    owner.stop_requests();
    while clients.join_next().await.is_some() {}
    if let Some(task) = background {
        let _ = task.await;
    }
    let runtime = Arc::try_unwrap(owner)
        .map_err(|_| anyhow::anyhow!("A client retained coordinator ownership"))?;
    let closed = runtime.close().await;
    drop(socket);
    closed?;
    result
}

pub(crate) async fn write_frame<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

async fn write_client_frame<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
    runtime: &Runtime,
) -> Result<()> {
    tokio::select! {
        result = write_frame(writer, value) => result,
        _ = runtime.stopping() => anyhow::bail!("The coordinator is shutting down"),
    }
}

async fn authenticated(
    stream: tokio::net::TcpStream,
    runtime: Arc<Runtime>,
    broker: Arc<Broker>,
    peer: std::net::SocketAddr,
    authorization: impl Future<Output = Result<()>>,
) -> Result<()> {
    let authorization = tokio::select! {
        result = authorization => result,
        _ = runtime.stopping() => return Ok(()),
    };
    if let Err(error) = authorization {
        runtime.record_peer_rejected(peer, &error.to_string());
        return Err(error);
    }
    crate::tailnet::keepalive(&stream)?;
    handle(stream, runtime, broker).await
}

async fn handle<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    runtime: Arc<Runtime>,
    broker: Arc<Broker>,
) -> Result<()> {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = FrameReader::new(BufReader::new(reader));
    let initial = tokio::select! {
        frame = reader.next_frame() => frame?.context("Client sent no command")?,
        _ = runtime.stopping() => return Ok(()),
    };
    let command: RuntimeCommand =
        serde_json::from_slice(&initial).context("Client sent an invalid command")?;
    if let RuntimeCommand::ConnectWorker { node } = command {
        return broker.worker(reader, writer, &runtime, node).await;
    }
    let login = matches!(command, RuntimeCommand::Login);
    // The internal runtime protocol also carries service controls and retained
    // ledger operations. Only source, job, and administration requests enter
    // from Unix, SSH, or authenticated tailnet clients.
    ensure!(
        matches!(
            command,
            RuntimeCommand::Login
                | RuntimeCommand::Status
                | RuntimeCommand::Logout
                | RuntimeCommand::Usage { .. }
                | RuntimeCommand::SourceStates
                | RuntimeCommand::SourceDiagnostics
                | RuntimeCommand::IngestSource { .. }
                | RuntimeCommand::TriageSources { .. }
                | RuntimeCommand::ListNotices { .. }
                | RuntimeCommand::CodexThreads { .. }
                | RuntimeCommand::BindCodexThread { .. }
                | RuntimeCommand::Environment { .. }
                | RuntimeCommand::SyncJobs { .. }
                | RuntimeCommand::JobStatus
                | RuntimeCommand::ListJobs
                | RuntimeCommand::ReadJob { .. }
                | RuntimeCommand::RetryJob { .. }
                | RuntimeCommand::RunJob { .. }
                | RuntimeCommand::ListResources
                | RuntimeCommand::CollectResources { .. }
                | RuntimeCommand::ListTasks
                | RuntimeCommand::SearchTasks { .. }
                | RuntimeCommand::ReadTask { .. }
                | RuntimeCommand::RevokeAllocation { .. }
                | RuntimeCommand::ImportCodex { .. }
                | RuntimeCommand::ImportStatus
                | RuntimeCommand::RetryHistoryIndex
                | RuntimeCommand::SearchHistory { .. }
        ),
        "Unsupported coordinator client command"
    );
    let mut call = runtime.request(command).await?;
    let mut input_closed = false;
    let mut output_closed = false;
    let mut effects = HostEffects::new(Capacity::Unbounded);
    let result: Result<()> = async {
        loop {
            tokio::select! {
                completed = effects.next(), if !effects.is_empty() => {
                    let reply = completed?.context("Owned effect queue closed")?;
                    runtime.reply(call.request_id, reply.call_id, reply.result).await?;
                }
                _ = runtime.stopping() => return Ok(()),
                event = call.events.recv() => {
                    let event = event.context("Coordinator closed before completing the request")?;
                    if let RuntimeEventKind::HostCall { call_id, command } = &event {
                        let broker = broker.clone();
                        let command = (**command).clone();
                        let call_id = call_id.clone();
                        if let Admission::Rejected(reply) = effects.spawn(call_id, |cancelled| async move {
                            broker.execute_cancelled(command, cancelled).await
                        })? {
                            runtime.reply(call.request_id, reply.call_id, reply.result).await?;
                        }
                        continue;
                    }
                    if let RuntimeEventKind::HostCancel { call_id } = &event {
                        effects.cancel(call_id);
                        continue;
                    }
                    let done = matches!(event, RuntimeEventKind::Done);
                    if !output_closed && write_client_frame(&mut writer, &event, &runtime).await.is_err() {
                        input_closed = true;
                        output_closed = true;
                    }
                    if done { return Ok(()); }
                }
                frame = reader.next_frame(), if !input_closed => {
                    let bytes = match frame {
                        Ok(Some(bytes)) => bytes,
                        Ok(None) => { input_closed = true; continue; }
                        Err(_) => {
                            // The coordinator owns admitted effects across client disconnects.
                            input_closed = true;
                            output_closed = true;
                            continue;
                        }
                    };
                    let control: RuntimeCommand = serde_json::from_slice(&bytes)
                        .context("Invalid coordinator control")?;
                    match control {
                        RuntimeCommand::OAuthCallback { target } if login => {
                            runtime.callback(call.request_id, target).await?;
                        }
                        _ => anyhow::bail!("Unexpected control on a coordinator client connection"),
                    }
                }
            }
        }
    }.await;
    let mut draining = effects.shutdown();
    let mut drained = Ok(());
    while let Some(reply) = draining.next().await {
        let delivery = match reply {
            Ok(reply) => {
                runtime
                    .reply(call.request_id, reply.call_id, reply.result)
                    .await
            }
            Err(error) => Err(error),
        };
        drained = drained.and(delivery);
    }
    runtime.detach(call.request_id).await;
    result.and(drained)
}

struct SocketOwner {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketOwner {
    fn bind(path: PathBuf) -> Result<(UnixListener, Self)> {
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                ensure!(
                    metadata.file_type().is_socket(),
                    "Coordinator socket path contains a foreign non-socket; preserving it"
                );
                fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let metadata = fs::symlink_metadata(&path)?;
        Ok((
            listener,
            Self {
                path,
                device: metadata.dev(),
                inode: metadata.ino(),
            },
        ))
    }
}

impl Drop for SocketOwner {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
#[path = "service/reset_tests.rs"]
mod reset_tests;

#[cfg(test)]
mod tests {
    mod ownership;
    mod startup;
    use crate::protocol::{AuthStatus, HostResult, RuntimeCommand, RuntimeEventKind};
    use crate::runtime::{FrameReader, Runtime, ShutdownSignal};
    use crate::service::{
        SOCKET_NAME, ShutdownReason, SocketOwner, authenticated, connect, serve_until, write_frame,
    };
    use anyhow::Result;
    use std::{fs, path::PathBuf, sync::Arc, time::Duration};
    use tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream, UnixStream},
        sync::oneshot,
        task::JoinHandle,
        time::{Instant, sleep, timeout},
    };

    const FIXTURE: &str = r#"
      import { createInterface } from 'node:readline';
      import { existsSync, renameSync, writeFileSync } from 'node:fs';
      import { join } from 'node:path';
      const emit = (id,event) => process.stdout.write(JSON.stringify({version:1,id,event})+'\n');
      const finish = id => { emit(id,{type:'auth_status',status:{state:'signed_out'}}); emit(id,{type:'done'}); };
      const publish = (name, value) => {
        const path = join(process.argv[2],name), temporary = path+'.'+process.pid+'.tmp';
        writeFileSync(temporary,value); renameSync(temporary,path);
      };
      createInterface({input:process.stdin}).on('line', line => {
        const {id,command}=JSON.parse(line);
        publish('admitted','yes');
        if(command.type==='login') {
          publish('login-id',String(id));
          const complete = () => {
            emit(id,{type:'notice',task_id:'22222222-2222-4222-8222-222222222222',text:'Synthetic task completed.'});
            publish('completed','yes'); finish(id);
          };
          const held = join(process.argv[2],'hold-login');
          if(existsSync(held)) {
            const gate = setInterval(() => { if(!existsSync(held)) { clearInterval(gate); complete(); } },5);
          } else setTimeout(complete,60);
        } else if(typeof command.target==='string') {
          publish('callback.json',JSON.stringify({id,target:command.target}));
        } else if(command.type==='list_resources') {
          emit(id,{type:'notice',task_id:null,text:'Resource lookup started'});
        } else if(command.type==='logout') {
          emit(id,{type:'host_call',call_id:'11111111-1111-4111-8111-111111111111',command:{
            type:'exec',program:'node',args:['--eval','process.stdout.write("synthetic\\n")'],cwd:'/',timeout_seconds:60}});
        } else if(command.type==='host_reply') {
          publish('reply.json',JSON.stringify(command.result)); finish(id);
        } else if(command.type==='list_tasks') { process.exit(0); }
        else { finish(id); }
      });
    "#;

    fn attached_command() -> RuntimeCommand {
        RuntimeCommand::RunTask {
            task_id: crate::protocol::TaskId::new(),
            agent_id: None,
            allocation_id: "fixture".into(),
            binding: crate::protocol::WorkerRef {
                host_id: "11111111-1111-4111-8111-111111111111".into(),
                session_id: "fixture".into(),
                window_id: "fixture".into(),
                block_id: "fixture".into(),
            },
            instructions: String::new(),
            model: crate::models::ModelSelection::default(),
            cwd: "/".into(),
            interactive: None,
        }
    }

    struct Running {
        directory: tempfile::TempDir,
        stop: oneshot::Sender<()>,
        task: JoinHandle<Result<()>>,
    }

    impl Running {
        async fn start() -> Self {
            Self::start_with_shutdown(ShutdownReason::Requested).await
        }

        async fn start_with_shutdown(reason: ShutdownReason) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let script = directory.path().join("fixture.mjs");
            fs::write(&script, FIXTURE).unwrap();
            Self::start_script(directory, script, reason).await
        }

        async fn start_script(
            directory: tempfile::TempDir,
            script: PathBuf,
            reason: ShutdownReason,
        ) -> Self {
            let state = directory.path().to_path_buf();
            let (stop, stopped) = oneshot::channel();
            let task = tokio::spawn(async move {
                serve_until(&script, &state, async {
                    let _ = stopped.await;
                    Ok(reason)
                })
                .await
            });
            let result = Self {
                directory,
                stop,
                task,
            };
            drop(result.client().await);
            result
        }

        async fn client(&self) -> UnixStream {
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                match connect(self.directory.path()).await {
                    Ok(stream) => return stream,
                    Err(_) => {
                        assert!(Instant::now() < deadline, "Coordinator did not bind");
                        sleep(Duration::from_millis(5)).await;
                    }
                }
            }
        }

        async fn stop(self) {
            self.stop.send(()).unwrap();
            timeout(Duration::from_secs(5), self.task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(!self.directory.path().join(SOCKET_NAME).exists());
        }

        async fn wait_for(&self, filename: &str) -> PathBuf {
            let path = self.directory.path().join(filename);
            let deadline = Instant::now() + Duration::from_secs(3);
            while !path.exists() {
                assert!(
                    Instant::now() < deadline,
                    "Expected fixture result {filename}"
                );
                sleep(Duration::from_millis(5)).await;
            }
            path
        }
    }

    #[tokio::test]
    async fn signal_shutdown_records_exact_intent_before_stopping_active_requests() {
        #[derive(serde::Deserialize)]
        #[serde(tag = "event", rename_all = "snake_case")]
        enum StopEvent {
            ServiceShutdown {
                signal: ShutdownSignal,
            },
            RuntimeStopped {
                code: crate::protocol::ErrorCode,
            },
            #[serde(other)]
            Other,
        }
        #[derive(serde::Deserialize)]
        struct StopRecord {
            timestamp_ms: u64,
            request_id: u32,
            elapsed_ms: Option<u64>,
            conversation_id: Option<String>,
            task_id: Option<String>,
            agent_id: Option<String>,
            #[serde(flatten)]
            event: StopEvent,
        }
        let now = || {
            u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap()
        };
        for signal in [ShutdownSignal::Sigint, ShutdownSignal::Sigterm] {
            let service = Running::start_with_shutdown(ShutdownReason::Signal(signal)).await;
            let mut client = service.client().await;
            write_frame(&mut client, &RuntimeCommand::ListResources)
                .await
                .unwrap();
            let mut client = FrameReader::new(BufReader::new(client));
            let event: RuntimeEventKind =
                serde_json::from_slice(&client.next_frame().await.unwrap().unwrap()).unwrap();
            assert!(matches!(event, RuntimeEventKind::Notice { .. }));
            let before = now();
            let Running {
                directory,
                stop,
                task,
            } = service;
            stop.send(()).unwrap();
            timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let after = now();
            let records = timeout(Duration::from_secs(3), async {
                loop {
                    let text =
                        fs::read_to_string(directory.path().join("diagnostics/runtime.jsonl"))
                            .unwrap_or_default();
                    let complete = text.rsplit_once('\n').map_or("", |(complete, _)| complete);
                    let records = complete
                        .lines()
                        .map(serde_json::from_str::<StopRecord>)
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    if records
                        .iter()
                        .any(|record| matches!(record.event, StopEvent::RuntimeStopped { .. }))
                    {
                        break records;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let shutdowns = records
                .iter()
                .enumerate()
                .filter(|(_, record)| matches!(record.event, StopEvent::ServiceShutdown { .. }))
                .collect::<Vec<_>>();
            assert_eq!(shutdowns.len(), 1);
            let (intent_index, intent) = shutdowns[0];
            assert!(
                matches!(intent.event, StopEvent::ServiceShutdown { signal: actual } if actual == signal)
            );
            assert!((before..=after).contains(&intent.timestamp_ms));
            assert_eq!(intent.request_id, 0);
            assert!(
                intent.elapsed_ms.is_none()
                    && intent.conversation_id.is_none()
                    && intent.task_id.is_none()
                    && intent.agent_id.is_none()
            );
            assert!(
                records
                    .iter()
                    .enumerate()
                    .any(|(index, record)| index > intent_index
                        && record.request_id == 1
                        && matches!(
                            record.event,
                            StopEvent::RuntimeStopped {
                                code: crate::protocol::ErrorCode::Internal
                            }
                        ))
            );
            drop(client);
        }
    }

    async fn status<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S) {
        write_frame(&mut stream, &RuntimeCommand::Status)
            .await
            .unwrap();
        let mut reader = FrameReader::new(BufReader::new(stream));
        let event: RuntimeEventKind =
            serde_json::from_slice(&reader.next_frame().await.unwrap().unwrap()).unwrap();
        assert!(matches!(
            event,
            RuntimeEventKind::AuthStatus {
                status: AuthStatus::SignedOut
            }
        ));
        let event: RuntimeEventKind =
            serde_json::from_slice(&reader.next_frame().await.unwrap().unwrap()).unwrap();
        assert!(matches!(event, RuntimeEventKind::Done));
    }

    #[tokio::test]
    async fn independent_clients_share_one_writer_and_do_not_block_each_other() {
        let service = Running::start().await;
        let held = service.directory.path().join("hold-login");
        fs::write(
            &held,
            "Keep Login open until both independent clients finish.",
        )
        .unwrap();
        let mut slow = service.client().await;
        write_frame(&mut slow, &RuntimeCommand::Login)
            .await
            .unwrap();
        let completed = timeout(Duration::from_secs(10), async {
            service.wait_for("login-id").await;
            let first = service.client().await;
            let second = service.client().await;
            tokio::join!(status(first), status(second));
            assert!(
                !service.directory.path().join("completed").exists(),
                "Both status requests must finish while Login is still held"
            );
            fs::remove_file(&held).unwrap();
            service.wait_for("completed").await;
        })
        .await;
        if held.exists() {
            fs::remove_file(held).unwrap();
        }
        drop(slow);
        service.stop().await;
        completed.unwrap();
    }

    #[tokio::test]
    async fn disconnected_client_keeps_admitted_work_running() {
        let service = Running::start().await;
        let mut client = service.client().await;
        write_frame(&mut client, &RuntimeCommand::Login)
            .await
            .unwrap();
        drop(client);
        service.wait_for("completed").await;
        status(service.client().await).await;
        service.stop().await;
    }

    #[tokio::test]
    async fn half_closed_input_still_receives_the_requested_result() {
        let service = Running::start().await;
        let mut client = service.client().await;
        write_frame(&mut client, &RuntimeCommand::Status)
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        let mut reader = FrameReader::new(BufReader::new(client));
        let frame = reader.next_frame().await.unwrap().unwrap();
        let event: RuntimeEventKind = serde_json::from_slice(&frame).unwrap();
        assert!(matches!(event, RuntimeEventKind::AuthStatus { .. }));
        let frame = reader.next_frame().await.unwrap().unwrap();
        let event: RuntimeEventKind = serde_json::from_slice(&frame).unwrap();
        assert!(matches!(event, RuntimeEventKind::Done));
        service.stop().await;
    }

    #[tokio::test]
    async fn ordinary_requests_execute_owned_effects_without_delegating_to_the_sending_cli() {
        let service = Running::start().await;
        let mut client = service.client().await;
        write_frame(&mut client, &RuntimeCommand::Logout)
            .await
            .unwrap();
        let mut reader = FrameReader::new(BufReader::new(client));
        let event: RuntimeEventKind =
            serde_json::from_slice(&reader.next_frame().await.unwrap().unwrap()).unwrap();
        assert!(matches!(event, RuntimeEventKind::AuthStatus { .. }));
        let event: RuntimeEventKind =
            serde_json::from_slice(&reader.next_frame().await.unwrap().unwrap()).unwrap();
        assert!(matches!(event, RuntimeEventKind::Done));
        let result: HostResult =
            serde_json::from_slice(&fs::read(service.wait_for("reply.json").await).unwrap())
                .unwrap();
        assert!(
            matches!(&result,HostResult::Process{exit_code:0,stdout,..} if stdout=="synthetic\n"),
            "{result:?}"
        );
        drop(reader);
        service.stop().await;
    }

    #[tokio::test]
    async fn legacy_chat_and_service_controls_never_reach_the_runtime() {
        let service = Running::start().await;
        for command in [
            RuntimeCommand::SetConnectedNodes {
                host_ids: vec!["forged".into()],
            },
            RuntimeCommand::AttachMain,
            RuntimeCommand::MainInterrupt,
            RuntimeCommand::Watch,
            RuntimeCommand::ReadFeedback { id: None },
            RuntimeCommand::ReadConversation {
                conversation_id: "1".into(),
                cursor: None,
            },
            attached_command(),
            RuntimeCommand::Chat {
                origin: None,
                attachments: None,
                input: "ignored".into(),
                input_id: None,
                instructions: String::new(),
                model: None,
                origin_host_id: None,
                cwd: "/".into(),
                hosts: vec![],
            },
        ] {
            let mut client = service.client().await;
            write_frame(&mut client, &command).await.unwrap();
            let mut reader = FrameReader::new(BufReader::new(client));
            assert!(reader.next_frame().await.unwrap().is_none());
        }
        assert!(!service.directory.path().join("admitted").exists());
        status(service.client().await).await;
        service.stop().await;
    }

    #[tokio::test]
    async fn child_exit_closes_the_listener_and_preserves_saved_state() {
        let service = Running::start().await;
        let mut client = service.client().await;
        write_frame(&mut client, &RuntimeCommand::ListTasks)
            .await
            .unwrap();
        let mut reader = FrameReader::new(BufReader::new(client));
        let frame = reader.next_frame().await.unwrap().unwrap();
        let event: RuntimeEventKind = serde_json::from_slice(&frame).unwrap();
        assert!(matches!(event, RuntimeEventKind::Failure { .. }));
        drop(reader);
        let Running {
            directory,
            stop,
            task,
        } = service;
        drop(stop);
        assert!(
            timeout(Duration::from_secs(3), task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(!directory.path().join(SOCKET_NAME).exists());
        assert!(directory.path().join("writer.lock").is_file());
    }

    #[tokio::test]
    async fn network_authorization_finishes_before_protocol_admission() {
        let directory = tempfile::tempdir().unwrap();
        let script = directory.path().join("fixture.mjs");
        fs::write(&script, FIXTURE).unwrap();
        let runtime = Arc::new(Runtime::start(&script, directory.path()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut denied_client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let denied_peer = peer;
        let rejected_runtime = runtime.clone();
        let rejected = tokio::spawn(async move {
            authenticated(
                server,
                rejected_runtime,
                Arc::new(crate::broker::Broker::new(None, std::path::Path::new("/tmp")).unwrap()),
                peer,
                async {
                    anyhow::bail!("Rejected synthetic peer");
                },
            )
            .await
        });
        let _ = write_frame(&mut denied_client, &RuntimeCommand::Status).await;
        assert!(rejected.await.unwrap().is_err());
        let mut bytes = Vec::new();
        let _ = denied_client.read_to_end(&mut bytes).await;
        assert!(bytes.is_empty());
        assert!(!directory.path().join("admitted").exists());

        let allowed_client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let options = socket2::SockRef::from(&server).try_clone().unwrap();
        let allowed_runtime = runtime.clone();
        let allowed = tokio::spawn(async move {
            authenticated(
                server,
                allowed_runtime,
                Arc::new(crate::broker::Broker::new(None, std::path::Path::new("/tmp")).unwrap()),
                peer,
                async { Ok(()) },
            )
            .await
        });
        status(allowed_client).await;
        allowed.await.unwrap().unwrap();
        assert!(options.keepalive().unwrap());
        assert_eq!(
            options.tcp_keepalive_time().unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            options.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(10)
        );
        assert_eq!(options.tcp_keepalive_retries().unwrap(), 3);
        drop(options);
        assert!(directory.path().join("admitted").exists());
        Arc::try_unwrap(runtime)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        #[derive(serde::Deserialize)]
        #[serde(tag = "event", rename_all = "snake_case")]
        enum Receipt {
            PeerRejected {
                peer: std::net::SocketAddr,
                reason: String,
            },
            #[serde(other)]
            Other,
        }
        timeout(Duration::from_secs(2), async {
            loop {
                let saved = fs::read_to_string(directory.path().join("diagnostics/runtime.jsonl")).unwrap_or_default();
                if saved.lines().any(|line| matches!(serde_json::from_str::<Receipt>(line).unwrap(), Receipt::PeerRejected { peer, reason } if peer == denied_peer && reason == "Rejected synthetic peer")) { break; }
                sleep(Duration::from_millis(5)).await;
            }
        }).await.unwrap();
    }

    #[tokio::test]
    async fn oauth_callbacks_keep_the_active_login_id_and_are_rejected_on_other_calls() {
        #[derive(serde::Deserialize)]
        struct Callback {
            id: u32,
            target: String,
        }
        let service = Running::start().await;
        let mut login = service.client().await;
        write_frame(&mut login, &RuntimeCommand::Login)
            .await
            .unwrap();
        let target = "http://127.0.0.1:1455/auth/callback?code=synthetic&state=expected";
        write_frame(
            &mut login,
            &RuntimeCommand::OAuthCallback {
                target: target.into(),
            },
        )
        .await
        .unwrap();
        let callback = service.wait_for("callback.json").await;
        let value: Callback = serde_json::from_slice(&fs::read(&callback).unwrap()).unwrap();
        assert_eq!(value.target, target);
        assert_eq!(
            value.id,
            fs::read_to_string(service.wait_for("login-id").await)
                .unwrap()
                .parse::<u32>()
                .unwrap()
        );
        let mut login = FrameReader::new(BufReader::new(login));
        let mut results = 0;
        loop {
            let frame = login.next_frame().await.unwrap().unwrap();
            match serde_json::from_slice::<RuntimeEventKind>(&frame).unwrap() {
                RuntimeEventKind::AuthStatus { .. } => results += 1,
                RuntimeEventKind::Done => break,
                _ => {}
            }
        }
        assert_eq!(results, 1);
        fs::remove_file(callback).unwrap();
        let mut other = service.client().await;
        write_frame(&mut other, &RuntimeCommand::ListResources)
            .await
            .unwrap();
        let (other_read, mut other_write) = other.into_split();
        let mut other = FrameReader::new(BufReader::new(other_read));
        other.next_frame().await.unwrap().unwrap();
        // A separate socket cannot smuggle a callback through a non-login call.
        write_frame(
            &mut other_write,
            &RuntimeCommand::OAuthCallback {
                target: target.into(),
            },
        )
        .await
        .unwrap();
        assert!(other.next_frame().await.unwrap().is_none());
        assert!(!service.directory.path().join("callback.json").exists());
        drop((login, other, other_write));
        service.stop().await;
    }

    #[tokio::test]
    async fn socket_cleanup_preserves_foreign_replacements() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(SOCKET_NAME);
        fs::write(&path, "foreign file").unwrap();
        assert!(SocketOwner::bind(path.clone()).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "foreign file");
        fs::remove_file(&path).unwrap();
        let (listener, owner) = SocketOwner::bind(path.clone()).unwrap();
        fs::remove_file(&path).unwrap();
        fs::write(&path, "replacement").unwrap();
        drop(owner);
        drop(listener);
        assert_eq!(fs::read_to_string(path).unwrap(), "replacement");
    }
}
