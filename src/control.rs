use std::{
    fs, io,
    num::NonZeroU32,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tempfile::TempDir;
use tokio::{
    net::{UnixListener, UnixStream},
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time,
};
use tokio_util::{
    codec::{Framed, LinesCodec},
    sync::CancellationToken,
};

use crate::{
    experiment::{EndReason, Experiments, validate_latency},
    limits::{MAX_DELAY, MAX_EXPERIMENT_DURATION, MAX_IN_FLIGHT_REQUESTS, UPSTREAM_TIMEOUT},
};

type Connection = Framed<UnixStream, LinesCodec>;

pub struct ControlSocket {
    listener: UnixListener,
    path: PathBuf,
    target: String,
    _temporary_directory: Option<TempDir>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum Command {
    Start(LatencyRequest),
    Preview(LatencyRequest),
    Cancel { id: u64 },
}

#[derive(Deserialize, Serialize)]
struct LatencyRequest {
    delay_ms: NonZeroU32,
    duration_ms: NonZeroU32,
}

impl LatencyRequest {
    fn durations(&self) -> (Duration, Duration) {
        let delay = Duration::from_millis(u64::from(self.delay_ms.get()));
        let duration = Duration::from_millis(u64::from(self.duration_ms.get()));
        (delay, duration)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Status {
    Started { id: u64 },
    Finished { reason: EndReason },
    Preview(LatencyPreview),
    Rejected { message: String },
}

#[derive(Deserialize, Serialize)]
pub struct LatencyPreview {
    pub target: String,
    pub delay_ms: NonZeroU32,
    pub duration_ms: NonZeroU32,
    pub max_delay_seconds: u64,
    pub max_duration_seconds: u64,
    pub max_in_flight_requests: usize,
    pub upstream_timeout_seconds: u64,
}

impl ControlSocket {
    pub fn bind(path: Option<PathBuf>, target: String) -> io::Result<Self> {
        let (path, temporary_directory) = match path {
            Some(path) => (path, None),
            None => {
                let directory = tempfile::Builder::new()
                    .prefix("goblin-mode-")
                    .permissions(fs::Permissions::from_mode(0o700))
                    .tempdir()?;
                (directory.path().join("control.sock"), Some(directory))
            }
        };

        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let metadata = fs::metadata(parent)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "control socket directory must be private (mode 0700)",
            ));
        }

        let listener = UnixListener::bind(&path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not bind control socket {}: {error}", path.display()),
            )
        })?;
        let socket = Self {
            listener,
            path,
            target,
            _temporary_directory: temporary_directory,
        };
        fs::set_permissions(&socket.path, fs::Permissions::from_mode(0o600))?;
        Ok(socket)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn serve(
        &self,
        experiments: Experiments,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                result = self.listener.accept() => {
                    let (stream, _) = result?;
                    connections.spawn(handle_connection(framed(stream), experiments.clone(), self.target.clone()));
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
        connections.join_all().await;
        Ok(())
    }
}

impl Drop for ControlSocket {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub async fn run_network_latency(
    path: &Path,
    delay_ms: NonZeroU32,
    duration_ms: NonZeroU32,
) -> io::Result<()> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut connection = connect(path).await?;

    send(
        &mut connection,
        &Command::Start(LatencyRequest {
            delay_ms,
            duration_ms,
        }),
    )
    .await?;
    let id = match receive(&mut connection).await? {
        Status::Started { id } => id,
        Status::Rejected { message } => return Err(io::Error::other(message)),
        _ => {
            return Err(io::Error::other("proxy did not acknowledge the experiment"));
        }
    };
    println!("Experiment {id} started: {delay_ms} ms delay for {duration_ms} ms");

    let status = tokio::select! {
        biased;
        result = receive(&mut connection) => result?,
        _ = interrupt.recv() => {
            let cancellation = send(&mut connection, &Command::Cancel { id }).await;
            match receive(&mut connection).await {
                Ok(status) => status,
                Err(error) => {
                    cancellation?;
                    return Err(error);
                }
            }
        }
    };
    match status {
        Status::Finished {
            reason: EndReason::Expired,
        } => println!("Experiment {id} completed"),
        Status::Finished {
            reason: EndReason::Cancelled,
        } => println!("Experiment {id} cancelled"),
        Status::Finished {
            reason: EndReason::Shutdown,
        } => println!("Experiment {id} ended because the proxy shut down"),
        Status::Rejected { message } => return Err(io::Error::other(message)),
        _ => {
            return Err(io::Error::other("unexpected experiment status from proxy"));
        }
    }
    Ok(())
}

pub async fn preview_network_latency(
    path: &Path,
    delay_ms: NonZeroU32,
    duration_ms: NonZeroU32,
) -> io::Result<LatencyPreview> {
    let mut connection = connect(path).await?;
    let request = LatencyRequest {
        delay_ms,
        duration_ms,
    };
    send(&mut connection, &Command::Preview(request)).await?;
    match receive(&mut connection).await? {
        Status::Preview(preview) => Ok(preview),
        Status::Rejected { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other("unexpected preview status from proxy")),
    }
}

async fn handle_connection(
    mut connection: Connection,
    experiments: Experiments,
    target: String,
) -> io::Result<()> {
    let command = time::timeout(Duration::from_secs(5), receive(&mut connection)).await??;
    let request = match command {
        Command::Start(request) => request,
        Command::Preview(request) => {
            return send(&mut connection, &preview_status(target, request)).await;
        }
        Command::Cancel { .. } => {
            return send(
                &mut connection,
                &Status::Rejected {
                    message: "expected an experiment to start".into(),
                },
            )
            .await;
        }
    };

    let (delay, duration) = request.durations();
    let mut experiment = match experiments.start(delay, duration) {
        Ok(experiment) => experiment,
        Err(error) => {
            return send(
                &mut connection,
                &Status::Rejected {
                    message: error.to_string(),
                },
            )
            .await;
        }
    };
    let id = experiment.id;
    send(&mut connection, &Status::Started { id }).await?;

    let reason = tokio::select! {
        reason = experiment.wait() => reason,
        command = receive(&mut connection) => {
            match command? {
                Command::Cancel { id: requested_id } if requested_id == id => experiments.cancel(id),
                _ => return send(&mut connection, &Status::Rejected { message: "expected cancellation for this experiment".into() }).await,
            }
            experiment.wait().await
        }
    };
    send(&mut connection, &Status::Finished { reason }).await
}

fn preview_status(target: String, request: LatencyRequest) -> Status {
    let (delay, duration) = request.durations();
    if let Err(error) = validate_latency(delay, duration) {
        return Status::Rejected {
            message: error.to_string(),
        };
    }
    Status::Preview(LatencyPreview {
        target,
        delay_ms: request.delay_ms,
        duration_ms: request.duration_ms,
        max_delay_seconds: MAX_DELAY.as_secs(),
        max_duration_seconds: MAX_EXPERIMENT_DURATION.as_secs(),
        max_in_flight_requests: MAX_IN_FLIGHT_REQUESTS,
        upstream_timeout_seconds: UPSTREAM_TIMEOUT.as_secs(),
    })
}

async fn connect(path: &Path) -> io::Result<Connection> {
    let stream = UnixStream::connect(path).await.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "could not connect to control socket {}: {error}",
                path.display()
            ),
        )
    })?;
    Ok(framed(stream))
}

fn framed(stream: UnixStream) -> Connection {
    Framed::new(stream, LinesCodec::new_with_max_length(1024))
}

async fn send(connection: &mut Connection, message: &impl Serialize) -> io::Result<()> {
    let line = serde_json::to_string(message)?;
    connection.send(line).await.map_err(io::Error::other)
}

async fn receive<T: DeserializeOwned>(connection: &mut Connection) -> io::Result<T> {
    let line = connection
        .next()
        .await
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "control connection closed"))?
        .map_err(io::Error::other)?;
    serde_json::from_str(&line).map_err(io::Error::from)
}
