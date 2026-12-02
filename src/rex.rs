//! Bounded Rex CLI calls for machine identity, old session ownership and Messages.

pub mod install;
pub mod source;

use std::fmt;
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use uuid::Uuid;

const CALL_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_OUTPUT_BYTES: u64 = 1024 * 1024;
const MAX_ERROR_BYTES: u64 = 16 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum RexError {
    InvalidInput,
    InvalidId,
    Unavailable,
    ReadFailed,
    OutputTooLarge,
    InvalidResponse,
    SessionNotFound,
    BindingMismatch,
}
impl fmt::Display for RexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput => f.write_str("Invalid Rex request"),
            Self::InvalidId => f.write_str("Invalid Rex resource identifier"),
            Self::Unavailable => f.write_str("Rex CLI is unavailable"),
            Self::ReadFailed => f.write_str("Rex read failed or timed out"),
            Self::OutputTooLarge => f.write_str("Rex response exceeds the supported size limit"),
            Self::InvalidResponse => f.write_str("Rex returned an unsupported response"),
            Self::BindingMismatch => f.write_str("Rex does not match the recorded worker binding"),
            Self::SessionNotFound => f.write_str("The Rex session does not exist"),
        }
    }
}
impl std::error::Error for RexError {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(try_from = "Uuid", into = "Uuid")]
pub struct HostId(Uuid);

impl HostId {
    pub fn parse(value: &str) -> Result<Self, RexError> {
        Uuid::parse_str(value)
            .map_err(|_| RexError::InvalidId)?
            .try_into()
    }
}
impl TryFrom<Uuid> for HostId {
    type Error = RexError;

    fn try_from(id: Uuid) -> Result<Self, Self::Error> {
        if id.is_nil() {
            return Err(RexError::InvalidId);
        }
        Ok(Self(id))
    }
}
impl From<HostId> for Uuid {
    fn from(host: HostId) -> Uuid {
        host.0
    }
}
impl fmt::Display for HostId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RexIdentity {
    pub host_id: HostId,
    pub instance_id: Uuid,
    pub rex_version: String,
    pub endpoint: Option<String>,
    pub tailscale: Option<RexTailnet>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RexTailnet {
    pub dns_name: Option<String>,
    pub https: Option<RexHttps>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RexHttps {
    pub state: String,
    pub url: Option<String>,
}
#[derive(Clone, Debug)]
pub struct RexClient {
    server: Option<String>,
}

impl RexClient {
    pub fn new(server: Option<String>) -> Self {
        Self { server }
    }

    pub async fn whoami(&self) -> Result<RexIdentity, RexError> {
        let output = self
            .run(vec!["whoami".to_owned(), "--json".to_owned()])
            .await?;
        serde_json::from_slice(&output).map_err(|_| RexError::InvalidResponse)
    }

    pub(crate) async fn legacy_session_absent(
        &self,
        binding: &crate::protocol::WorkerRef,
    ) -> Result<bool, RexError> {
        fn resource(value: &str, prefix: &str) -> Result<Uuid, RexError> {
            let id = value.strip_prefix(prefix).ok_or(RexError::InvalidId)?;
            Uuid::parse_str(id)
                .ok()
                .filter(|id| !id.is_nil())
                .ok_or(RexError::InvalidId)
        }
        #[derive(Serialize, Deserialize)]
        struct Session {
            session_id: String,
        }
        let host = HostId::parse(&binding.host_id)?;
        let session = Session {
            session_id: format!("session:{}", resource(&binding.session_id, "session:")?),
        };
        resource(&binding.window_id, "window:")?;
        resource(&binding.block_id, "block:")?;
        let before = self.whoami().await?;
        if before.host_id != host {
            return Err(RexError::BindingMismatch);
        }
        let response = self
            .run(vec![
                "api".into(),
                "call".into(),
                "session.view".into(),
                serde_json::to_string(&session).map_err(|_| RexError::InvalidInput)?,
            ])
            .await;
        match response {
            Ok(bytes) => {
                let view: Session =
                    serde_json::from_slice(&bytes).map_err(|_| RexError::InvalidResponse)?;
                if view.session_id != session.session_id {
                    return Err(RexError::BindingMismatch);
                }
                Ok(false)
            }
            Err(RexError::SessionNotFound) => {
                // A restarted or reconfigured server cannot release a previous owner's work.
                let after = self.whoami().await?;
                if after.host_id != host || after.instance_id != before.instance_id {
                    return Err(RexError::BindingMismatch);
                }
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    fn command(&self, args: &[String]) -> Result<Command, RexError> {
        if self
            .server
            .as_ref()
            .is_some_and(|server| server.is_empty() || server.contains('\0'))
        {
            return Err(RexError::InvalidInput);
        }
        let mut command = Command::new("rex");
        command.args(["--autostart=false", "--timeout", "8s"]);
        if let Some(server) = &self.server {
            command.arg("--server").arg(server);
        }
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_remove("REX_SESSION")
            .env_remove("REX_BLOCK")
            .env_remove("REX_CLIENT")
            .kill_on_drop(true);
        Ok(command)
    }

    async fn run(&self, args: Vec<String>) -> Result<Vec<u8>, RexError> {
        let mut command = self.command(&args)?;
        let mut child = command.spawn().map_err(|_| RexError::Unavailable)?;
        let result = tokio::time::timeout(CALL_TIMEOUT, async {
            let stdout = child.stdout.take().ok_or(RexError::ReadFailed)?;
            let stderr = child.stderr.take().ok_or(RexError::ReadFailed)?;
            let (bytes, error, status) = tokio::try_join!(
                bounded_output(stdout, MAX_OUTPUT_BYTES),
                bounded_output(stderr, MAX_ERROR_BYTES),
                child.wait(),
            )
            .map_err(|_| RexError::ReadFailed)?;
            if bytes.len() as u64 > MAX_OUTPUT_BYTES {
                return Err(RexError::OutputTooLarge);
            }
            if error.len() as u64 > MAX_ERROR_BYTES {
                return Err(RexError::ReadFailed);
            }
            if !status.success() {
                if std::str::from_utf8(&error)
                    .is_ok_and(|error| error.trim_end().ends_with("(status=413 code=too_large)"))
                {
                    return Err(RexError::OutputTooLarge);
                }
                if std::str::from_utf8(&error).is_ok_and(|error| {
                    error
                        .trim_end()
                        .ends_with("(status=404 code=session_not_found)")
                }) {
                    return Err(RexError::SessionNotFound);
                }
                return Err(RexError::ReadFailed);
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| RexError::ReadFailed)
        .and_then(std::convert::identity);
        // This only stops the owned CLI client, never a Rex server or remote server.
        let _ = child.start_kill();
        if !matches!(
            tokio::time::timeout(Duration::from_secs(2), child.wait()).await,
            Ok(Ok(_))
        ) {
            return Err(RexError::ReadFailed);
        }
        result
    }
}
async fn bounded_output(
    input: impl tokio::io::AsyncRead + Unpin,
    limit: u64,
) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input.take(limit + 1).read_to_end(&mut bytes).await?;
    Ok(bytes)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_native_host_ids() {
        assert!(HostId::parse("00000000-0000-0000-0000-000000000000").is_err());
        assert!(HostId::parse("not-a-uuid").is_err());
    }

    #[test]
    fn cli_argv_disables_autostart_and_scopes_server_without_shell_interpolation() {
        let client = RexClient::new(Some("https://worker.example.invalid".to_owned()));
        let command = client
            .command(&["whoami".to_owned(), "--json".to_owned()])
            .unwrap();
        let args: Vec<_> = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args,
            [
                "--autostart=false",
                "--timeout",
                "8s",
                "--server",
                "https://worker.example.invalid",
                "whoami",
                "--json"
            ]
        );
    }
}
