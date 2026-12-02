//! Request ownership and connection controls, independent of wire transport.

use crate::protocol::RuntimeCommand;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestLifecycle {
    Once,
    Login,
    Background,
    Coordinator,
}

impl RequestLifecycle {
    pub fn for_command(command: &RuntimeCommand) -> Option<Self> {
        Some(match command {
            RuntimeCommand::Login => Self::Login,
            RuntimeCommand::RunBackground { .. } => Self::Background,
            RuntimeCommand::ConfigureCoordinator { .. }
            | RuntimeCommand::RegisterNode { .. }
            | RuntimeCommand::SetConnectedNodes { .. } => Self::Coordinator,
            RuntimeCommand::OAuthCallback { .. }
            | RuntimeCommand::HostReply { .. }
            | RuntimeCommand::ConnectWorker { .. } => return None,
            _ => Self::Once,
        })
    }

    pub fn is_service_owned(self) -> bool {
        matches!(self, Self::Background | Self::Coordinator)
    }
}
