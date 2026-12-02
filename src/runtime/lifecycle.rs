//! Request ownership and connection controls, independent of wire transport.

use crate::protocol::RuntimeCommand;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
    Main,
    MainObserver,
    Conversation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestLifecycle {
    Once,
    Login,
    Chat,
    Worker { interactive: bool },
    View(View),
    Background,
    Coordinator,
    Detached,
}

impl RequestLifecycle {
    pub fn for_command(command: &RuntimeCommand) -> Option<Self> {
        Some(match command {
            RuntimeCommand::Login => Self::Login,
            RuntimeCommand::Chat { .. } => Self::Chat,
            RuntimeCommand::RunTask { interactive, .. } => Self::Worker {
                interactive: *interactive == Some(true),
            },
            RuntimeCommand::AttachMain => Self::View(View::Main),
            RuntimeCommand::ObserveMain { .. } => Self::View(View::MainObserver),
            RuntimeCommand::AttachConversation { .. } => Self::View(View::Conversation),
            RuntimeCommand::RunBackground { .. } => Self::Background,
            RuntimeCommand::ConfigureCoordinator { .. }
            | RuntimeCommand::RegisterNode { .. }
            | RuntimeCommand::SetConnectedNodes { .. } => Self::Coordinator,
            RuntimeCommand::OAuthCallback { .. }
            | RuntimeCommand::WorkerInput { .. }
            | RuntimeCommand::SubmitInput { .. }
            | RuntimeCommand::DetachWorker
            | RuntimeCommand::DetachMain
            | RuntimeCommand::DetachConversation
            | RuntimeCommand::Interrupt
            | RuntimeCommand::HostReply { .. }
            | RuntimeCommand::Watch
            | RuntimeCommand::ConnectWorker { .. } => return None,
            RuntimeCommand::CodexThreads { .. }
            | RuntimeCommand::BindCodexThread { .. }
            | RuntimeCommand::ConversationUsage { .. }
            | RuntimeCommand::Attachment { .. }
            | RuntimeCommand::SyncJobs { .. }
            | RuntimeCommand::JobStatus
            | RuntimeCommand::ListJobs
            | RuntimeCommand::ReadJob { .. }
            | RuntimeCommand::RetryJob { .. }
            | RuntimeCommand::RunJob { .. }
            | RuntimeCommand::Environment { .. }
            | RuntimeCommand::SourceStates
            | RuntimeCommand::SourceDiagnostics
            | RuntimeCommand::IngestSource { .. }
            | RuntimeCommand::TriageSources { .. }
            | RuntimeCommand::Status
            | RuntimeCommand::Usage { .. }
            | RuntimeCommand::MainInput { .. }
            | RuntimeCommand::MainInterrupt
            | RuntimeCommand::MainFeedback { .. }
            | RuntimeCommand::ConversationSettings { .. }
            | RuntimeCommand::Logout
            | RuntimeCommand::SearchTasks { .. }
            | RuntimeCommand::ListTasks
            | RuntimeCommand::ListConversations { .. }
            | RuntimeCommand::ConversationInput { .. }
            | RuntimeCommand::ConversationInterrupt { .. }
            | RuntimeCommand::ListResources
            | RuntimeCommand::CollectResources { .. }
            | RuntimeCommand::ReadTask { .. }
            | RuntimeCommand::ReadHistory { .. }
            | RuntimeCommand::ReadToolDetails { .. }
            | RuntimeCommand::Feedback { .. }
            | RuntimeCommand::ReadFeedback { .. }
            | RuntimeCommand::ImportCodex { .. }
            | RuntimeCommand::ImportStatus
            | RuntimeCommand::RetryHistoryIndex
            | RuntimeCommand::TaskInput { .. }
            | RuntimeCommand::AnnotateTranscript { .. }
            | RuntimeCommand::ListNotices { .. }
            | RuntimeCommand::SearchHistory { .. }
            | RuntimeCommand::ReadConversation { .. }
            | RuntimeCommand::OpenConversation { .. }
            | RuntimeCommand::RevokeAllocation { .. } => Self::Once,
        })
    }

    pub fn allows(self, command: &RuntimeCommand) -> bool {
        match command {
            RuntimeCommand::OAuthCallback { .. } => self == Self::Login,
            RuntimeCommand::Interrupt => matches!(
                self,
                Self::Chat | Self::Worker { .. } | Self::View(View::Main)
            ),
            RuntimeCommand::SubmitInput { .. } => self.accepts_input(),
            RuntimeCommand::WorkerInput { .. } | RuntimeCommand::DetachWorker => {
                self == Self::Worker { interactive: true }
            }
            _ => false,
        }
    }

    fn accepts_input(self) -> bool {
        matches!(
            self,
            Self::Chat | Self::Worker { interactive: true } | Self::View(View::Main)
        )
    }

    pub fn is_service_owned(self) -> bool {
        matches!(self, Self::Background | Self::Coordinator)
    }

    /// Release a connection's attachment once, without revoking admitted work.
    pub fn detach(&mut self) -> Option<RuntimeCommand> {
        std::mem::replace(self, Self::Detached).disconnect_command()
    }

    fn disconnect_command(self) -> Option<RuntimeCommand> {
        match self {
            Self::Worker { interactive: true } => Some(RuntimeCommand::DetachWorker),
            Self::View(View::Main | View::MainObserver) => Some(RuntimeCommand::DetachMain),
            Self::View(View::Conversation) => Some(RuntimeCommand::DetachConversation),
            _ => None,
        }
    }
}
