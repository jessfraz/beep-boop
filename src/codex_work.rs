//! Native Codex work runs on the machine selected by the coordinator.
use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use ts_rs::TS;

use crate::{
    codex::{Codex, Dispatch, TurnState},
    protocol::{HostDelivery, HostResult},
};

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CodexRequest {
    LookupPullRequest {
        owner: String,
        repo: String,
        number: u32,
    },
    ListThreads {
        archived: bool,
        cursor: Option<String>,
    },
    InterruptTurn {
        thread_id: String,
        turn_id: String,
    },
    CreateInbox {
        cwd: String,
    },
    PostNotice {
        thread_id: String,
        input_id: String,
        text: String,
    },
    CreateThread {
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        title: Option<String>,
    },
    StartTurn {
        thread_id: String,
        input_id: String,
        prompt: String,
        model: Option<String>,
        effort: Option<String>,
    },
    FindTurn {
        thread_id: String,
        input_id: String,
    },
    TurnState {
        thread_id: String,
        turn_id: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CodexResponse {
    Owners { thread_ids: Vec<String> },
    Threads { page: CodexThreadPage },
    MissingThread,
    Thread { thread_id: String },
    Accepted { turn_id: String },
    Busy,
    Uncertain,
    Found { turn_id: Option<String> },
    Running,
    Completed { text: String },
    Failed { message: String },
    Interrupted,
}

impl From<Dispatch> for CodexResponse {
    fn from(started: Dispatch) -> Self {
        match started {
            Dispatch::Accepted { turn_id } => Self::Accepted { turn_id },
            Dispatch::Busy => Self::Busy,
            Dispatch::MissingThread => Self::MissingThread,
            Dispatch::Uncertain => Self::Uncertain,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct CodexThread {
    pub id: String,
    pub title: String,
    pub cwd: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, TS)]
pub struct CodexThreadPage {
    pub threads: Vec<CodexThread>,
    pub next_cursor: Option<String>,
}

#[derive(Default)]
pub struct CodexHost {
    // A host's callbacks share its managed daemon. Keep the client across
    // create/start so an empty thread is still attached for the first input.
    client: Mutex<Option<Codex>>,
}

impl CodexHost {
    pub async fn execute(&self, request: CodexRequest) -> HostResult {
        let mut slot = self.client.lock().await;
        let client = match slot.as_mut() {
            Some(client) if client.is_reusable() => client,
            _ => match Codex::connect().await {
                Ok(connected) => match slot.as_mut() {
                    Some(client) => {
                        client.replace_transport(connected);
                        client
                    }
                    None => slot.insert(connected),
                },
                Err(error) => {
                    return HostResult::Failed {
                        message: format!("Connect to Codex on the owning host: {error:#}"),
                        delivery: Some(HostDelivery::NotStarted),
                    };
                }
            },
        };
        let result = match request {
            CodexRequest::LookupPullRequest {
                owner,
                repo,
                number,
            } => client
                .pull_request_owners(&owner, &repo, number)
                .await
                .map(|thread_ids| CodexResponse::Owners { thread_ids }),
            CodexRequest::ListThreads { archived, cursor } => client
                .list_threads(archived, cursor.as_deref())
                .await
                .map(|page| CodexResponse::Threads { page }),
            CodexRequest::InterruptTurn { thread_id, turn_id } => client
                .interrupt_turn(&thread_id, &turn_id)
                .await
                .map(|()| CodexResponse::Interrupted),
            CodexRequest::CreateInbox { cwd } => client
                .create_inbox(Path::new(&cwd))
                .await
                .map(|thread_id| CodexResponse::Thread { thread_id }),
            CodexRequest::PostNotice {
                thread_id,
                input_id,
                text,
            } => client
                .post_notice(&thread_id, &input_id, &text)
                .await
                .map(CodexResponse::from),
            CodexRequest::CreateThread { cwd, title } => client
                .create_thread(Path::new(&cwd), title.as_deref())
                .await
                .map(|thread_id| CodexResponse::Thread { thread_id }),
            CodexRequest::StartTurn {
                thread_id,
                input_id,
                prompt,
                model,
                effort,
            } => client
                .start_turn(
                    &thread_id,
                    &input_id,
                    &prompt,
                    model.as_deref(),
                    effort.as_deref(),
                )
                .await
                .map(CodexResponse::from),
            CodexRequest::FindTurn {
                thread_id,
                input_id,
            } => client
                .find_turn(&thread_id, &input_id)
                .await
                .map(|turn_id| CodexResponse::Found { turn_id }),
            CodexRequest::TurnState { thread_id, turn_id } => client
                .turn_state(&thread_id, &turn_id)
                .await
                .map(|state| match state {
                    TurnState::Running => CodexResponse::Running,
                    TurnState::WriterBusy => CodexResponse::Busy,
                    TurnState::Completed { text } => CodexResponse::Completed { text },
                    TurnState::Failed { message } => CodexResponse::Failed { message },
                    TurnState::Interrupted => CodexResponse::Interrupted,
                }),
        };
        match result {
            Ok(response) => HostResult::Codex { response },
            // start_turn returns Uncertain for any write lacking a receipt.
            Err(error) => HostResult::Failed {
                message: format!("{error:#}"),
                delivery: Some(HostDelivery::NotStarted),
            },
        }
    }
}
