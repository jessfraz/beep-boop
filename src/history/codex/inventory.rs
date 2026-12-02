//! Codex's normal active listing omits chats whose native preview is empty.
//! Discover their IDs in the local catalog. The app-server owns all metadata
//! returned to the importer, including lineage, and all transcript reads.
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{fs, io::AsyncWriteExt, process::Command, time::timeout};
use uuid::Uuid;

use crate::history::{
    HistoryResponse,
    codex::{CodexHistory, ListCursor, ListPhase, NativeRead, NativeThread, ReadParams, RpcError},
};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionRequest {
    refresh_workspace_metadata: bool,
}

#[derive(Deserialize)]
struct Sessions {
    sessions: Vec<Session>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConfigRequest {
    include_layers: bool,
}

#[derive(Deserialize)]
struct ConfigReply {
    config: CatalogConfig,
}

#[derive(Deserialize)]
struct CatalogConfig {
    sqlite_home: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Session {
    is_active: bool,
    user_id: Option<String>,
    selected_workspace_account_id: Option<String>,
}

#[derive(Serialize)]
struct Query<'a> {
    path: &'a Path,
    selection: Selection<'a>,
    user: Option<String>,
    workspace: Option<String>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Selection<'a> {
    Unlisted { start: &'a str, limit: usize },
    Listed { ids: Vec<&'a str> },
    Missing { id: &'a str },
}

pub(super) fn cursor(id: Option<&String>) -> Result<Option<String>> {
    id.map(|id| {
        serde_json::to_string(&ListCursor {
            archived: false,
            phase: ListPhase::Unlisted,
            cursor: id.clone(),
        })
    })
    .transpose()
    .map_err(Into::into)
}

impl CodexHistory {
    pub(super) async fn state_home(&self) -> Result<PathBuf> {
        let reply: ConfigReply = self
            .rpc(
                "config/read",
                ConfigRequest {
                    include_layers: false,
                },
            )
            .await?;
        let path = match reply
            .config
            .sqlite_home
            .or_else(|| std::env::var_os("CODEX_SQLITE_HOME").map(PathBuf::from))
        {
            Some(path) => path,
            None => self.projection_home()?,
        };
        ensure!(
            path.is_absolute(),
            "Codex returned a relative SQLite directory"
        );
        Ok(path)
    }

    async fn catalog<T: DeserializeOwned>(
        &self,
        selection: Selection<'_>,
    ) -> Result<Option<Vec<T>>> {
        let path = self.state_home().await?.join("state_5.sqlite");
        if !fs::try_exists(&path).await? {
            return Ok(None);
        }
        let sessions: Sessions = match self
            .rpc(
                "accountSession/list",
                SessionRequest {
                    refresh_workspace_metadata: false,
                },
            )
            .await
        {
            Ok(sessions) => sessions,
            // Older app-servers provide no active native session identity.
            // Their local unowned records are still eligible.
            Err(error)
                if error.downcast_ref::<RpcError>().is_some_and(|error| {
                    error.code == -32601
                        || (error.code == -32600
                            && error.message.starts_with(
                                "Invalid request: unknown variant `accountSession/list`",
                            ))
                }) =>
            {
                Sessions {
                    sessions: Vec::new(),
                }
            }
            Err(error) => return Err(error),
        };
        let mut active = sessions
            .sessions
            .into_iter()
            .filter(|session| session.is_active);
        let session = active.next().unwrap_or_default();
        ensure!(
            active.next().is_none(),
            "Codex returned multiple active accounts"
        );
        let query = Query {
            path: &path,
            selection,
            user: session.user_id,
            workspace: session.selected_workspace_account_id,
        };
        let bytes = serde_json::to_vec(&query)?;
        let output = timeout(Duration::from_secs(10), async {
            let mut child = Command::new("node")
                .args(["--no-warnings", "--input-type=module", "--eval", CATALOG])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()?;
            child
                .stdin
                .take()
                .context("Missing native inventory input")?
                .write_all(&bytes)
                .await?;
            Ok::<_, anyhow::Error>(child.wait_with_output().await?)
        })
        .await??;
        ensure!(
            output.status.success() && output.stdout.len() < 8192,
            "Native Codex inventory is unavailable"
        );
        Ok(Some(serde_json::from_slice(&output.stdout)?))
    }

    pub(super) async fn listed_for_account(
        &self,
        mut threads: Vec<NativeThread>,
    ) -> Result<Vec<NativeThread>> {
        if !threads.is_empty() {
            let ids = threads.iter().map(|thread| thread.id.as_str()).collect();
            if let Some(rows) = self.catalog::<String>(Selection::Listed { ids }).await? {
                let allowed: HashSet<_> = rows.into_iter().collect();
                threads.retain(|thread| allowed.contains(&thread.id));
            }
        }
        Ok(threads)
    }

    pub(super) async fn unlisted_ids(&self, start: &str, limit: usize) -> Result<Vec<String>> {
        let ids = self
            .catalog::<String>(Selection::Unlisted { start, limit })
            .await?
            .unwrap_or_default();
        ensure!(
            ids.len() <= limit
                && ids
                    .iter()
                    .all(|id| Uuid::parse_str(id).is_ok() && id.as_str() >= start)
                && ids.windows(2).all(|pair| pair[0] < pair[1]),
            "Invalid native inventory page"
        );
        Ok(ids)
    }

    pub(super) async fn unlisted_page(&self, start: &str) -> Result<HistoryResponse> {
        ensure!(
            Uuid::parse_str(start).is_ok(),
            "Invalid unlisted Codex cursor"
        );
        let ids = self.unlisted_ids(start, 26).await?;
        let next = cursor(ids.get(25))?;
        let mut threads = Vec::new();
        for id in ids.iter().take(25) {
            let read: NativeRead = match self
                .rpc(
                    "thread/read",
                    ReadParams {
                        thread_id: id,
                        include_turns: false,
                    },
                )
                .await
            {
                Ok(read) => read,
                Err(error) if error.downcast_ref::<RpcError>().is_some() => {
                    // A still-owned catalog row can outlive its rollout. Queue
                    // that ID for the ordinary read path to record its gap;
                    // other chats on this page can still reach the importer.
                    let rows = self
                        .catalog::<NativeThread>(Selection::Missing { id })
                        .await?;
                    if let Some(row) = rows.into_iter().flatten().next() {
                        ensure!(row.id == *id, "Codex catalog returned another thread");
                        let mut thread = row.metadata(false)?;
                        thread.version_reliable = false;
                        threads.push(thread);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            ensure!(read.thread.id == *id, "Codex returned another thread");
            if !read.thread.ephemeral && read.thread.attached_to_thread_id.is_none() {
                threads.push(read.thread.metadata(false)?);
            }
        }
        self.finish_inventory_page(false, threads, next).await
    }
}

// The ID index streams this range in key order. The archived index would scan
// and sort every active row for each page. Older accountless chats are visible
// to Codex's own currentAccountOnly listing. Identified chats require a match.
const CATALOG: &str = r#"
import { DatabaseSync } from 'node:sqlite';
import { readFileSync } from 'node:fs';
const q = JSON.parse(readFileSync(0, 'utf8'));
const db = new DatabaseSync(q.path, {readOnly:true});
try {
  const columns = new Set(db.prepare('PRAGMA table_info(threads)').all().map(row => row.name));
  const filters = [], account = [];
  for (const [column, value] of [['creator_user_id', q.user], ['creator_account_id', q.workspace]]) {
    if (columns.has(column)) { filters.push(`AND (${column} IS NULL OR ${column}=?)`); account.push(value); }
  }
  const scoped = filters.join(' '), selection = q.selection;
  let rows;
  const unattached = columns.has('attached_thread_parent_id') ? 'AND attached_thread_parent_id IS NULL' : '';
  if (selection.type === 'missing') {
    const name = columns.has('name') ? "coalesce(nullif(name,''),title)" : "title";
    rows = db.prepare(`SELECT id,substr(${name},1,256) AS name,cwd,created_at AS createdAt,updated_at AS updatedAt
      FROM threads WHERE id=? AND archived=0 AND preview='' ${unattached} ${scoped}`).all(selection.id, ...account);
  } else if (selection.type === 'listed') {
    rows = db.prepare(`SELECT id FROM threads WHERE id IN (SELECT value FROM json_each(?)) ${scoped}`)
      .all(JSON.stringify(selection.ids), ...account);
  } else {
    rows = db.prepare(`SELECT id FROM threads INDEXED BY sqlite_autoindex_threads_1
      WHERE id>=? AND archived=0 AND preview='' ${unattached} ${scoped}
      ORDER BY id LIMIT ?`).all(selection.start, ...account, selection.limit);
  }
  process.stdout.write(JSON.stringify(selection.type === 'missing' ? rows : rows.map(row => row.id)));
} finally { db.close(); }
"#;
