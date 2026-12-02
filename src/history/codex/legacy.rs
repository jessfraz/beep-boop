//! The earliest Codex rollouts stored Responses items directly, before the
//! session_meta envelope supported by app-server. Only their native header
//! and filename together authorize a read.
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::history::{
    HistoryGapCode, HistoryResponse, HistoryThread,
    codex::{
        CodexHistory, NativeEntry, PAGE_BYTES, bounded, digest, gap, gap_response, remove_encrypted,
    },
};

pub(super) const PREFIX: &str = "legacy-codex:";
const HEADER_MAX: usize = 256 * 1024;
const RECORD_MAX: usize = 8 * 1024 * 1024;
const MAX_DIRECTORY_ENTRIES: usize = 100_000;

#[derive(Default)]
pub(super) struct Catalog {
    approved: HashSet<String>,
    active: Option<BTreeMap<String, Rollout>>,
    archived: Option<BTreeMap<String, Rollout>>,
}

impl Catalog {
    pub(super) fn listed(&self, thread_id: &str) -> Option<Rollout> {
        if !self.approved.contains(thread_id) {
            return None;
        }
        [&self.active, &self.archived]
            .into_iter()
            .flatten()
            .find_map(|map| map.get(thread_id).cloned())
    }
    pub(super) fn approve(&mut self, id: String) {
        self.approved.insert(id);
    }
    fn slot(&mut self, archived: bool) -> &mut Option<BTreeMap<String, Rollout>> {
        if archived {
            &mut self.archived
        } else {
            &mut self.active
        }
    }
    pub(super) fn reset(&mut self, archived: bool) {
        self.approved.clear();
        *self.slot(archived) = None;
    }
    pub(super) fn get(
        &mut self,
        home: PathBuf,
        archived: bool,
    ) -> Result<&mut BTreeMap<String, Rollout>> {
        let slot = self.slot(archived);
        if slot.is_none() {
            let mut files = BTreeMap::new();
            let root = home.join(if archived {
                "archived_sessions"
            } else {
                "sessions"
            });
            if root.exists() {
                let mut budget = MAX_DIRECTORY_ENTRIES;
                discover(&home, &root, archived, 0, &mut budget, &mut files)?;
            }
            *slot = Some(files);
        }
        slot.as_mut().context("Missing legacy catalog")
    }
}

#[derive(Clone)]
pub(super) struct Rollout {
    pub(super) thread: HistoryThread,
    home: PathBuf,
    path: PathBuf,
}

#[derive(Deserialize)]
struct Header {
    id: Uuid,
    timestamp: String,
    // Session instructions are neither retained nor executed.
    #[serde(rename = "instructions")]
    _instructions: serde::de::IgnoredAny,
}

fn open(home: &Path, path: &Path) -> Result<File> {
    ensure!(
        path.starts_with(home) && fs::canonicalize(path)? == path,
        "Invalid legacy Codex rollout path"
    );
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let opened = file.metadata()?;
    let resolved = fs::canonicalize(path)?;
    ensure!(
        resolved == path && resolved.starts_with(home),
        "Legacy rollout escaped Codex home"
    );
    let checked = fs::metadata(resolved)?;
    ensure!(
        opened.is_file() && opened.dev() == checked.dev() && opened.ino() == checked.ino(),
        "Legacy rollout changed during open"
    );
    Ok(file)
}

fn line(reader: &mut BufReader<File>, max: usize, buffer: &mut Vec<u8>) -> Result<usize> {
    buffer.clear();
    let n = reader.take(max as u64 + 1).read_until(b'\n', buffer)?;
    ensure!(n <= max, "Legacy Codex record exceeds the bounded reader");
    Ok(n)
}

fn version(id: Uuid, metadata: &fs::Metadata) -> String {
    digest(
        format!(
            "legacy-rollout-v1:{id}:{}:{}:{}:{}",
            metadata.ino(),
            metadata.len(),
            metadata.mtime(),
            metadata.mtime_nsec()
        )
        .as_bytes(),
    )
}

fn discover(
    home: &Path,
    dir: &Path,
    archived: bool,
    depth: usize,
    remaining: &mut usize,
    found: &mut BTreeMap<String, Rollout>,
) -> Result<()> {
    if fs::symlink_metadata(dir)?.file_type().is_symlink() || fs::canonicalize(dir)? != dir {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        *remaining = remaining
            .checked_sub(1)
            .context("Legacy Codex inventory exceeded its directory bound")?;
        let entry = entry?;
        let ty = entry.file_type()?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if ty.is_dir()
            && !archived
            && depth < 3
            && name.len() == [4, 2, 2][depth]
            && name.bytes().all(|c| c.is_ascii_digit())
        {
            discover(home, &entry.path(), archived, depth + 1, remaining, found)?;
            continue;
        }
        if !ty.is_file() || (!archived && depth != 3) {
            continue;
        }
        let Some(stem) = name
            .strip_prefix("rollout-")
            .and_then(|n| n.strip_suffix(".jsonl"))
        else {
            continue;
        };
        let Some(id) = stem
            .get(stem.len().saturating_sub(36)..)
            .and_then(|s| Uuid::parse_str(s).ok())
        else {
            continue;
        };
        let path = entry.path();
        let file = open(home, &path)?;
        let meta = file.metadata()?;
        let mut reader = BufReader::new(file);
        let mut buffer = Vec::new();
        if line(&mut reader, HEADER_MAX, &mut buffer).is_err() {
            continue;
        }
        let Ok(header) = serde_json::from_slice::<Header>(&buffer) else {
            continue;
        };
        if header.id != id {
            continue;
        }
        let Ok(time) = chrono::DateTime::parse_from_rfc3339(&header.timestamp) else {
            continue;
        };
        let id_text = id.to_string();
        let thread = HistoryThread {
            id: id_text.clone(),
            title: "Codex conversation".to_owned(),
            cwd: String::new(),
            created_at: time.timestamp(),
            updated_at: meta.mtime(),
            forked_from_id: None,
            parent_thread_id: None,
            version: version(id, &meta),
            version_reliable: true,
            archived,
        };
        found.entry(id_text).or_insert_with(|| Rollout {
            thread,
            home: home.to_owned(),
            path,
        });
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
pub(super) struct Cursor {
    id: Uuid,
    version: String,
    offset: u64,
    turn: u64,
}

/// The public catalog may hide indexed threads (including another account's).
/// A registered ID always belongs to the native reader, even if its old file remains.
pub(super) async fn state_members(home: &Path, ids: &[String]) -> Result<Option<HashSet<String>>> {
    use std::{process::Stdio, time::Duration};
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::process::Command::new("node")
            .args([
                "--no-warnings",
                "--input-type=module",
                "--eval",
                STATE_MEMBERS,
            ])
            .arg(home)
            .arg(serde_json::to_string(ids)?)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    ensure!(
        output.status.success() && output.stdout.len() < 64 * 1024,
        "Read native Codex ID ownership"
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}
const STATE_MEMBERS: &str = r#"
import {DatabaseSync} from 'node:sqlite';
import {lstatSync,realpathSync} from 'node:fs';
import {join} from 'node:path';
const path=join(process.argv[1],'state_5.sqlite');
const stat=lstatSync(path,{throwIfNoEntry:false});
if (!stat) { process.stdout.write('null'); } else {
  if(!stat.isFile() || realpathSync(path)!==path) throw Error('unexpected native state path');
  const db=new DatabaseSync(path,{readOnly:true,timeout:2000});
  const known=db.prepare("SELECT 1 FROM pragma_table_info('threads') WHERE name='id' AND pk>0").get();
  const rows=known?db.prepare("SELECT id FROM threads WHERE id IN (SELECT value FROM json_each(?))").all(process.argv[2]).map(r=>r.id):null;
  db.close(); process.stdout.write(JSON.stringify(rows));
}
"#;

impl Rollout {
    pub(super) async fn read(
        &self,
        history: &CodexHistory,
        saved: Option<Cursor>,
    ) -> Result<HistoryResponse> {
        if state_members(
            &history.state_home().await?,
            std::slice::from_ref(&self.thread.id),
        )
        .await?
        .is_some_and(|indexed| indexed.contains(&self.thread.id))
        {
            return Ok(gap_response(
                self.thread.id.clone(),
                String::new(),
                HistoryGapCode::Changed,
                "Codex now owns this session in its native catalog; refresh the inventory",
            ));
        }
        let id = Uuid::parse_str(&self.thread.id)?;
        let file = open(&self.home, &self.path)?;
        let meta = file.metadata()?;
        let ver = version(id, &meta);
        let mut pos = saved.unwrap_or_else(|| Cursor {
            id,
            version: ver.clone(),
            offset: 0,
            turn: 0,
        });
        ensure!(
            pos.id == id && pos.offset <= meta.len(),
            "Invalid legacy history cursor"
        );
        if pos.version != ver {
            return Ok(gap_response(
                id.to_string(),
                ver,
                HistoryGapCode::Changed,
                "Legacy Codex source changed; reread its history",
            ));
        }
        let mut reader = BufReader::new(file);
        let mut buf = Vec::new();
        if pos.offset == 0 {
            let size = line(&mut reader, HEADER_MAX, &mut buf)?;
            let header: Header =
                serde_json::from_slice(&buf).context("Invalid legacy Codex session header")?;
            ensure!(header.id == id, "Legacy Codex session identity changed");
            pos.offset = size as u64;
        } else {
            reader.seek(SeekFrom::Start(pos.offset))?;
        }
        let mut items = Vec::new();
        let mut gaps = Vec::new();
        let mut size = 0;
        for _ in 0..256 {
            let offset = pos.offset;
            let n = line(&mut reader, RECORD_MAX, &mut buf)?;
            if n == 0 {
                break;
            }
            let data = serde_json::from_slice::<Value>(&buf);
            let mut turn = pos.turn;
            match data {
                Ok(data) => {
                    if let Some(entry) = record(data, offset, &mut turn) {
                        let (item, mut missing) =
                            history.normalize(&self.thread.id, &entry, offset).await?;
                        let bytes =
                            serde_json::to_vec(&item)?.len() + serde_json::to_vec(&missing)?.len();
                        if size + bytes > PAGE_BYTES - 8192 && !items.is_empty() {
                            break;
                        }
                        size += bytes;
                        items.extend(item);
                        gaps.append(&mut missing);
                    }
                }
                Err(_) => gaps.push(gap(
                    HistoryGapCode::Invalid,
                    None,
                    "Malformed legacy Codex record",
                )),
            }
            pos.offset += n as u64;
            pos.turn = turn;
            if items.len() >= 64 {
                break;
            }
        }
        if version(id, &reader.get_ref().metadata()?) != ver {
            return Ok(gap_response(
                id.to_string(),
                ver,
                HistoryGapCode::Changed,
                "Legacy Codex source changed during read",
            ));
        }
        let exhausted = pos.offset == meta.len();
        let next_cursor = if exhausted {
            None
        } else {
            Some(format!("{PREFIX}{}", serde_json::to_string(&pos)?))
        };
        bounded(HistoryResponse::Read {
            thread_id: id.to_string(),
            version: ver,
            items,
            next_cursor,
            resume_cursor: None,
            source_exhausted: exhausted,
            complete: exhausted && gaps.is_empty(),
            gaps,
        })
    }
}

fn record(mut raw: Value, offset: u64, turn: &mut u64) -> Option<NativeEntry> {
    let kind = raw.get("type")?.as_str()?.to_owned();
    let id = raw
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("legacy-{offset}"));
    let item = match kind.as_str() {
        "message" => {
            let role = match raw.get("role")?.as_str()? {
                "user" => {
                    *turn = offset;
                    "userMessage"
                }
                "assistant" => "agentMessage",
                _ => return None,
            };
            let content = raw
                .get("content")?
                .as_array()?
                .iter()
                .filter_map(|part| match part.get("type")?.as_str()? {
                    "input_text" | "output_text" => {
                        Some(json!({"type":"text","text":part.get("text")?.as_str()?}))
                    }
                    "input_image" => {
                        let url = part.get("image_url")?.as_str()?;
                        if url.starts_with("data:image/") {
                            Some(json!({"type":"image","url":url}))
                        } else {
                            Some(json!({"type":"image","fileId":"unavailable"}))
                        }
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            json!({"id":id,"type":role,"content":content})
        }
        "reasoning" => {
            remove_encrypted(&mut raw);
            raw.as_object_mut()?.insert("id".into(), Value::String(id));
            raw
        }
        "system" | "developer" | "authentication" | "session_meta" => return None,
        _ => {
            remove_encrypted(&mut raw);
            let text =
                crate::history::codex::excerpt(&crate::history::codex::item_text(&raw), 16 * 1024);
            json!({"type":kind,"id":id,"text":text,"raw":raw})
        }
    };
    Some(NativeEntry {
        turn_id: format!("legacy-turn-{turn}"),
        item,
        started_at_ms: None,
        completed_at_ms: None,
    })
}

#[cfg(test)]
mod tests {
    use crate::history::{HistoryRequest, HistoryResponse, HistorySource, codex::CodexHistory};
    use crate::protocol::HistoryRole;
    use serde_json::json;
    use std::{
        fs,
        path::{Path, PathBuf},
    };
    use tempfile::tempdir;

    const ID: &str = "01913224-8714-76c0-9864-4b56f5f00ba1";
    fn rollout(home: &Path, id: &str) -> PathBuf {
        let dir = home.join("sessions/2025/08/05");
        fs::create_dir_all(&dir).unwrap();
        dir.join(format!("rollout-2025-08-05T12-00-00-{id}.jsonl"))
    }
    fn service(home: &Path) -> CodexHistory {
        let mut source = CodexHistory::new();
        source.program =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codex-native.cjs");
        source.cache = home.join("private-cache");
        source.codex_home = Some(home.to_owned());
        source
    }
    async fn inventory(source: &CodexHistory, archived: bool) -> Vec<String> {
        let mut cursor = None;
        let mut ids = Vec::new();
        loop {
            let HistoryResponse::List {
                threads,
                next_cursor,
            } = source
                .request(HistoryRequest::List { archived, cursor })
                .await
                .unwrap()
            else {
                panic!("expected list")
            };
            ids.extend(threads.into_iter().map(|t| t.id));
            cursor = next_cursor;
            if cursor.is_none() {
                return ids;
            }
        }
    }
    #[tokio::test]
    async fn legacy_session_restarts_with_canonical_ids_and_yields_to_native_inventory() {
        let tmp = tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        let native = home.join("native.json");
        fs::write(
            &native,
            serde_json::to_vec(&json!({"threads":[],"turns":[]})).unwrap(),
        )
        .unwrap();
        let path = rollout(&home, ID);
        let header = json!({"id":ID,"timestamp":"2025-08-05T12:00:00Z","git":{},"instructions":"private setup instructions"});
        let mut lines=vec![header.to_string(),json!({"record_type":"state"}).to_string(),
            json!({"type":"message","role":"user","content":[{"type":"input_text","text":"Find the invoice"}]}).to_string(),
            json!({"type":"reasoning","id":"reasoning-a","summary":[{"text":"visible summary"}],"encrypted_content":"never retain encrypted reasoning"}).to_string()];
        for i in 0..70 {
            lines.push(json!({"type":"message","role":"assistant","id":format!("native-{i}"),"content":[{"type":"output_text","text":format!("Reply {i}")}]}).to_string());
        }
        fs::write(&path, lines.join("\n")).unwrap();
        let symlink_id = "01913224-8714-76c0-9864-4b56f5f00ba2";
        let outside = tempdir().unwrap();
        let private = outside.path().join("outside.jsonl");
        fs::write(&private, lines.join("\n").replace(ID, symlink_id)).unwrap();
        std::os::unix::fs::symlink(private, rollout(&home, symlink_id)).unwrap();
        let source = service(&home);
        assert_eq!(inventory(&source, false).await, vec![ID]);
        let HistoryResponse::Read {
            items, next_cursor, ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected read")
        };
        assert!(next_cursor.is_some());
        assert_eq!(items[0].text, "Find the invoice");
        assert!(matches!(items[0].role, HistoryRole::User));
        assert_eq!(items[1].text, "visible summary");
        assert!(!items[1].data.to_string().contains("encrypted"));
        assert!(
            !serde_json::to_string(&items)
                .unwrap()
                .contains("private setup")
        );
        drop(source);
        let source = service(&home);
        let HistoryResponse::Read {
            items, complete, ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: next_cursor,
            })
            .await
            .unwrap()
        else {
            panic!("expected read")
        };
        assert!(complete);
        assert_eq!(items.last().unwrap().id, "native-69");
        let thread = json!({"id":ID,"archived":true,"name":"Restored","preview":"","cwd":"/","createdAt":1,"updatedAt":2,"historyMode":"legacy","turns":[]});
        fs::write(
            native,
            serde_json::to_vec(&json!({"threads":[thread],"turns":[]})).unwrap(),
        )
        .unwrap();
        assert!(inventory(&source, false).await.is_empty());
        assert_eq!(inventory(&source, true).await, vec![ID]);
        let HistoryResponse::Read {
            items, complete, ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected read")
        };
        assert!(complete);
        assert!(items.is_empty());
        // A native state row may be hidden across both public archive listings.
        fs::write(
            home.join("native.json"),
            serde_json::to_vec(&json!({"threads":[],"turns":[]})).unwrap(),
        )
        .unwrap();
        assert!(std::process::Command::new("node").args(["--no-warnings","--input-type=module","--eval",
            "import {DatabaseSync} from 'node:sqlite'; const db=new DatabaseSync(process.argv[1]); db.exec('create table threads(id text primary key, archived integer default 0, preview text, attached_thread_parent_id text, creator_user_id text, creator_account_id text)'); db.prepare('insert into threads(id,creator_user_id) values(?,?)').run(process.argv[2], 'other-user');db.close();"])
            .arg(home.join("state_5.sqlite")).arg(ID).status().unwrap().success());
        assert!(inventory(&source, false).await.is_empty());
        let HistoryResponse::Read {
            items, complete, ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected read")
        };
        assert!(!complete && items.is_empty());
        assert_eq!(fs::read_to_string(path).unwrap(), lines.join("\n"));
    }
    #[tokio::test]
    #[ignore = "requires the installed Codex CLI and uses only a synthetic Codex home"]
    async fn installed_codex_imports_pre_envelope_rollout_without_modifying_it() {
        let temp = tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let path = rollout(&home, ID);
        let lines=[
            json!({"id":ID,"timestamp":"2025-08-05T12:00:00Z","instructions":"fixture","git":{}}),
            json!({"record_type":"state"}),
            json!({"type":"message","role":"user","content":[{"type":"input_text","text":"First unsupported format"}]}),
            json!({"type":"function_call_output","call_id":"fixture-call","output":"tool response"}),
            json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"Archived answer"}]}),
        ].map(|value| value.to_string()).join("\n");
        fs::write(&path, &lines).unwrap();
        let mut source = service(&home);
        source.program = "codex".into();
        assert_eq!(inventory(&source, false).await, vec![ID]);
        let HistoryResponse::Read {
            items,
            complete,
            gaps,
            ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected read")
        };
        assert!(complete && gaps.is_empty());
        assert_eq!(
            items
                .iter()
                .map(|item| item.text.as_str())
                .collect::<Vec<_>>(),
            [
                "First unsupported format",
                "tool response",
                "Archived answer"
            ]
        );
        assert_eq!(fs::read_to_string(path).unwrap(), lines);
    }
    #[tokio::test]
    async fn newly_indexed_uuid_cannot_read_from_an_approved_old_file() {
        let tmp = tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        fs::write(
            home.join("native.json"),
            serde_json::to_vec(&json!({"threads":[],"turns":[]})).unwrap(),
        )
        .unwrap();
        let source = service(&home);
        let header = json!({"id":ID,"timestamp":"2025-08-05T12:00:00Z","instructions":"fixture"});
        let msg = json!({"type":"message","role":"user","content":[{"type":"input_text","text":"synthetic"}]});
        fs::write(rollout(&home, ID), format!("{header}\n{msg}")).unwrap();
        assert_eq!(inventory(&source, false).await, vec![ID]);
        assert!(std::process::Command::new("node").args(["--no-warnings","--input-type=module","--eval",
           "import {DatabaseSync} from 'node:sqlite';const d=new DatabaseSync(process.argv[1]);d.exec('create table threads(id text primary key, creator_user_id text)');d.prepare('insert into threads values(?,?)').run(process.argv[2],'other-user');d.close();"]).arg(home.join("state_5.sqlite")).arg(ID).status().unwrap().success());
        let HistoryResponse::Read {
            items,
            gaps,
            complete,
            ..
        } = source
            .request(HistoryRequest::Read {
                thread_id: ID.into(),
                cursor: None,
            })
            .await
            .unwrap()
        else {
            panic!("read expected")
        };
        assert!(!complete);
        assert!(
            gaps.iter()
                .any(|gap| matches!(gap.code, crate::history::HistoryGapCode::Changed))
        );
        assert!(
            items.is_empty(),
            "A newly indexed private UUID must not use a stale legacy admission"
        );
    }
}
