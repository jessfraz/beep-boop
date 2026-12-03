//! Codex sometimes retains a model-visible image after its original file is gone.
//! Join the native item's identity and original locator to the paired inline image.
use std::{
    collections::{HashMap, HashSet},
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use tokio::{
    fs::File,
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    process::{Child, Command},
};

use crate::history::codex::{
    CodexHistory, NATIVE_BYTES, NativeRead, ReadParams, digest, locator_fingerprint, open_rollout,
};
use crate::history::{HistoryAssetKind, HistoryAssetRef};

type Stamp = (PathBuf, u64, u64, u32);
type Key = (String, String, String);
type Images = HashMap<Key, Option<Location>>;

#[derive(Clone, Copy, PartialEq)]
struct Record {
    offset: u64,
    len: usize,
}

#[derive(Clone)]
struct Location {
    record: Record,
    field: &'static str,
    index: usize,
    // Check the exact encoded value again after reopening/seeking the source.
    digest: String,
}
impl Location {
    fn new(record: Record, field: &'static str, index: usize, data: &str) -> Self {
        Self {
            record,
            field,
            index,
            digest: digest(data.as_bytes()),
        }
    }
}

#[derive(Default)]
pub(super) struct Catalog {
    native: Option<(String, Option<PathBuf>)>,
    stamp: Option<Stamp>,
    failed: bool,
    images: Images,
    reader: Option<RolloutReader>,
    last: Option<(Record, Value)>,
}

impl Catalog {
    pub(super) fn observe(&mut self, thread: &str, path: Option<&Path>) {
        if self
            .native
            .as_ref()
            .is_some_and(|(id, locator)| id == thread && locator.as_deref() == path)
        {
            // Retry transient read/cache failures when this source is observed again.
            if self.failed {
                self.stamp = None;
            }
            return;
        }
        self.native = Some((thread.to_owned(), path.map(Path::to_owned)));
        self.stamp = None;
        self.images.clear();
        self.reader = None;
        self.last = None;
    }
}

impl CodexHistory {
    pub(super) async fn rendition_asset(
        &self,
        thread: &str,
        turn: &str,
        item: &str,
        version: &str,
        original: &str,
    ) -> Result<HistoryAssetRef> {
        let (mime, bytes) = self
            .rendition(thread, turn, item, original)
            .await
            .context("No paired native rendition")?;
        let expected = digest(&bytes);
        let path = self.cold(&bytes).await?;
        let mut asset = self
            .register(
                thread,
                item,
                version,
                path,
                HistoryAssetKind::InlineMedia,
                &mime,
            )
            .await?;
        if asset.sha256.as_deref() != Some(expected.as_str()) {
            self.assets
                .lock()
                .await
                .remove(&(thread.to_owned(), asset.path));
            anyhow::bail!("Cached rendition bytes changed");
        }
        asset.source_path = Some(original.to_owned());
        Ok(asset)
    }

    async fn rendition(
        &self,
        thread: &str,
        turn: &str,
        item: &str,
        original: &str,
    ) -> Option<(String, Vec<u8>)> {
        let mut catalog = self.renditions.lock().await;
        if !catalog.native.as_ref().is_some_and(|(id, _)| id == thread) {
            // A resumed page has no trusted rollout locator in its cursor.
            let native: NativeRead = self
                .rpc(
                    "thread/read",
                    ReadParams {
                        thread_id: thread,
                        include_turns: false,
                    },
                )
                .await
                .ok()?;
            if native.thread.id != thread {
                return None;
            }
            catalog.observe(thread, native.thread.path.as_deref());
        }
        let locator = catalog.native.as_ref()?.1.as_deref()?;
        let stamp = locator_fingerprint(locator)?;
        let home = self.projection_home().ok()?;
        if catalog.stamp.as_ref() != Some(&stamp) {
            let images = Self::read_renditions(&home, thread, &stamp).await;
            catalog.failed = images.is_err();
            catalog.images = images.unwrap_or_default();
            catalog.stamp = Some(stamp.clone());
            catalog.reader = None;
            catalog.last = None;
        }
        let location = catalog
            .images
            .get(&(turn.into(), item.into(), original.into()))?
            .as_ref()?
            .clone();
        if !catalog
            .last
            .as_ref()
            .is_some_and(|(r, _)| *r == location.record)
        {
            let offset = location.record.offset;
            let compressed = stamp.0.extension().is_some_and(|ext| ext == "zst");
            // A sorted native walk advances one decoder. For replay of an older
            // page, reopen the same verified descriptor at the required offset.
            let mut reader = match catalog.reader.take() {
                Some(reader) if compressed && reader.offset <= offset => reader,
                _ => RolloutReader::open(&home, &stamp.0, offset).await.ok()?,
            };
            let remaining = offset.checked_sub(reader.offset)?;
            if remaining > 0 {
                let n = tokio::io::copy(
                    &mut (&mut reader.stream).take(remaining),
                    &mut tokio::io::sink(),
                )
                .await
                .ok()?;
                if n != remaining {
                    return None;
                }
            }
            let mut line = vec![0; location.record.len];
            reader.stream.read_exact(&mut line).await.ok()?;
            reader.offset = offset.checked_add(line.len() as u64)?;
            let row = serde_json::from_slice(&line).ok()?;
            catalog.last = Some((location.record, row));
            if compressed {
                catalog.reader = Some(reader);
            }
        }
        let data = catalog.last.as_ref()?.1["payload"][location.field][location.index]["image_url"]
            .as_str()?;
        if digest(data.as_bytes()) != location.digest
            || locator_fingerprint(&stamp.0).as_ref() != Some(&stamp)
        {
            return None;
        }
        let (mime, bytes) = inline_image(data)?;
        Some((mime.to_owned(), bytes))
    }

    async fn read_renditions(home: &Path, thread: &str, stamp: &Stamp) -> Result<Images> {
        let path = &stamp.0;
        let mut reader = RolloutReader::open(home, path, 0).await?;
        let mut buffer = Vec::new();
        let mut scan = Scan::default();
        let mut header = false;
        loop {
            buffer.clear();
            let length = (&mut reader.stream)
                .take(NATIVE_BYTES as u64 + 1)
                .read_until(b'\n', &mut buffer)
                .await?;
            if length == 0 {
                break;
            }
            ensure!(
                length <= NATIVE_BYTES,
                "Native rendition record exceeds the bounded reader"
            );
            let record = Record {
                offset: reader.offset,
                len: length,
            };
            reader.offset += length as u64;
            let row: Value = serde_json::from_slice(&buffer)?;
            let payload = &row["payload"];
            if !header {
                ensure!(
                    row["type"] == "session_meta" && payload["id"] == thread,
                    "Native rollout identity changed"
                );
                header = true;
                continue;
            }
            for (key, location) in scan.record(thread, &row, record) {
                scan.images
                    .entry(key)
                    .and_modify(|duplicate| *duplicate = None)
                    .or_insert(Some(location));
            }
        }
        if let Some(mut child) = reader.decoder {
            ensure!(child.wait().await?.success(), "Invalid compressed rollout");
        }
        ensure!(
            locator_fingerprint(path).as_ref() == Some(stamp),
            "Native rollout changed while resolving media"
        );
        Ok(scan.images)
    }
}

struct RolloutReader {
    stream: BufReader<Box<dyn AsyncRead + Unpin + Send + Sync>>,
    decoder: Option<Child>,
    offset: u64,
}

impl RolloutReader {
    async fn open(home: &Path, path: &Path, offset: u64) -> Result<Self> {
        ensure!(
            [home.join("sessions"), home.join("archived_sessions")]
                .iter()
                .any(|root| path.starts_with(root)),
            "Rollout is outside the native session directories"
        );
        let compressed = path.extension().is_some_and(|ext| ext == "zst");
        let plain = if compressed {
            path.with_extension("")
        } else {
            path.to_owned()
        };
        ensure!(
            plain.extension().is_some_and(|ext| ext == "jsonl"),
            "Unexpected native rollout format"
        );
        let mut file = open_rollout(home, path)?;
        if !compressed {
            file.seek(SeekFrom::Start(offset))?;
            return Ok(Self {
                stream: BufReader::new(Box::new(File::from_std(file))),
                decoder: None,
                offset,
            });
        }
        // The packaged Node decoder inherits only the already-verified file.
        let mut child=Command::new("node")
            .args(["-e","require('node:stream/promises').pipeline(process.stdin,require('node:zlib').createZstdDecompress(),process.stdout).catch(()=>{process.exitCode=1})"])
            .stdin(Stdio::from(file)).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn()?;
        let stdout = child.stdout.take().context("Missing zstd decoder stream")?;
        Ok(Self {
            stream: BufReader::new(Box::new(stdout)),
            decoder: Some(child),
            offset: 0,
        })
    }
}

#[derive(Default)]
struct Scan {
    turn: Option<String>,
    active: HashSet<String>,
    call: Option<Call>,
    user: Option<(Record, Vec<Value>)>,
    images: Images,
}

struct Call {
    id: String,
    kind: &'static str,
    input: String,
    view: Option<Key>,
}

impl Scan {
    fn record(&mut self, thread: &str, row: &Value, record: Record) -> Vec<(Key, Location)> {
        let payload = &row["payload"];
        let row_kind = row["type"].as_str();
        let kind = payload["type"].as_str();
        // Codex may inject developer instructions between a model-facing user
        // packet and its native completion. They carry no user attachments.
        if row_kind == Some("response_item")
            && kind == Some("message")
            && payload["role"] == "developer"
        {
            return vec![];
        }
        let previous_user = self.user.take();
        if (row_kind == Some("event_msg") && kind == Some("task_started"))
            || (row_kind == Some("turn_context")
                && payload["turn_id"].as_str() != self.turn.as_deref())
        {
            self.turn = payload["turn_id"].as_str().map(str::to_owned);
            self.active.clear();
            self.call = None;
        }
        let Some(turn) = self.turn.as_deref() else {
            return vec![];
        };
        match (row_kind, kind) {
            (Some("response_item"), Some("message")) if payload["role"] == "user" => {
                self.user = payload["content"]
                    .as_array()
                    .map(|content| (record, content.clone()));
            }
            (Some("response_item"), Some("custom_tool_call" | "function_call")) => {
                let Some(id) = payload["call_id"].as_str() else {
                    self.call = None;
                    return vec![];
                };
                // Any overlapping call makes all views in its bracket ambiguous.
                self.call = if self.active.is_empty() {
                    let (kind, input) = if kind == Some("function_call") {
                        ("function_call_output", "arguments")
                    } else {
                        ("custom_tool_call_output", "input")
                    };
                    payload[input].as_str().map(|s| Call {
                        id: id.into(),
                        kind,
                        input: s.into(),
                        view: None,
                    })
                } else {
                    None
                };
                self.active.insert(id.into());
            }
            (Some("event_msg"), Some("item_completed"))
                if payload["thread_id"] == thread && payload["turn_id"] == turn =>
            {
                let native = &payload["item"];
                let Some(id) = native["id"].as_str() else {
                    return vec![];
                };
                if native["type"] == "ImageView"
                    && let Some(call) = self.call.take()
                {
                    // There must be precisely one view and its exact local path
                    // must occur in the input of this same tool invocation.
                    if call.view.is_none()
                        && let Some(path) = native["path"].as_str().and_then(local_file_path)
                        && mentions(&call.input, &path)
                    {
                        self.call = Some(Call {
                            view: Some((turn.into(), id.into(), path)),
                            ..call
                        });
                    }
                } else if native["type"] == "UserMessage"
                    && let Some((source, model)) = previous_user
                {
                    return user_images(turn, id, native, &model, source);
                }
            }
            (Some("response_item"), Some("custom_tool_call_output" | "function_call_output")) => {
                let Some(id) = payload["call_id"].as_str() else {
                    return vec![];
                };
                self.active.remove(id);
                if self.call.as_ref().is_some_and(|c| c.id == id)
                    && let Some(call) = self.call.take()
                    && Some(call.kind) == kind
                    && let Some(key) = call.view
                    && let Some(output) = payload["output"].as_array()
                {
                    let mut images = output
                        .iter()
                        .enumerate()
                        .filter(|(_, b)| b["type"] == "input_image");
                    if let (Some((index, image)), None) = (images.next(), images.next())
                        && let Some(data) = image["image_url"].as_str()
                    {
                        return vec![(key, Location::new(record, "output", index, data))];
                    }
                }
            }
            (Some("event_msg"), Some("task_complete" | "turn_aborted")) => {
                self.turn = None;
                self.active.clear();
                self.call = None;
            }
            _ => {}
        }
        vec![]
    }
}

fn local_file_path(uri: &str) -> Option<String> {
    let raw = uri.strip_prefix("file://")?;
    if !raw.starts_with('/') {
        return None;
    }
    let mut bytes = Vec::with_capacity(raw.len());
    let mut iter = raw.bytes();
    while let Some(byte) = iter.next() {
        if byte == b'%' {
            let pair = [iter.next()?, iter.next()?];
            bytes.push(u8::from_str_radix(std::str::from_utf8(&pair).ok()?, 16).ok()?);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).ok()
}

fn mentions(input: &str, path: &str) -> bool {
    let boundary = |c: char| c.is_whitespace() || matches!(c, '\'' | '"' | '`');
    input.match_indices(path).any(|(i, _)| {
        input[..i].chars().next_back().is_none_or(boundary)
            && input[i + path.len()..].chars().next().is_none_or(boundary)
    })
}

fn user_images(
    turn: &str,
    id: &str,
    native: &Value,
    model: &[Value],
    record: Record,
) -> Vec<(Key, Location)> {
    let Some(content) = native["content"].as_array() else {
        return vec![];
    };
    let mut paths = HashMap::new();
    for path in content
        .iter()
        .filter(|b| b["type"] == "local_image")
        .filter_map(|b| b["path"].as_str())
    {
        *paths.entry(path).or_insert(0) += 1;
    }
    let mut text = Vec::new();
    let mut result = Vec::new();
    let mut i = 0;
    while i < model.len() {
        let block = &model[i];
        if block["type"] == "input_text"
            && let Some(line) = block["text"].as_str()
        {
            if let Some((index, path)) = line
                .strip_prefix("<image name=[Image #")
                .and_then(|s| s.split_once("] path=\""))
                && !index.is_empty()
                && index.bytes().all(|b| b.is_ascii_digit())
                && let Some(path) = path.strip_suffix("\">")
                && paths.get(path) == Some(&1)
                && let Some([image, end]) = model.get(i + 1..i + 3)
                && image["type"] == "input_image"
                && end["type"] == "input_text"
                && end["text"] == "</image>"
            {
                if let Some(data) = image["image_url"].as_str() {
                    result.push((
                        (turn.into(), id.into(), path.into()),
                        Location::new(record, "content", i + 1, data),
                    ));
                }
                i += 3;
                continue;
            }
            text.push(line);
        }
        i += 1;
    }
    let original_text = content
        .iter()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str());
    if original_text.eq(text) {
        result
    } else {
        vec![]
    }
}

fn inline_image(data: &str) -> Option<(&str, Vec<u8>)> {
    let (mime, data) = data.strip_prefix("data:")?.split_once(";base64,")?;
    let bytes = STANDARD.decode(data).ok()?;
    let valid = match mime {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        _ => false,
    };
    valid.then_some((mime, bytes))
}
