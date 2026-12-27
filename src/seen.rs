//! Persistent append-only per-chat logs in the plugin state directory so restarts and
//! re-linking never emit the same message twice or re-request PDO history for a chat.
//!
//! Each `flush()` appends only newly recorded entries (`O(1)` per message). Files are
//! compacted once on load when duplicates or evicted entries exceed the in-memory set.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};

use monoharness_body_sdk::PerceptEmitParams;
use serde::{Deserialize, Serialize};

/// Maximum message IDs remembered per chat in the in-memory set and compacted log.
const MAX_IDS_PER_CHAT: usize = 20_000;
/// Filename inside the plugin state directory for emitted message IDs.
pub const EMITTED_LOG_FILENAME: &str = "emitted_messages.jsonl";
/// Filename of the messages the gateway has not taken yet.
pub const UNHEARD_LOG_FILENAME: &str = "unheard_messages.jsonl";
/// Filename tracking chats already queried via on-demand PDO history sync.
pub const ON_DEMAND_LOG_FILENAME: &str = "history_on_demand.jsonl";

#[derive(Debug, Serialize, Deserialize)]
struct EmittedLine<'a> {
    c: &'a str,
    id: &'a str,
}

#[derive(Debug, Deserialize)]
struct OwnedEmittedLine {
    c: String,
    id: String,
}

#[derive(Debug, Default)]
struct ChatIds {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl ChatIds {
    fn insert(&mut self, id: String) -> (bool, bool) {
        if self.set.contains(&id) {
            return (false, false);
        }
        let mut evicted = false;
        if self.order.len() >= MAX_IDS_PER_CHAT
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
            evicted = true;
        }
        self.set.insert(id.clone());
        self.order.push_back(id);
        (true, evicted)
    }

    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }
}

/// Tracks emitted message IDs per chat using an append-only JSONL file
/// (`<state_dir>/emitted_messages.jsonl`), compacted once at startup when needed.
#[derive(Debug, Default)]
pub struct EmittedLog {
    path: Option<PathBuf>,
    chats: BTreeMap<String, ChatIds>,
    pending: Vec<(String, String)>,
    bytes_written: u64,
}

impl EmittedLog {
    /// Creates an in-memory log (used in tests and when no state directory is configured).
    #[must_use]
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Loads `<state_dir>/emitted_messages.jsonl` if present, compacting once when needed.
    #[must_use]
    pub fn load_from_dir(state_dir: &Path) -> Self {
        Self::load_at(state_dir.join(EMITTED_LOG_FILENAME))
    }

    /// Loads an emitted log from `path`, skipping corrupt lines and compacting once on startup
    /// if the file contained duplicates, corrupt lines, or evicted entries.
    #[must_use]
    pub fn load_at(path: PathBuf) -> Self {
        let mut log = Self {
            path: Some(path.clone()),
            chats: BTreeMap::new(),
            pending: Vec::new(),
            bytes_written: 0,
        };
        let Ok(file) = fs::File::open(&path) else {
            return log;
        };
        let mut needs_compact = false;
        for line in BufReader::new(file).lines() {
            let Ok(raw) = line else {
                needs_compact = true;
                continue;
            };
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<OwnedEmittedLine>(trimmed) {
                Ok(entry) if !entry.id.is_empty() => {
                    let (inserted, evicted) =
                        log.chats.entry(entry.c).or_default().insert(entry.id);
                    if !inserted || evicted {
                        needs_compact = true;
                    }
                }
                Ok(_) => {
                    needs_compact = true;
                }
                Err(err) => {
                    eprintln!(
                        "whatsapp: skipping corrupt line in '{}': {err}",
                        path.display()
                    );
                    needs_compact = true;
                }
            }
        }
        if needs_compact && let Err(err) = log.compact() {
            eprintln!("whatsapp: failed to compact '{}': {err}", path.display());
        }
        log
    }

    /// Returns `true` if `msg_id` has already been emitted for `chat`.
    #[must_use]
    pub fn contains(&self, chat: &str, msg_id: &str) -> bool {
        self.chats
            .get(chat)
            .is_some_and(|entry| entry.contains(msg_id))
    }

    /// Records `msg_id` for `chat`. Returns `true` if newly inserted.
    pub fn record(&mut self, chat: &str, msg_id: &str) -> bool {
        if msg_id.is_empty() {
            return false;
        }
        let (inserted, _) = self
            .chats
            .entry(chat.to_owned())
            .or_default()
            .insert(msg_id.to_owned());
        if inserted {
            self.pending.push((chat.to_owned(), msg_id.to_owned()));
        }
        inserted
    }

    /// Total bytes written by `flush()` calls on this handle (excluding startup compaction).
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Appends only newly recorded entries to the backing JSONL file.
    pub fn flush(&mut self) -> Result<(), String> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let Some(ref path) = self.path else {
            self.pending.clear();
            return Ok(());
        };
        let mut buf = Vec::with_capacity(self.pending.len() * 48);
        for (chat, id) in &self.pending {
            let line = EmittedLine { c: chat, id };
            serde_json::to_writer(&mut buf, &line)
                .map_err(|e| format!("failed to serialize emitted entry: {e}"))?;
            buf.push(b'\n');
        }
        append_bytes(path, &buf)?;
        self.bytes_written = self.bytes_written.saturating_add(buf.len() as u64);
        self.pending.clear();
        Ok(())
    }

    /// Atomically rewrites the log with only the deduplicated, bounded in-memory entries.
    pub fn compact(&mut self) -> Result<(), String> {
        let Some(ref path) = self.path else {
            return Ok(());
        };
        let mut buf = Vec::new();
        for (chat, entry) in &self.chats {
            for id in &entry.order {
                let line = EmittedLine { c: chat, id };
                serde_json::to_writer(&mut buf, &line)
                    .map_err(|e| format!("failed to serialize emitted entry: {e}"))?;
                buf.push(b'\n');
            }
        }
        write_atomic(path, &buf)
    }
}

/// Persists the set of chats already queried via on-demand history sync (`fetch_message_history`)
/// using an append-only JSONL file (`<state_dir>/history_on_demand.jsonl`), compacted on load.
#[derive(Debug, Default)]
pub struct OnDemandLog {
    path: Option<PathBuf>,
    requested: BTreeSet<String>,
    pending: Vec<String>,
    bytes_written: u64,
}

impl OnDemandLog {
    /// Creates an in-memory log (for tests and when no state directory is configured).
    #[must_use]
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Loads `<state_dir>/history_on_demand.jsonl` if present, compacting once when needed.
    #[must_use]
    pub fn load_from_dir(state_dir: &Path) -> Self {
        let path = state_dir.join(ON_DEMAND_LOG_FILENAME);
        let mut log = Self {
            path: Some(path.clone()),
            requested: BTreeSet::new(),
            pending: Vec::new(),
            bytes_written: 0,
        };
        let Ok(file) = fs::File::open(&path) else {
            return log;
        };
        let mut needs_compact = false;
        for line in BufReader::new(file).lines() {
            let Ok(raw) = line else {
                needs_compact = true;
                continue;
            };
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<String>(trimmed) {
                Ok(chat) if !chat.is_empty() => {
                    if !log.requested.insert(chat) {
                        needs_compact = true;
                    }
                }
                Ok(_) => {
                    needs_compact = true;
                }
                Err(err) => {
                    eprintln!(
                        "whatsapp: skipping corrupt line in '{}': {err}",
                        path.display()
                    );
                    needs_compact = true;
                }
            }
        }
        if needs_compact && let Err(err) = log.compact() {
            eprintln!("whatsapp: failed to compact '{}': {err}", path.display());
        }
        log
    }

    /// Returns `true` if on-demand history was already requested for `chat`.
    #[must_use]
    pub fn contains(&self, chat: &str) -> bool {
        self.requested.contains(chat)
    }

    /// Marks `chat` as having been queried via on-demand history sync.
    pub fn record(&mut self, chat: &str) -> bool {
        let inserted = self.requested.insert(chat.to_owned());
        if inserted {
            self.pending.push(chat.to_owned());
        }
        inserted
    }

    /// Total bytes written by `flush()` calls on this handle (excluding startup compaction).
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Appends only newly recorded chats to the backing JSONL file.
    pub fn flush(&mut self) -> Result<(), String> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let Some(ref path) = self.path else {
            self.pending.clear();
            return Ok(());
        };
        let mut buf = Vec::with_capacity(self.pending.len() * 32);
        for chat in &self.pending {
            serde_json::to_writer(&mut buf, chat)
                .map_err(|e| format!("failed to serialize on-demand entry: {e}"))?;
            buf.push(b'\n');
        }
        append_bytes(path, &buf)?;
        self.bytes_written = self.bytes_written.saturating_add(buf.len() as u64);
        self.pending.clear();
        Ok(())
    }

    /// Atomically rewrites the log with only deduplicated chat IDs.
    pub fn compact(&mut self) -> Result<(), String> {
        let Some(ref path) = self.path else {
            return Ok(());
        };
        let mut buf = Vec::new();
        for chat in &self.requested {
            serde_json::to_writer(&mut buf, chat)
                .map_err(|e| format!("failed to serialize on-demand entry: {e}"))?;
            buf.push(b'\n');
        }
        write_atomic(path, &buf)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum UnheardLine {
    Waits {
        n: u64,
        percept: Box<PerceptEmitParams>,
    },
    Heard {
        heard: u64,
    },
}

/// Messages that WhatsApp counts as delivered and the gateway has not taken yet
/// (`<state_dir>/unheard_messages.jsonl`). WhatsApp sends none of them again.
#[derive(Debug, Default)]
pub struct UnheardLog {
    path: Option<PathBuf>,
    waiting: BTreeMap<u64, PerceptEmitParams>,
    next: u64,
}

impl UnheardLog {
    /// Loads `<state_dir>/unheard_messages.jsonl` if present and drops what was heard from it.
    #[must_use]
    pub fn load_from_dir(state_dir: &Path) -> Self {
        let path = state_dir.join(UNHEARD_LOG_FILENAME);
        let mut log = Self {
            path: Some(path.clone()),
            ..Self::default()
        };
        let Ok(file) = fs::File::open(&path) else {
            return log;
        };
        for raw in BufReader::new(file).lines().map_while(Result::ok) {
            match serde_json::from_str(&raw) {
                Ok(UnheardLine::Waits { n, percept }) => {
                    log.waiting.insert(n, *percept);
                    log.next = log.next.max(n + 1);
                }
                Ok(UnheardLine::Heard { heard }) => {
                    log.waiting.remove(&heard);
                }
                Err(err) => {
                    eprintln!(
                        "whatsapp: skipping corrupt line in '{}': {err}",
                        path.display()
                    );
                }
            }
        }
        if let Err(err) = log.compact() {
            eprintln!("whatsapp: failed to compact '{}': {err}", path.display());
        }
        log
    }

    /// Keeps `percept` until [`Self::heard`] is called with the number returned.
    pub fn add(&mut self, percept: &PerceptEmitParams) -> u64 {
        let n = self.next;
        self.next += 1;
        self.waiting.insert(n, percept.clone());
        self.append(&UnheardLine::Waits {
            n,
            percept: Box::new(percept.clone()),
        });
        n
    }

    /// The gateway has taken message `n`.
    pub fn heard(&mut self, n: u64) {
        if self.waiting.remove(&n).is_none() {
            return;
        }
        // Mostly nothing waits: the file starts anew instead of growing.
        if self.waiting.is_empty() {
            if let Err(err) = self.compact() {
                eprintln!("whatsapp: {err}");
            }
        } else {
            self.append(&UnheardLine::Heard { heard: n });
        }
    }

    /// What still waits, oldest first.
    #[must_use]
    pub fn waiting(&self) -> Vec<(u64, PerceptEmitParams)> {
        self.waiting.iter().map(|(n, p)| (*n, p.clone())).collect()
    }

    fn append(&self, line: &UnheardLine) {
        let Some(path) = &self.path else { return };
        let kept = serde_json::to_vec(line)
            .map_err(|e| format!("failed to serialize an unheard message: {e}"))
            .and_then(|mut bytes| {
                bytes.push(b'\n');
                append_bytes(path, &bytes)
            });
        if let Err(err) = kept {
            eprintln!("whatsapp: {err}");
        }
    }

    fn compact(&self) -> Result<(), String> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let mut buf = Vec::new();
        for (n, percept) in &self.waiting {
            let line = UnheardLine::Waits {
                n: *n,
                percept: Box::new(percept.clone()),
            };
            serde_json::to_writer(&mut buf, &line)
                .map_err(|e| format!("failed to serialize an unheard message: {e}"))?;
            buf.push(b'\n');
        }
        write_atomic(path, &buf)
    }
}

fn ensure_parent(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|e| {
            format!(
                "failed to create state log directory '{}': {e}",
                parent.display()
            )
        })?;
    }
    Ok(())
}

fn append_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    ensure_parent(path)?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("failed to open state log '{}': {e}", path.display()))?;
    file.write_all(bytes)
        .map_err(|e| format!("failed to append to state log '{}': {e}", path.display()))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    ensure_parent(path)?;
    let tmp = path.with_extension("jsonl.tmp");
    fs::write(&tmp, bytes)
        .map_err(|e| format!("failed to write temp state log '{}': {e}", tmp.display()))?;
    fs::rename(&tmp, path)
        .map_err(|e| format!("failed to commit state log '{}': {e}", path.display()))
}
