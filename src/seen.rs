//! Persistent per-chat log of emitted message IDs so restarts and re-linking never
//! emit the same message twice.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

/// Maximum message IDs remembered per chat in the persisted log.
const MAX_IDS_PER_CHAT: usize = 20_000;
/// Filename inside the plugin state directory.
pub const EMITTED_LOG_FILENAME: &str = "emitted_messages.json";
/// Filename tracking chats already queried via on-demand PDO history sync.
pub const ON_DEMAND_LOG_FILENAME: &str = "history_on_demand.json";

#[derive(Debug, Default)]
struct ChatIds {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl ChatIds {
    fn from_vec(ids: Vec<String>) -> Self {
        let mut entry = Self::default();
        for id in ids {
            entry.insert(id);
        }
        entry
    }

    fn insert(&mut self, id: String) -> bool {
        if self.set.contains(&id) {
            return false;
        }
        if self.order.len() >= MAX_IDS_PER_CHAT
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.set.insert(id.clone());
        self.order.push_back(id);
        true
    }

    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }

    fn to_vec(&self) -> Vec<String> {
        self.order.iter().cloned().collect()
    }
}

/// Tracks emitted message IDs per chat, optionally backed by `<state_dir>/emitted_messages.json`.
#[derive(Debug, Default)]
pub struct EmittedLog {
    path: Option<PathBuf>,
    chats: BTreeMap<String, ChatIds>,
    dirty: bool,
}

impl EmittedLog {
    /// Creates an in-memory log (used in tests and when no state directory is configured).
    #[must_use]
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Loads `<state_dir>/emitted_messages.json` if present; starts empty when missing or corrupt.
    #[must_use]
    pub fn load_from_dir(state_dir: &Path) -> Self {
        Self::load_at(state_dir.join(EMITTED_LOG_FILENAME))
    }

    /// Loads an emitted log from `path`.
    #[must_use]
    pub fn load_at(path: PathBuf) -> Self {
        let chats = match fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<BTreeMap<String, Vec<String>>>(&raw) {
                Ok(map) => map
                    .into_iter()
                    .map(|(chat, ids)| (chat, ChatIds::from_vec(ids)))
                    .collect(),
                Err(err) => {
                    eprintln!(
                        "whatsapp: ignoring corrupt emitted message log '{}': {err}",
                        path.display()
                    );
                    BTreeMap::new()
                }
            },
            Err(_) => BTreeMap::new(),
        };
        Self {
            path: Some(path),
            chats,
            dirty: false,
        }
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
        let inserted = self
            .chats
            .entry(chat.to_owned())
            .or_default()
            .insert(msg_id.to_owned());
        if inserted {
            self.dirty = true;
        }
        inserted
    }

    /// Atomically persists pending changes to disk when a backing path is set.
    pub fn flush(&mut self) -> Result<(), String> {
        if !self.dirty {
            return Ok(());
        }
        let Some(ref path) = self.path else {
            self.dirty = false;
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "failed to create emitted log directory '{}': {e}",
                    parent.display()
                )
            })?;
        }
        let snapshot: BTreeMap<&str, Vec<String>> = self
            .chats
            .iter()
            .map(|(chat, entry)| (chat.as_str(), entry.to_vec()))
            .collect();
        write_json_atomic(path, &snapshot)?;
        self.dirty = false;
        Ok(())
    }
}

/// Persists the set of chats already queried via on-demand history sync (`fetch_message_history`)
/// so the plugin asks the phone at most once per chat across restarts.
#[derive(Debug, Default)]
pub struct OnDemandLog {
    path: Option<PathBuf>,
    requested: BTreeSet<String>,
    dirty: bool,
}

impl OnDemandLog {
    /// Creates an in-memory log (for tests and when no state directory is configured).
    #[must_use]
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Loads `<state_dir>/history_on_demand.json` if present.
    #[must_use]
    pub fn load_from_dir(state_dir: &Path) -> Self {
        let path = state_dir.join(ON_DEMAND_LOG_FILENAME);
        let requested = fs::read_to_string(&path)
            .ok()
            .and_then(|raw| serde_json::from_str::<BTreeSet<String>>(&raw).ok())
            .unwrap_or_default();
        Self {
            path: Some(path),
            requested,
            dirty: false,
        }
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
            self.dirty = true;
        }
        inserted
    }

    /// Atomically persists pending changes to disk when a backing path is set.
    pub fn flush(&mut self) -> Result<(), String> {
        if !self.dirty {
            return Ok(());
        }
        if let Some(ref path) = self.path {
            write_json_atomic(path, &self.requested)?;
        }
        self.dirty = false;
        Ok(())
    }
}

fn write_json_atomic<T: serde::Serialize>(path: &Path, value: &T) -> Result<(), String> {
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
    let bytes =
        serde_json::to_vec(value).map_err(|e| format!("failed to serialize state log: {e}"))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, bytes)
        .map_err(|e| format!("failed to write temp state log '{}': {e}", tmp.display()))?;
    fs::rename(&tmp, path)
        .map_err(|e| format!("failed to commit state log '{}': {e}", path.display()))?;
    Ok(())
}
