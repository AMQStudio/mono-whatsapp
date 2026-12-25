//! What the owner calls people in the address book of WhatsApp. WhatsApp tells it once, so it is
//! kept beside the session.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use whatsapp_rust::Jid;
use whatsapp_rust::types::events::ContactUpdate;

use crate::types::bare_jid_string;

const FILE: &str = "contacts.json";

/// The name of one person.
#[derive(Debug, Clone)]
pub struct ContactName {
    /// The account, then its other id when WhatsApp gives one.
    pub jids: Vec<Jid>,
    pub name: String,
    pub at_ms: u64,
}

impl ContactName {
    /// `None` when the address book has no name for the person.
    #[must_use]
    pub fn of(update: &ContactUpdate) -> Option<Self> {
        let said = &update.action;
        let name = [&said.full_name, &said.first_name]
            .into_iter()
            .flatten()
            .map(|name| name.trim())
            .find(|name| !name.is_empty())?;
        let others = [&said.pn_jid, &said.lid_jid].into_iter().flatten();
        let mut jids = vec![update.jid.to_non_ad()];
        for other in others.filter_map(|jid| jid.parse::<Jid>().ok()) {
            if !jids.contains(&other) {
                jids.push(other);
            }
        }
        Some(Self {
            jids,
            name: name.to_owned(),
            at_ms: u64::try_from(update.timestamp.timestamp_millis()).unwrap_or(0),
        })
    }
}

/// Every known name by account.
#[derive(Debug, Default)]
pub struct Contacts {
    names: BTreeMap<String, String>,
    file: Option<PathBuf>,
}

impl Contacts {
    #[must_use]
    pub fn load_from_dir(dir: &Path) -> Self {
        let file = dir.join(FILE);
        let names = std::fs::read(&file)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        Self {
            names,
            file: Some(file),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    #[must_use]
    pub fn name_of(&self, jid: &Jid) -> Option<&str> {
        self.names.get(&bare_jid_string(jid)).map(String::as_str)
    }

    pub fn learn(&mut self, contact: &ContactName) {
        for jid in &contact.jids {
            self.names
                .insert(bare_jid_string(jid), contact.name.clone());
        }
    }

    /// Writes the names to disk.
    pub fn save(&self) {
        let Some(file) = &self.file else { return };
        let next = file.with_extension("json.tmp");
        let written = serde_json::to_vec(&self.names)
            .map_err(std::io::Error::other)
            .and_then(|bytes| std::fs::write(&next, bytes))
            .and_then(|()| std::fs::rename(&next, file));
        if let Err(err) = written {
            eprintln!("whatsapp: the names of contacts were not kept: {err}");
        }
    }
}
