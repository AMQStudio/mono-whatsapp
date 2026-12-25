//! Inbound WhatsApp event translation, history/pre-boot filtering, self-echo
//! suppression, group audience caching, poll vote decryption, and attachment staging.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use monoharness_body_kit::EchoRegistry;
use monoharness_body_sdk::{
    ActionId, ActorId, ApprovalResolveParams, AttachmentHandle, Audience, BlobPutResult, ChannelId,
    CorrelationId, HAct, ModalitySlot, OpaquePayload, OriginActor, PerceptEmitParams, Taint, Time,
    Waist2Headers, sha256_hex,
};
use serde_json::{Value, json};
use whatsapp_rust::Jid;
use whatsapp_rust::wacore::poll::{
    PollVoteAddressing, PollVoteCiphertext, compute_option_hash, decrypt_poll_vote_with_fallback,
};
use whatsapp_rust::wacore::proto_helpers::MessageExt as _;
use whatsapp_rust::wacore::types::events::{InboundMessage, LazyHistorySync};
use whatsapp_rust::wacore::types::message::{MessageInfo, MessageSource};
use whatsapp_rust::wacore_binary::JidExt as _;
use whatsapp_rust::waproto::whatsapp as wa;

use crate::config::{DEFAULT_HISTORY_DAYS, DEFAULT_HISTORY_ENABLED, OFFLINE_HISTORY_THRESHOLD_MS};
use crate::contacts::{ContactName, Contacts};
use crate::files::Files;
use crate::seen::EmittedLog;
use crate::transport::{ChannelMessage, GroupSummary, WhatsAppTransport};
use crate::types::{
    INLINE_ATTACHMENT_CAP_BYTES, PRE_BOOT_GRACE_MS, bare_jid_string, chat_kind_for_jid,
    is_status_broadcast, jid_to_actor, jid_to_place, parse_user_jid,
};

/// Stages large outbound-to-Gateway media payloads (`> 256 KiB`) via `blob/put`.
pub trait BlobStager {
    fn stage_blob(
        &mut self,
        bytes: &[u8],
        content_type: Option<&str>,
        scope_id: Option<&str>,
    ) -> Result<BlobPutResult, String>;
}

/// Default in-memory [`BlobStager`] used in unit tests and offline mode.
#[derive(Debug, Default)]
pub struct MemoryBlobStager {
    pub blobs: HashMap<String, Vec<u8>>,
}

impl BlobStager for MemoryBlobStager {
    fn stage_blob(
        &mut self,
        bytes: &[u8],
        _content_type: Option<&str>,
        _scope_id: Option<&str>,
    ) -> Result<BlobPutResult, String> {
        let digest = sha256_hex(bytes);
        let blob_ref = format!("blob://sha256/{digest}");
        self.blobs.insert(blob_ref.clone(), bytes.to_vec());
        Ok(BlobPutResult {
            blob_ref,
            sha256: digest,
            expires_at_ms: Time::from_millis(60_000),
        })
    }
}

/// Per-group participant cache ensuring non-empty `audience` on every group percept.
#[derive(Debug, Default, Clone)]
pub struct GroupAudienceCache {
    groups: HashMap<String, BTreeSet<ActorId>>,
}

impl GroupAudienceCache {
    /// Seeds or replaces cached participants for `group_jid`.
    pub fn seed(&mut self, group_jid: &Jid, participants: impl IntoIterator<Item = Jid>) {
        let key = bare_jid_string(group_jid);
        let entry = self.groups.entry(key).or_default();
        for p in participants {
            entry.insert(jid_to_actor(&p));
        }
    }

    /// Resolves non-empty [`Audience`] for `group_jid`, querying `transport` on cache miss
    /// and always including `sender_actor`.
    pub fn resolve(
        &mut self,
        group_jid: &Jid,
        sender_actor: &ActorId,
        transport: &mut dyn WhatsAppTransport,
    ) -> Audience {
        let key = bare_jid_string(group_jid);
        if !self.groups.contains_key(&key)
            && let Ok(participants) = transport.get_group_participants(group_jid)
        {
            let stable: Vec<Jid> = participants
                .into_iter()
                .map(|p| {
                    if p.is_lid() {
                        transport.phone_for_lid(&p).unwrap_or(p)
                    } else {
                        p
                    }
                })
                .collect();
            self.seed(group_jid, stable);
        }
        let set = self.groups.entry(key).or_default();
        set.insert(sender_actor.clone());
        Audience::new(set.iter().cloned())
    }
}

/// Cached poll metadata for decrypting incoming `poll_update_message` votes.
#[derive(Debug, Clone)]
pub struct CachedPoll {
    pub question: String,
    pub options: Vec<String>,
    pub creator_jid: Option<Jid>,
    pub message_secret: Vec<u8>,
}

/// Bounded map of `poll_msg_id -> CachedPoll`.
#[derive(Debug, Default, Clone)]
pub struct PollSecretCache {
    polls: HashMap<String, CachedPoll>,
}

impl PollSecretCache {
    /// Registers a poll's `message_secret` and option names for vote decryption.
    pub fn insert(&mut self, poll_msg_id: impl Into<String>, poll: CachedPoll) {
        self.polls.insert(poll_msg_id.into(), poll);
    }

    /// Looks up cached poll metadata by `poll_msg_id`.
    #[must_use]
    pub fn get(&self, poll_msg_id: &str) -> Option<&CachedPoll> {
        self.polls.get(poll_msg_id)
    }
}

/// Default maximum number of pending `approval.prompt` message bindings retained in memory.
pub const DEFAULT_MAX_PENDING_APPROVALS: usize = 1_024;

/// Bound approval metadata associated with a sent WhatsApp `approval.prompt` message ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingApprovalBinding {
    pub action_id: String,
    pub h_act: String,
    pub state_epoch: u64,
    pub approve_emojis: Vec<String>,
    pub deny_emojis: Vec<String>,
    pub expires_at_ms: u64,
}

/// Bounded FIFO map from WhatsApp `prompt_message_id` to [`PendingApprovalBinding`].
///
/// Bindings are kept non-destructively across reactions so a non-owner reaction does not
/// consume the prompt before the owner reacts; Gateway/Valve enforces single settlement.
#[derive(Debug, Clone)]
pub struct PendingApprovalPromptMap {
    capacity: usize,
    order: VecDeque<String>,
    bindings: HashMap<String, PendingApprovalBinding>,
}

impl Default for PendingApprovalPromptMap {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_PENDING_APPROVALS)
    }
}

impl PendingApprovalPromptMap {
    /// Creates a bounded [`PendingApprovalPromptMap`] retaining at most `capacity` entries.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            bindings: HashMap::new(),
        }
    }

    /// Binds `message_id` to `binding`, evicting the oldest entry if `capacity` is reached.
    pub fn insert(&mut self, message_id: impl Into<String>, binding: PendingApprovalBinding) {
        if self.capacity == 0 {
            return;
        }
        let message_id = message_id.into();
        if let Some(existing) = self.bindings.get_mut(&message_id) {
            *existing = binding;
            return;
        }
        while self.bindings.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.bindings.remove(&oldest);
            } else {
                break;
            }
        }
        self.order.push_back(message_id.clone());
        self.bindings.insert(message_id, binding);
    }

    /// Looks up the [`PendingApprovalBinding`] for a WhatsApp `message_id`.
    #[must_use]
    pub fn get(&self, message_id: &str) -> Option<&PendingApprovalBinding> {
        self.bindings.get(message_id)
    }

    /// Returns the number of tracked approval prompt bindings.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    /// Returns `true` when no approval prompts are currently tracked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }
}

/// Outbound Waist-2 frame produced from an inbound WhatsApp message.
#[derive(Debug, Clone, PartialEq)]
pub enum InboundAction {
    PerceptEmit(Box<PerceptEmitParams>),
    ApprovalResolve(Box<ApprovalResolveParams>),
}

/// Oldest message seen for a chat inside a history sync batch (anchor for PDO on-demand fetch).
#[derive(Debug, Clone)]
pub struct OldestChatMessage {
    pub chat_jid: Jid,
    pub msg_id: String,
    pub from_me: bool,
    pub timestamp_ms: i64,
}

/// Result of translating one [`LazyHistorySync`] chunk.
#[derive(Debug, Default)]
pub struct HistorySyncBatch {
    /// `(chat_key, msg_id, percept)` items ordered oldest-first per chat.
    pub percepts: Vec<(String, String, PerceptEmitParams)>,
    /// Oldest message per conversation seen in this chunk.
    pub oldest_per_chat: Vec<OldestChatMessage>,
}

/// Translates live, offline, history-sync, and channel WhatsApp messages into Waist-2
/// `percept/emit` or `approval/resolve` payloads.
#[derive(Debug)]
pub struct InboundTranslator {
    boot_timestamp_ms: u64,
    grace_ms: u64,
    history_enabled: bool,
    history_days: u32,
    read_only: bool,
    group_titles: HashMap<String, Option<String>>,
    /// `chat_jid -> (is_announcement, own_is_admin)`.
    group_announcements: HashMap<String, (bool, bool)>,
    channel_titles: HashMap<String, Option<String>>,
    pushnames: HashMap<String, String>,
    pub contacts: Contacts,
    pub files: Files,
    pub group_audience: GroupAudienceCache,
    pub poll_secrets: PollSecretCache,
    /// LIDs already reported once as having no known phone number.
    unmapped_lids_logged: HashSet<String>,
}

/// Writes `name` for the mention `@<account>`, but not where that is the beginning of a longer number.
fn name_mention(text: &str, account: &str, name: &str) -> String {
    let mention = format!("@{account}");
    let mut parts = text.split(&mention);
    let mut out = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        if part.starts_with(|c: char| c.is_ascii_digit()) {
            out.push_str(&mention);
        } else {
            out.push('@');
            out.push_str(name);
        }
        out.push_str(part);
    }
    out
}

/// What somebody said at `place`, without anything that only some messages have.
fn percept_of(
    idempotency_key: impl Into<String>,
    actor: ActorId,
    place: monoharness_body_sdk::PlaceId,
    audience: Audience,
    at_ms: u64,
    payload: Vec<u8>,
) -> PerceptEmitParams {
    let length = payload.len() as u64;
    PerceptEmitParams {
        headers: Waist2Headers::new(idempotency_key),
        actor: actor.clone(),
        origin_actor: Some(OriginActor::new(actor)),
        channel: Some(ChannelId::new(place.as_str())),
        place,
        audience: Some(audience),
        timestamp_ms: Time::from_millis(at_ms),
        payload: OpaquePayload::from_bytes(payload),
        taint: Taint::Untrusted,
        addressees: Vec::new(),
        named: Vec::new(),
        orient: Vec::new(),
        reply_to: None,
        correlation_id: None,
        delta_obs: None,
        channel_prediction: None,
        length: Some(length),
        negative_flag: None,
        repair: None,
        continued_attention: None,
        f_modal: None,
        embeddings: Vec::new(),
        attachments: Vec::new(),
        dialogue_act_gap: None,
        peer_expertise_margin: None,
    }
}

impl InboundTranslator {
    /// Creates an [`InboundTranslator`] anchored at `boot_timestamp_ms` with [`PRE_BOOT_GRACE_MS`].
    #[must_use]
    pub fn new(boot_timestamp_ms: u64) -> Self {
        Self {
            boot_timestamp_ms,
            grace_ms: PRE_BOOT_GRACE_MS,
            history_enabled: DEFAULT_HISTORY_ENABLED,
            history_days: DEFAULT_HISTORY_DAYS,
            read_only: false,
            group_titles: HashMap::new(),
            group_announcements: HashMap::new(),
            channel_titles: HashMap::new(),
            pushnames: HashMap::new(),
            contacts: Contacts::default(),
            files: Files::default(),
            group_audience: GroupAudienceCache::default(),
            poll_secrets: PollSecretCache::default(),
            unmapped_lids_logged: HashSet::new(),
        }
    }

    /// Resolves `jid` to its stable phone-number JID when WhatsApp addressed it by LID.
    ///
    /// Order: the message's alternate JID (when it is a phone-number JID), then the
    /// client's LID-to-phone mapping, else the LID itself with one info line per LID.
    fn stable_jid(
        &mut self,
        jid: &Jid,
        alt: Option<&Jid>,
        transport: &mut dyn WhatsAppTransport,
    ) -> Jid {
        if !jid.is_lid() {
            return jid.to_non_ad();
        }
        if let Some(alt) = alt
            && alt.is_pn()
        {
            return alt.to_non_ad();
        }
        if let Some(pn) = transport.phone_for_lid(jid)
            && pn.is_pn()
        {
            return pn.to_non_ad();
        }
        let lid = bare_jid_string(jid);
        if self.unmapped_lids_logged.insert(lid.clone()) {
            eprintln!(
                "whatsapp: no phone number known for {lid}; using the LID account (link it to the owner to restore identity)"
            );
        }
        jid.to_non_ad()
    }

    /// Overrides the clock-skew grace window (useful in deterministic tests).
    #[must_use]
    pub const fn with_grace_ms(mut self, grace_ms: u64) -> Self {
        self.grace_ms = grace_ms;
        self
    }

    /// Configures history retention (`enabled = false` switches history off; `days = 0` keeps all).
    #[must_use]
    pub const fn with_history(mut self, enabled: bool, days: u32) -> Self {
        self.history_enabled = enabled;
        self.history_days = days;
        self
    }

    /// Addresses no message to the assistant: it is only to be read.
    #[must_use]
    pub const fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Seeds a known group title.
    pub fn set_group_title(&mut self, jid: &Jid, title: impl Into<String>) {
        let title = title.into();
        if !title.is_empty() {
            self.group_titles.insert(bare_jid_string(jid), Some(title));
        }
    }

    /// Records whether a group is an announcement group and whether the own number is an admin.
    pub fn set_group_announcement(&mut self, jid: &Jid, is_announcement: bool, own_is_admin: bool) {
        self.group_announcements
            .insert(bare_jid_string(jid), (is_announcement, own_is_admin));
    }

    /// Seeds a known channel (newsletter) title.
    pub fn set_channel_title(&mut self, jid: &Jid, title: impl Into<String>) {
        let title = title.into();
        if !title.is_empty() {
            self.channel_titles
                .insert(bare_jid_string(jid), Some(title));
        }
    }

    /// Seeds a known display/push name for a sender JID.
    pub fn set_pushname(&mut self, jid_or_id: &str, name: impl Into<String>) {
        let name = name.into();
        if !jid_or_id.is_empty() && !name.is_empty() {
            self.pushnames.insert(jid_or_id.to_owned(), name);
        }
    }

    /// A group where only admins write, and this account is none.
    fn only_admins_write(&self, chat: &Jid) -> bool {
        self.group_announcements
            .get(&bare_jid_string(chat))
            .is_some_and(|&(announcement, own_admin)| announcement && !own_admin)
    }

    /// Looks up a cached display/push name for `jid`.
    fn lookup_pushname(&self, jid: &Jid) -> Option<&str> {
        let bare = bare_jid_string(jid);
        self.pushnames
            .get(&bare)
            .or_else(|| self.pushnames.get(jid.user()))
            .map(String::as_str)
    }

    /// What a mention of `jid` reads like: a name, or else the phone number.
    fn name_in_text(&self, jid: &Jid) -> String {
        let name = self.contacts.name_of(jid);
        name.or_else(|| self.lookup_pushname(jid))
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| match jid.is_pn() {
                true => format!("+{}", jid.user()),
                false => jid.user().to_owned(),
            })
    }

    /// Returns `true` if `msg_timestamp_ms` predates `boot_timestamp_ms - grace_ms`.
    #[must_use]
    pub fn is_pre_boot(&self, msg_timestamp_ms: u64) -> bool {
        let cutoff = self.boot_timestamp_ms.saturating_sub(self.grace_ms);
        msg_timestamp_ms < cutoff
    }

    /// Returns the oldest timestamp (ms) kept by history settings (`Some(0)` = all, `None` = off).
    #[must_use]
    pub fn history_cutoff_ms(&self) -> Option<u64> {
        if !self.history_enabled {
            return None;
        }
        if self.history_days == 0 {
            return Some(0);
        }
        let window_ms = u64::from(self.history_days).saturating_mul(86_400_000);
        Some(self.boot_timestamp_ms.saturating_sub(window_ms))
    }

    /// Returns `true` when an offline non-owner message is recent enough (< 12h) to still
    /// expect an answer rather than being treated as history.
    #[must_use]
    fn is_recent_offline_customer(&self, msg_timestamp_ms: u64, is_from_me: bool) -> bool {
        if is_from_me {
            return false;
        }
        let threshold = self
            .boot_timestamp_ms
            .saturating_sub(OFFLINE_HISTORY_THRESHOLD_MS);
        msg_timestamp_ms >= threshold
    }

    /// Translates an [`InboundMessage`] to [`PerceptEmitParams`], returning `None` when the
    /// message must be dropped (self-echo, history outside limits, or unsupported control).
    pub fn translate_inbound(
        &mut self,
        inbound: &InboundMessage,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        blob_stager: &mut dyn BlobStager,
        idempotency_key: impl Into<String>,
    ) -> Option<PerceptEmitParams> {
        let empty_approvals = PendingApprovalPromptMap::new(0);
        match self.translate_inbound_action(
            inbound,
            transport,
            echo_registry,
            &empty_approvals,
            blob_stager,
            idempotency_key,
        )? {
            InboundAction::PerceptEmit(percept) => Some(*percept),
            InboundAction::ApprovalResolve(_) => None,
        }
    }

    /// Translates an [`InboundMessage`] to an [`InboundAction`] (`percept/emit` or
    /// `approval/resolve` when a `ReactionMessage` matches a pending `approval.prompt`).
    pub fn translate_inbound_action(
        &mut self,
        inbound: &InboundMessage,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        pending_approvals: &PendingApprovalPromptMap,
        blob_stager: &mut dyn BlobStager,
        idempotency_key: impl Into<String>,
    ) -> Option<InboundAction> {
        let ts_ms_i64 = inbound.info.timestamp.timestamp_millis();
        let msg_timestamp_ms = u64::try_from(ts_ms_i64).unwrap_or(0);
        let is_from_me = inbound.info.source.is_from_me;
        let is_history = if self.is_pre_boot(msg_timestamp_ms) {
            !self.is_recent_offline_customer(msg_timestamp_ms, is_from_me)
        } else {
            false
        };
        if is_history {
            let oldest_allowed = self.history_cutoff_ms()?;
            if msg_timestamp_ms < oldest_allowed {
                return None;
            }
        }
        self.translate_message_inner(
            inbound,
            msg_timestamp_ms,
            is_history,
            transport,
            echo_registry,
            pending_approvals,
            blob_stager,
            idempotency_key,
        )
    }

    /// Translates a [`LazyHistorySync`] chunk into history percepts ordered oldest-first per chat,
    /// recording emitted IDs immediately in `emitted_log`. Never downloads media for history.
    pub fn translate_history_sync(
        &mut self,
        sync: &LazyHistorySync,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        emitted_log: &mut EmittedLog,
        blob_stager: &mut dyn BlobStager,
        key_prefix: &str,
    ) -> Vec<PerceptEmitParams> {
        let batch = self.translate_history_sync_batch(
            sync,
            transport,
            echo_registry,
            emitted_log,
            blob_stager,
            key_prefix,
        );
        batch
            .percepts
            .into_iter()
            .map(|(chat_key, msg_id, percept)| {
                emitted_log.record(&chat_key, &msg_id);
                percept
            })
            .collect()
    }

    /// Translates a [`LazyHistorySync`] chunk without mutating `emitted_log`, so callers can
    /// emit one percept at a time and record each ID only after the Gateway acknowledges it.
    pub fn translate_history_sync_batch(
        &mut self,
        sync: &LazyHistorySync,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        emitted_log: &EmittedLog,
        blob_stager: &mut dyn BlobStager,
        key_prefix: &str,
    ) -> HistorySyncBatch {
        if sync.sync_type() == wa::history_sync::HistorySyncType::InitialStatusV3 as i32 {
            return HistorySyncBatch::default();
        }
        let Some(oldest_allowed) = self.history_cutoff_ms() else {
            return HistorySyncBatch::default();
        };

        struct PendingConv {
            chat_jid: Jid,
            messages: Vec<(u64, u64, wa::WebMessageInfo)>,
        }

        let mut stream = sync.stream();
        let mut conv = wa::Conversation::default();
        let mut pending_convs: Vec<PendingConv> = Vec::new();

        while stream.next_conversation_into(&mut conv).unwrap_or(false) {
            if conv.id.is_empty() {
                continue;
            }
            let Ok(parsed_chat) = conv.id.parse::<Jid>() else {
                continue;
            };
            let chat_jid = parsed_chat.to_non_ad();
            if is_status_broadcast(&chat_jid) {
                continue;
            }
            let title = conv
                .name
                .as_deref()
                .or(conv.display_name.as_deref())
                .filter(|s| !s.is_empty());
            if let Some(title) = title {
                if chat_jid.is_newsletter() {
                    self.set_channel_title(&chat_jid, title);
                } else if chat_jid.is_group() {
                    self.set_group_title(&chat_jid, title);
                } else {
                    self.set_pushname(&bare_jid_string(&chat_jid), title);
                }
            }
            if !chat_jid.is_group()
                && !chat_jid.is_newsletter()
                && let Some(pn_jid) = conv.pn_jid.as_deref().and_then(|s| s.parse::<Jid>().ok())
                && let Some(title) = title
            {
                self.set_pushname(&bare_jid_string(&pn_jid.to_non_ad()), title);
            }

            let mut entries: Vec<(u64, u64, wa::WebMessageInfo)> = Vec::new();
            for hmsg in conv.messages.drain(..) {
                let Some(wmi) = hmsg.message.into_option() else {
                    continue;
                };
                let ts_ms = wmi.message_timestamp.unwrap_or(0).saturating_mul(1_000);
                if ts_ms == 0 || ts_ms < oldest_allowed {
                    continue;
                }
                let order_id = hmsg.msg_order_id.unwrap_or(0);
                entries.push((ts_ms, order_id, wmi));
            }
            if entries.is_empty() {
                continue;
            }
            // Oldest first; no count cap.
            entries.sort_by(|a, b| {
                a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| {
                    let aid =
                        a.2.key
                            .as_option()
                            .and_then(|k| k.id.as_deref())
                            .unwrap_or("");
                    let bid =
                        b.2.key
                            .as_option()
                            .and_then(|k| k.id.as_deref())
                            .unwrap_or("");
                    aid.cmp(bid)
                })
            });
            pending_convs.push(PendingConv {
                chat_jid,
                messages: entries,
            });
        }

        if let Ok(remainder) = stream.remainder() {
            for p in remainder.pushnames {
                if let (Some(id), Some(name)) = (p.id.as_deref(), p.pushname.as_deref()) {
                    if let Ok(jid) = id.parse::<Jid>() {
                        self.set_pushname(&bare_jid_string(&jid.to_non_ad()), name);
                    } else {
                        self.set_pushname(id, name);
                    }
                }
            }
        }

        let empty_approvals = PendingApprovalPromptMap::new(0);
        let mut out = HistorySyncBatch::default();
        let mut seq: u64 = 0;

        for pc in pending_convs {
            let chat_key = bare_jid_string(&pc.chat_jid);
            if let Some((oldest_ts, _, oldest_wmi)) = pc.messages.first()
                && let Some(key) = oldest_wmi.key.as_option()
                && let Some(id) = key.id.as_deref().filter(|s| !s.is_empty())
            {
                out.oldest_per_chat.push(OldestChatMessage {
                    chat_jid: pc.chat_jid.clone(),
                    msg_id: id.to_owned(),
                    from_me: key.from_me.unwrap_or(false),
                    timestamp_ms: i64::try_from(*oldest_ts).unwrap_or(i64::MAX),
                });
            }
            let is_group = pc.chat_jid.is_group();
            let is_channel = pc.chat_jid.is_newsletter();
            for (ts_ms, _, wmi) in pc.messages {
                let Some(key) = wmi.key.as_option() else {
                    continue;
                };
                let Some(msg_id) = key.id.as_deref().filter(|s| !s.is_empty()) else {
                    continue;
                };
                let Some(msg) = wmi.message.as_option() else {
                    continue;
                };
                let from = wmi.participant.as_deref().or(key.participant.as_deref());
                (self.files).remember(msg_id, from.and_then(|jid| jid.parse().ok()), msg);
                if !emitted_log.contains(&chat_key, msg_id) {
                    let is_from_me = key.from_me.unwrap_or(false);
                    let sender_jid = if is_from_me {
                        transport.own_jid().unwrap_or_else(|| pc.chat_jid.clone())
                    } else if is_channel {
                        pc.chat_jid.clone()
                    } else if is_group {
                        wmi.participant
                            .as_deref()
                            .or(key.participant.as_deref())
                            .and_then(|s| s.parse::<Jid>().ok())
                            .map(|j| j.to_non_ad())
                            .unwrap_or_else(|| pc.chat_jid.clone())
                    } else {
                        pc.chat_jid.clone()
                    };
                    let push_name = wmi
                        .push_name
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .or_else(|| wmi.verified_biz_name.as_deref().filter(|s| !s.is_empty()))
                        .or_else(|| self.lookup_pushname(&sender_jid))
                        .unwrap_or("")
                        .to_owned();
                    let mut info = MessageInfo {
                        id: msg_id.to_owned(),
                        push_name,
                        is_offline: true,
                        ..Default::default()
                    };
                    info.source = MessageSource {
                        chat: pc.chat_jid.clone(),
                        sender: sender_jid,
                        is_from_me,
                        is_group,
                        ..Default::default()
                    };
                    if let Some(at) = whatsapp_rust::chrono::DateTime::from_timestamp_millis(
                        i64::try_from(ts_ms).unwrap_or(i64::MAX),
                    ) {
                        info.timestamp = at;
                    }
                    let inbound = InboundMessage::builder()
                        .message(Arc::new(msg.clone()))
                        .info(Arc::new(info))
                        .build();
                    seq = seq.saturating_add(1);
                    let idemp = format!("{key_prefix}-{seq}");
                    if let Some(InboundAction::PerceptEmit(percept)) = self.translate_message_inner(
                        &inbound,
                        ts_ms,
                        true,
                        transport,
                        echo_registry,
                        &empty_approvals,
                        blob_stager,
                        idemp,
                    ) {
                        out.percepts
                            .push((chat_key.clone(), msg_id.to_owned(), *percept));
                    }
                }

                // Emit reactions attached to historical messages as separate reaction percepts.
                for reaction in &wmi.reactions {
                    let Some(rkey) = reaction.key.as_option() else {
                        continue;
                    };
                    let emoji = reaction.text.as_deref().unwrap_or("");
                    let r_from_me = rkey.from_me.unwrap_or(false);
                    let r_sender = if r_from_me {
                        transport.own_jid().unwrap_or_else(|| pc.chat_jid.clone())
                    } else {
                        rkey.participant
                            .as_deref()
                            .and_then(|s| s.parse::<Jid>().ok())
                            .map(|j| j.to_non_ad())
                            .unwrap_or_else(|| pc.chat_jid.clone())
                    };
                    let r_id = rkey.id.as_deref().filter(|s| !s.is_empty()).map_or_else(
                        || format!("{msg_id}:react:{}", bare_jid_string(&r_sender)),
                        ToOwned::to_owned,
                    );
                    if emitted_log.contains(&chat_key, &r_id) {
                        continue;
                    }
                    let r_ts_ms = reaction
                        .sender_timestamp_ms
                        .and_then(|t| u64::try_from(t).ok())
                        .unwrap_or(ts_ms);
                    let react_msg = wa::Message {
                        reaction_message: Some(wa::message::ReactionMessage {
                            key: Some(wa::MessageKey {
                                remote_jid: Some(chat_key.clone()),
                                from_me: Some(key.from_me.unwrap_or(false)),
                                id: Some(msg_id.to_owned()),
                                participant: key.participant.clone(),
                            })
                            .into(),
                            text: Some(emoji.to_owned()),
                            sender_timestamp_ms: Some(i64::try_from(r_ts_ms).unwrap_or(0)),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    };
                    let push_name = self.lookup_pushname(&r_sender).unwrap_or("").to_owned();
                    let mut info = MessageInfo {
                        id: r_id.clone(),
                        push_name,
                        is_offline: true,
                        ..Default::default()
                    };
                    info.source = MessageSource {
                        chat: pc.chat_jid.clone(),
                        sender: r_sender,
                        is_from_me: r_from_me,
                        is_group,
                        ..Default::default()
                    };
                    let inbound = InboundMessage::builder()
                        .message(Arc::new(react_msg))
                        .info(Arc::new(info))
                        .build();
                    seq = seq.saturating_add(1);
                    let idemp = format!("{key_prefix}-{seq}");
                    if let Some(InboundAction::PerceptEmit(percept)) = self.translate_message_inner(
                        &inbound,
                        r_ts_ms,
                        true,
                        transport,
                        echo_registry,
                        &empty_approvals,
                        blob_stager,
                        idemp,
                    ) {
                        out.percepts.push((chat_key.clone(), r_id, *percept));
                    }
                }
            }
        }
        out
    }

    /// Translates channel (newsletter) messages into read-only `wa:channel:<jid>` percepts,
    /// ordered oldest-first, honoring `history`, `history_days`, and `emitted_log`.
    pub fn translate_channel_messages(
        &mut self,
        mut messages: Vec<ChannelMessage>,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        emitted_log: &mut EmittedLog,
        blob_stager: &mut dyn BlobStager,
        key_prefix: &str,
    ) -> Vec<PerceptEmitParams> {
        let items = self.translate_channel_messages_batch(
            &mut messages,
            transport,
            echo_registry,
            emitted_log,
            blob_stager,
            key_prefix,
        );
        items
            .into_iter()
            .map(|(chat_key, msg_id, percept)| {
                emitted_log.record(&chat_key, &msg_id);
                percept
            })
            .collect()
    }

    /// Translates channel messages without mutating `emitted_log`, returning `(chat_key, msg_id, percept)`.
    pub fn translate_channel_messages_batch(
        &mut self,
        messages: &mut [ChannelMessage],
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        emitted_log: &EmittedLog,
        blob_stager: &mut dyn BlobStager,
        key_prefix: &str,
    ) -> Vec<(String, String, PerceptEmitParams)> {
        let oldest_allowed = self.history_cutoff_ms();
        messages.sort_by_key(|m| (m.timestamp_ms, m.server_id));
        let empty_approvals = PendingApprovalPromptMap::new(0);
        let mut out = Vec::new();
        for (idx, cm) in messages.iter().enumerate() {
            let chat_key = bare_jid_string(&cm.channel_jid);
            if emitted_log.contains(&chat_key, &cm.message_id) {
                continue;
            }
            let is_history = self.is_pre_boot(cm.timestamp_ms);
            if is_history {
                let Some(cutoff) = oldest_allowed else {
                    continue;
                };
                if cm.timestamp_ms < cutoff {
                    continue;
                }
            }
            let mut info = MessageInfo {
                id: cm.message_id.clone(),
                push_name: String::new(),
                is_offline: is_history,
                ..Default::default()
            };
            info.source = MessageSource {
                chat: cm.channel_jid.clone(),
                sender: cm.channel_jid.clone(),
                is_from_me: cm.is_sender,
                is_group: false,
                ..Default::default()
            };
            if let Some(at) = whatsapp_rust::chrono::DateTime::from_timestamp_millis(
                i64::try_from(cm.timestamp_ms).unwrap_or(i64::MAX),
            ) {
                info.timestamp = at;
            }
            let inbound = InboundMessage::builder()
                .message(Arc::new(cm.message.clone()))
                .info(Arc::new(info))
                .build();
            let idemp = format!("{key_prefix}-{}", idx + 1);
            if let Some(InboundAction::PerceptEmit(percept)) = self.translate_message_inner(
                &inbound,
                cm.timestamp_ms,
                is_history,
                transport,
                echo_registry,
                &empty_approvals,
                blob_stager,
                idemp,
            ) {
                out.push((chat_key, cm.message_id.clone(), *percept));
            }
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn translate_message_inner(
        &mut self,
        inbound: &InboundMessage,
        msg_timestamp_ms: u64,
        is_history: bool,
        transport: &mut dyn WhatsAppTransport,
        echo_registry: &EchoRegistry,
        pending_approvals: &PendingApprovalPromptMap,
        blob_stager: &mut dyn BlobStager,
        idempotency_key: impl Into<String>,
    ) -> Option<InboundAction> {
        if echo_registry.is_self_echo(&inbound.info.id) {
            return None;
        }
        if is_status_broadcast(&inbound.info.source.chat) {
            return None;
        }

        let source = &inbound.info.source;
        let is_from_me = source.is_from_me;
        let is_channel = source.chat.is_newsletter();
        let is_group = !is_channel && (source.is_group || source.chat.is_group());
        let sender_jid = &self.stable_jid(&source.sender, source.sender_alt.as_ref(), transport);
        // A DM chat addressed by the sender's own LID shares that LID's alternate JID.
        let chat_alt = if !is_group && !is_channel && source.chat.user == source.sender.user {
            source.sender_alt.as_ref()
        } else {
            None
        };
        let chat_jid = &if is_group || is_channel {
            source.chat.clone()
        } else {
            self.stable_jid(&source.chat, chat_alt, transport)
        };
        let base = inbound.message.get_base_message();
        if !is_history {
            let from = Some(source.sender.clone());
            (self.files).remember(&inbound.info.id, from, &inbound.message);
        }

        if !is_history
            && !is_from_me
            && !is_channel
            && let Some(react) = base.reaction_message.as_option()
            && let Some(emoji) = react
                .text
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            && let Some(target_id) = react.key.as_option().and_then(|k| k.id.as_deref())
            && let Some(binding) = pending_approvals.get(target_id)
        {
            let approved = if binding.approve_emojis.iter().any(|e| e == emoji) {
                Some(true)
            } else if binding.deny_emojis.iter().any(|e| e == emoji) {
                Some(false)
            } else {
                None
            };
            if let Some(approved) = approved {
                return Some(InboundAction::ApprovalResolve(Box::new(
                    ApprovalResolveParams {
                        headers: Waist2Headers::new(idempotency_key),
                        action_id: ActionId::new(binding.action_id.clone()),
                        h_act: HAct::new(binding.h_act.clone()),
                        state_epoch: binding.state_epoch,
                        approved,
                        resolver: jid_to_actor(sender_jid),
                        resolved_at_ms: Time::from_millis(msg_timestamp_ms),
                        signature: None,
                        out_of_band_channel: false,
                        reason: None,
                    },
                )));
            }
        }

        let place = jid_to_place(chat_jid);
        let own_actor = transport
            .own_jid()
            .map(|own| jid_to_actor(&own.to_non_ad()));
        let actor = if is_from_me {
            own_actor
                .clone()
                .unwrap_or_else(|| jid_to_actor(sender_jid))
        } else {
            jid_to_actor(sender_jid)
        };

        // The agent itself is always the audience member `soul`, never this bot's own WhatsApp
        // account: the same agent speaks on every adapter, so audiences of the same person's
        // chats on different adapters stay comparable under `VisibleScope`.
        let audience = if is_group {
            let resolved = self.group_audience.resolve(chat_jid, &actor, transport);
            let mut set: BTreeSet<ActorId> = resolved
                .members
                .into_iter()
                .filter(|m| Some(m) != own_actor.as_ref())
                .collect();
            set.insert(ActorId::new("soul"));
            Audience::new(set)
        } else if is_channel {
            let mut set = BTreeSet::new();
            set.insert(jid_to_actor(chat_jid));
            set.insert(ActorId::new("soul"));
            Audience::new(set)
        } else {
            let peer_actor = if is_from_me {
                jid_to_actor(chat_jid)
            } else {
                actor.clone()
            };
            let mut set = BTreeSet::new();
            set.insert(peer_actor);
            set.insert(ActorId::new("soul"));
            Audience::new(set)
        };

        // Cache poll creation secrets if an incoming poll carries messageSecret.
        if let Some(poll_creation) = base
            .poll_creation_message
            .as_option()
            .or_else(|| base.poll_creation_message_v2.as_option())
            .or_else(|| base.poll_creation_message_v3.as_option())
            && let Some(secret) = inbound
                .message
                .message_context_info
                .as_option()
                .and_then(|m| m.message_secret.as_ref())
        {
            let options = poll_creation
                .options
                .iter()
                .filter_map(|o| o.option_name.clone())
                .collect();
            self.poll_secrets.insert(
                inbound.info.id.clone(),
                CachedPoll {
                    question: poll_creation.name.clone().unwrap_or_default(),
                    options,
                    // Poll vote crypto binds to the raw wire address, not the stable account.
                    creator_jid: Some(source.sender.to_non_ad()),
                    message_secret: secret.clone(),
                },
            );
        }

        let mut attachments = Vec::new();
        let (mut payload_json, named_jids, reply_to_pid) = self.extract_payload(
            inbound,
            base,
            &place,
            is_history,
            transport,
            blob_stager,
            &mut attachments,
        )?;

        payload_json["chat_kind"] = json!(chat_kind_for_jid(chat_jid));
        if is_history {
            payload_json["history"] = json!(true);
        }
        if is_from_me {
            payload_json["from_me"] = json!(true);
        }
        if self.read_only || self.only_admins_write(chat_jid) {
            payload_json["listen_only"] = json!(true);
        }

        // People are known by their names in the owner's address book, or else by the names they gave
        // themselves, and groups/channels by theirs.
        let sender_name = if let Some(name) = self.contacts.name_of(sender_jid) {
            Some(name)
        } else if !inbound.info.push_name.is_empty() {
            Some(inbound.info.push_name.as_str())
        } else {
            self.lookup_pushname(sender_jid)
        };
        if let Some(name) = sender_name
            && !name.is_empty()
        {
            payload_json["sender_name"] = json!(name);
        }
        // An account without a known number has an id of WhatsApp's own instead.
        if let Some(number) = bare_jid_string(sender_jid).strip_suffix("@s.whatsapp.net") {
            payload_json["sender_phone"] = json!(format!("+{number}"));
        }
        if is_group {
            let bare_group = bare_jid_string(chat_jid);
            let title = self
                .group_titles
                .entry(bare_group.clone())
                .or_insert_with(|| transport.group_title(chat_jid));
            if let Some(title) = title {
                payload_json["chat_title"] = json!(title);
            }
            if let Some((true, _)) = self.group_announcements.get(&bare_group) {
                payload_json["announcement"] = json!(true);
            }
        } else if is_channel {
            let title = self
                .channel_titles
                .entry(bare_jid_string(chat_jid))
                .or_insert_with(|| transport.channel_title(chat_jid));
            if let Some(title) = title {
                payload_json["chat_title"] = json!(title);
            }
        }
        let mut named: Vec<ActorId> = Vec::new();
        let mut mentions = Vec::new();
        let own = transport.own_jid().map(|own| own.to_non_ad());
        for written in named_jids.iter().filter_map(|raw| parse_user_jid(raw).ok()) {
            let person = self.stable_jid(&written, None, transport);
            // WhatsApp writes the number of an account where people see a name.
            if let Some(text) = payload_json["text"].as_str() {
                let name = self.name_in_text(&person);
                payload_json["text"] = json!(name_mention(text, written.user(), &name));
                mentions.push(json!({ "name": name, "me": own.as_ref() == Some(&person) }));
            }
            named.push(jid_to_actor(&person));
        }
        let quoted = context_of(inbound.message.get_base_message())
            .filter(|ctx| ctx.quoted_message.is_set())
            .and_then(|ctx| parse_user_jid(ctx.participant.as_deref()?).ok());
        if let Some(quoted) = quoted {
            let person = self.stable_jid(&quoted, None, transport);
            payload_json["quoted_from"] =
                json!({ "name": self.name_in_text(&person), "me": own.as_ref() == Some(&person) });
        }
        if !mentions.is_empty() {
            payload_json["mentions"] = json!(mentions);
        }
        let payload_bytes = serde_json::to_vec(&payload_json).ok()?;

        let correlation_id = reply_to_pid
            .as_deref()
            .and_then(|pid| echo_registry.resolve_reply_to(pid))
            .map(|rec| CorrelationId::new(rec.action_id.as_str()))
            .or_else(|| Some(CorrelationId::new(inbound.info.id.clone())));

        let reply_to_own = reply_to_pid
            .as_deref()
            .and_then(|pid| echo_registry.resolve_reply_to(pid))
            .is_some();
        let mentions_own = transport.own_jid().is_some_and(|own| {
            let own_actor = jid_to_actor(&own);
            named.iter().any(|n| n == &own_actor)
        });
        let read_only_announcement = is_group && self.only_admins_write(chat_jid);
        let addressees =
            if self.read_only || is_history || is_from_me || is_channel || read_only_announcement {
                Vec::new()
            } else if !is_group || reply_to_own || mentions_own {
                vec![ActorId::new("soul")]
            } else {
                Vec::new()
            };

        Some(InboundAction::PerceptEmit(Box::new(PerceptEmitParams {
            addressees,
            named,
            correlation_id,
            attachments,
            ..percept_of(
                idempotency_key,
                actor,
                place,
                audience,
                msg_timestamp_ms,
                payload_bytes,
            )
        })))
    }

    /// The account of the plugin itself, as somebody to tell the harness of.
    pub fn own_contact(transport: &dyn WhatsAppTransport) -> Option<ContactName> {
        let own = transport.own_jid()?.to_non_ad();
        let name = format!("+{}", own.user());
        let mut jids = vec![own];
        jids.extend(transport.own_lid().map(|lid| lid.to_non_ad()));
        Some(ContactName {
            jids,
            name,
            at_ms: 0,
        })
    }

    /// Tells the harness what the owner calls somebody. It goes where old messages go: nobody is
    /// asked to answer.
    pub fn person_known(
        &mut self,
        contact: &ContactName,
        transport: &mut dyn WhatsAppTransport,
    ) -> Option<(String, String, PerceptEmitParams)> {
        let person = self.stable_jid(contact.jids.first()?, contact.jids.get(1), transport);
        let chat = bare_jid_string(&person);
        let mut accounts: BTreeSet<&str> = contact.jids.iter().map(Jid::user).collect();
        accounts.insert(person.user());
        let count = accounts.len();
        let mut payload = json!({
            "type": "person",
            "sender_name": contact.name,
            "accounts": accounts,
            "text": "",
            "history": true,
        });
        if transport
            .own_jid()
            .is_some_and(|own| own.user() == person.user())
        {
            payload["me"] = json!(true);
        }
        if let Some(number) = chat.strip_suffix("@s.whatsapp.net") {
            payload["sender_phone"] = json!(format!("+{number}"));
        }
        let actor = jid_to_actor(&person);
        let percept = percept_of(
            format!("wa-person-{chat}-{}-{count}", contact.at_ms),
            actor.clone(),
            jid_to_place(&person),
            Audience::new([actor, ActorId::new("soul")]),
            contact.at_ms,
            serde_json::to_vec(&payload).ok()?,
        );
        Some((chat, format!("person-{}-{count}", contact.at_ms), percept))
    }

    /// Tells the harness of a group before anybody writes there, so that the owner can speak of it
    /// by its name. It goes where old messages go: nobody is asked to answer.
    pub fn group_known(
        &mut self,
        group: &GroupSummary,
        transport: &mut dyn WhatsAppTransport,
    ) -> Option<(String, String, PerceptEmitParams)> {
        let own = transport
            .own_jid()
            .map(|own| jid_to_actor(&own.to_non_ad()));
        let members = group.participants.iter().map(jid_to_actor);
        let mut audience: BTreeSet<ActorId> = members.filter(|m| Some(m) != own.as_ref()).collect();
        audience.insert(ActorId::new("soul"));
        let mut payload = json!({
            "type": "chat",
            "chat_kind": "group",
            "chat_title": group.title,
            "text": "",
            "history": true,
        });
        let members: Vec<Value> = (group.lids.iter())
            .map(|(lid, phone)| {
                let name = (self.contacts.name_of(phone)).or_else(|| self.lookup_pushname(phone));
                json!({ "accounts": [lid.user(), phone.user()], "name": name, "phone": format!("+{}", phone.user()) })
            })
            .collect();
        // Told anew when somebody joins or leaves.
        let known = format!("known-{}", members.len());
        payload["members"] = json!(members);
        if self.read_only || self.only_admins_write(&group.jid) {
            payload["listen_only"] = json!(true);
        }
        let chat = bare_jid_string(&group.jid);
        let percept = percept_of(
            format!("wa-group-{chat}-{known}"),
            jid_to_actor(&group.jid),
            jid_to_place(&group.jid),
            Audience::new(audience),
            group.made_at_ms,
            serde_json::to_vec(&payload).ok()?,
        );
        Some((chat, known, percept))
    }

    #[allow(clippy::too_many_arguments)]
    fn extract_payload(
        &self,
        inbound: &InboundMessage,
        base: &wa::Message,
        place_str: &monoharness_body_sdk::PlaceId,
        skip_media_download: bool,
        transport: &mut dyn WhatsAppTransport,
        blob_stager: &mut dyn BlobStager,
        attachments: &mut Vec<AttachmentHandle>,
    ) -> Option<(Value, Vec<String>, Option<String>)> {
        let msg_id = &inbound.info.id;

        if let Some(text) = base.conversation.as_deref() {
            return Some((
                json!({
                    "type": "text",
                    "message_id": msg_id,
                    "text": text,
                }),
                Vec::new(),
                None,
            ));
        }

        if let Some(ext) = base.extended_text_message.as_option() {
            let ctx = ext.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            return Some((
                json!({
                    "type": "text",
                    "message_id": msg_id,
                    "text": ext.text.as_deref().unwrap_or(""),
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                    "mentions": mentions,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(react) = base.reaction_message.as_option() {
            let emoji = react.text.as_deref().unwrap_or("");
            let target_id = react.key.as_option().and_then(|k| k.id.as_deref());
            return Some((
                json!({
                    "type": "reaction",
                    "message_id": msg_id,
                    "target_message_id": target_id,
                    "emoji": emoji,
                    "removed": emoji.is_empty(),
                }),
                Vec::new(),
                target_id.map(ToOwned::to_owned),
            ));
        }

        if let Some(img) = base.image_message.as_option() {
            let ctx = img.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            let media_meta = stage_or_inline_media(
                inbound.message.as_ref(),
                ModalitySlot::Image,
                img.mimetype.as_deref(),
                place_str.as_str(),
                skip_media_download,
                transport,
                blob_stager,
                attachments,
            );
            return Some((
                json!({
                    "type": "media",
                    "kind": "image",
                    "message_id": msg_id,
                    "caption": img.caption,
                    "seen_once": inbound.message.is_view_once().then_some(true),
                    "mime_type": img.mimetype,
                    "file_length": img.file_length,
                    "media": media_meta,
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(vid) = base.video_message.as_option() {
            let ctx = vid.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            let is_gif = vid.gif_playback.unwrap_or(false);
            let media_meta = stage_or_inline_media(
                inbound.message.as_ref(),
                ModalitySlot::Video,
                vid.mimetype.as_deref(),
                place_str.as_str(),
                skip_media_download,
                transport,
                blob_stager,
                attachments,
            );
            return Some((
                json!({
                    "type": "media",
                    "kind": if is_gif { "gif" } else { "video" },
                    "message_id": msg_id,
                    "caption": vid.caption,
                    "seen_once": inbound.message.is_view_once().then_some(true),
                    "mime_type": vid.mimetype,
                    "seconds": vid.seconds,
                    "gif_playback": vid.gif_playback,
                    "file_length": vid.file_length,
                    "media": media_meta,
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(doc) = base.document_message.as_option() {
            let ctx = doc.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            let media_meta = stage_or_inline_media(
                inbound.message.as_ref(),
                ModalitySlot::SensorBlob,
                doc.mimetype.as_deref(),
                place_str.as_str(),
                skip_media_download,
                transport,
                blob_stager,
                attachments,
            );
            return Some((
                json!({
                    "type": "media",
                    "kind": "document",
                    "message_id": msg_id,
                    "filename": doc.file_name,
                    "title": doc.title,
                    "caption": doc.caption,
                    "mime_type": doc.mimetype,
                    "file_length": doc.file_length,
                    "media": media_meta,
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(aud) = base.audio_message.as_option() {
            let ctx = aud.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            let ptt = aud.ptt.unwrap_or(false);
            let media_meta = stage_or_inline_media(
                inbound.message.as_ref(),
                ModalitySlot::AudioVoice,
                aud.mimetype.as_deref(),
                place_str.as_str(),
                skip_media_download,
                transport,
                blob_stager,
                attachments,
            );
            return Some((
                json!({
                    "type": "media",
                    "kind": if ptt { "voice" } else { "audio" },
                    "ptt": ptt,
                    "message_id": msg_id,
                    "mime_type": aud.mimetype,
                    "seconds": aud.seconds,
                    "file_length": aud.file_length,
                    "media": media_meta,
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(stk) = base.sticker_message.as_option() {
            let ctx = stk.context_info.as_option();
            let (reply_to, quoted_text, mentions) = extract_context_fields(ctx);
            let media_meta = stage_or_inline_media(
                inbound.message.as_ref(),
                ModalitySlot::Image,
                stk.mimetype.as_deref(),
                place_str.as_str(),
                skip_media_download,
                transport,
                blob_stager,
                attachments,
            );
            return Some((
                json!({
                    "type": "sticker",
                    "message_id": msg_id,
                    "mime_type": stk.mimetype,
                    "is_animated": stk.is_animated.unwrap_or(false),
                    "file_length": stk.file_length,
                    "media": media_meta,
                    "reply_to_message_id": reply_to,
                    "quoted_text": quoted_text,
                }),
                mentions,
                reply_to,
            ));
        }

        if let Some(poll_upd) = base.poll_update_message.as_option() {
            let poll_msg_id = poll_upd
                .poll_creation_message_key
                .as_option()
                .and_then(|k| k.id.as_deref())
                .unwrap_or("");
            let selected_options = self.try_decrypt_poll_vote(inbound, poll_upd, poll_msg_id);
            return Some((
                json!({
                    "type": "poll_vote",
                    "message_id": msg_id,
                    "poll_message_id": poll_msg_id,
                    "selected_options": selected_options,
                }),
                Vec::new(),
                (!poll_msg_id.is_empty()).then(|| poll_msg_id.to_owned()),
            ));
        }

        if let Some(poll_create) = base
            .poll_creation_message
            .as_option()
            .or_else(|| base.poll_creation_message_v2.as_option())
            .or_else(|| base.poll_creation_message_v3.as_option())
        {
            let opts: Vec<String> = poll_create
                .options
                .iter()
                .filter_map(|o| o.option_name.clone())
                .collect();
            return Some((
                json!({
                    "type": "poll_create",
                    "message_id": msg_id,
                    "question": poll_create.name,
                    "options": opts,
                    "selectable_count": poll_create.selectable_options_count,
                }),
                Vec::new(),
                None,
            ));
        }

        if let Some(loc) = base.location_message.as_option() {
            return Some((
                json!({
                    "type": "location",
                    "message_id": msg_id,
                    "latitude": loc.degrees_latitude,
                    "longitude": loc.degrees_longitude,
                    "name": loc.name,
                    "address": loc.address,
                }),
                Vec::new(),
                None,
            ));
        }

        if let Some(contact) = base.contact_message.as_option() {
            let phone = extract_vcard_phone(contact.vcard.as_deref());
            return Some((
                json!({
                    "type": "contact",
                    "message_id": msg_id,
                    "display_name": contact.display_name,
                    "phone": phone,
                    "vcard": contact.vcard,
                }),
                Vec::new(),
                None,
            ));
        }

        if let Some(pm) = base.protocol_message.as_option() {
            use wa::message::protocol_message::Type as PmType;
            let target_id = pm.key.as_option().and_then(|k| k.id.as_deref());
            match pm.r#type {
                Some(PmType::MessageEdit) => {
                    let edited_text = pm
                        .edited_message
                        .as_option()
                        .and_then(|m| m.text_content())
                        .unwrap_or("");
                    return Some((
                        json!({
                            "type": "edit",
                            "message_id": msg_id,
                            "target_message_id": target_id,
                            "text": edited_text,
                        }),
                        Vec::new(),
                        target_id.map(ToOwned::to_owned),
                    ));
                }
                Some(PmType::Revoke) => {
                    return Some((
                        json!({
                            "type": "revoke",
                            "message_id": msg_id,
                            "target_message_id": target_id,
                        }),
                        Vec::new(),
                        target_id.map(ToOwned::to_owned),
                    ));
                }
                _ => return None,
            }
        }

        None
    }

    fn try_decrypt_poll_vote(
        &self,
        inbound: &InboundMessage,
        poll_upd: &wa::message::PollUpdateMessage,
        poll_msg_id: &str,
    ) -> Option<Vec<String>> {
        let cached = self.poll_secrets.get(poll_msg_id)?;
        let vote = poll_upd.vote.as_option()?;
        let enc_payload = vote.enc_payload.as_deref()?;
        let enc_iv = vote.enc_iv.as_deref()?;
        let creator_jid = cached
            .creator_jid
            .as_ref()
            .map(bare_jid_string)
            .or_else(|| {
                poll_upd
                    .poll_creation_message_key
                    .as_option()
                    .and_then(|k| k.participant.clone())
            })?;
        let voter_jid = bare_jid_string(&inbound.info.source.sender);

        let hashes = decrypt_poll_vote_with_fallback(
            PollVoteCiphertext {
                enc_payload,
                enc_iv,
            },
            &cached.message_secret,
            poll_msg_id,
            PollVoteAddressing {
                poll_creator_jid: &creator_jid,
                voter_jid: &voter_jid,
            },
            None,
        )
        .ok()?;

        let selected: Vec<String> = cached
            .options
            .iter()
            .filter(|opt| {
                let h = compute_option_hash(opt);
                hashes.iter().any(|sel| sel.as_slice() == h)
            })
            .cloned()
            .collect();
        Some(selected)
    }
}

/// What a message says about the message that it answers.
fn context_of(message: &wa::Message) -> Option<&wa::ContextInfo> {
    macro_rules! first_of {
        ($($field:ident),*) => {
            None$(.or_else(|| message.$field.as_option()?.context_info.as_option()))*
        };
    }
    first_of!(
        extended_text_message,
        image_message,
        video_message,
        audio_message,
        document_message,
        sticker_message
    )
}

fn extract_context_fields(
    ctx: Option<&wa::ContextInfo>,
) -> (Option<String>, Option<String>, Vec<String>) {
    let Some(ctx) = ctx else {
        return (None, None, Vec::new());
    };
    let reply_to = ctx.stanza_id.clone();
    let quoted_text = ctx
        .quoted_message
        .as_option()
        .and_then(|q| q.text_content())
        .map(ToOwned::to_owned);
    let mentions = ctx.mentioned_jid.clone();
    (reply_to, quoted_text, mentions)
}

fn extract_vcard_phone(vcard: Option<&str>) -> Option<String> {
    let vcard = vcard?;
    for line in vcard.lines() {
        let trimmed = line.trim();
        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("TEL")
            && let Some((_, value)) = trimmed.split_once(':')
        {
            let phone = value.trim();
            if !phone.is_empty() {
                return Some(phone.to_owned());
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn stage_or_inline_media(
    msg: &wa::Message,
    modality_slot: ModalitySlot,
    content_type: Option<&str>,
    scope_id: &str,
    skip_media_download: bool,
    transport: &mut dyn WhatsAppTransport,
    blob_stager: &mut dyn BlobStager,
    attachments: &mut Vec<AttachmentHandle>,
) -> Value {
    if skip_media_download {
        return json!({ "custody": "metadata_only" });
    }
    let Ok(Some(bytes)) = transport.download_media(msg) else {
        return json!({ "custody": "metadata_only" });
    };
    let byte_len = bytes.len() as u64;
    let digest = sha256_hex(&bytes);
    if bytes.len() > INLINE_ATTACHMENT_CAP_BYTES {
        match blob_stager.stage_blob(&bytes, content_type, Some(scope_id)) {
            Ok(put) => {
                attachments.push(AttachmentHandle {
                    handle_id: put.blob_ref.clone(),
                    modality_slot,
                    byte_len,
                    expires_at_ms: put.expires_at_ms,
                    embed_model_ver: "raw-media-v1".to_owned(),
                    filename: None,
                });
                json!({
                    "custody": "blob_ref",
                    "blob_ref": put.blob_ref,
                    "sha256": put.sha256,
                    "byte_len": byte_len,
                })
            }
            Err(err) => {
                json!({
                    "custody": "stage_failed",
                    "error": err,
                    "byte_len": byte_len,
                })
            }
        }
    } else {
        json!({
            "custody": "inline_base64",
            "sha256": digest,
            "byte_len": byte_len,
            "bytes_base64": BASE64_STANDARD.encode(&bytes),
        })
    }
}
