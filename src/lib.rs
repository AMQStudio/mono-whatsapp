//! Canonical `body-whatsapp` Waist-2 body (`monoharness.body.v1`) powered by `whatsapp-rust 0.7`.

#![forbid(unsafe_code)]

pub mod body;
pub mod config;
pub mod contacts;
#[cfg(feature = "fake-phone")]
pub mod fake_phone;
pub mod files;
pub mod inbound;
pub mod seen;
pub mod transport;
pub mod types;

pub use body::{BlobLookup, MemoryBlobLookup, UnreadMessage, WhatsAppBody};
pub use config::{
    DEFAULT_HISTORY_DAYS, DEFAULT_HISTORY_ENABLED, OFFLINE_HISTORY_THRESHOLD_MS,
    WhatsAppPluginConfig, default_session_db_path, resolve_state_dir_from_env,
};
pub use contacts::{ContactName, Contacts};
pub use files::{FileRef, Files, NextMessage};
pub use inbound::{
    BlobStager, CachedPoll, GroupAudienceCache, HistorySyncBatch, InboundAction, InboundTranslator,
    MemoryBlobStager, OldestChatMessage, PendingApprovalBinding, PendingApprovalPromptMap,
    PollSecretCache,
};
pub use seen::{
    EMITTED_LOG_FILENAME, EmittedLog, ON_DEMAND_LOG_FILENAME, OnDemandLog, UNHEARD_LOG_FILENAME,
    UnheardLog,
};
pub use transport::{
    ChannelInfo, ChannelMessage, GroupSummary, Guarded, LiveWhatsAppTransport,
    OfflineWhatsAppTransport, PreparedMedia, PreparedSticker, READ_ONLY, RecordedOutboundAction,
    WhatsAppTransport,
};
pub use types::{
    ApprovalPromptRequest, CAP_APPROVAL_PROMPT, CAP_CHAT_DELETE, CAP_CHAT_EDIT, CAP_CHAT_MARK_READ,
    CAP_CHAT_REACT, CAP_CHAT_SEND_MEDIA, CAP_CHAT_SEND_POLL, CAP_CHAT_SEND_STICKER, CAP_CHAT_SPEAK,
    CAP_CHAT_TYPING, DEFAULT_BODY_ID, DEFAULT_BUBBLE_CAP, DEFAULT_SYSTEM_PLACE, DeleteRequest,
    EditRequest, INLINE_ATTACHMENT_CAP_BYTES, MarkReadRequest, MediaAttachmentInput, MediaKind,
    PRE_BOOT_GRACE_MS, ReactRequest, SendMediaRequest, SendPollRequest, SendStickerRequest,
    SpeakRequest, TypingRequest, bare_jid_string, build_whatsapp_capabilities, chat_kind_for_jid,
    default_body_id, default_system_place, is_owned_whatsapp_place, is_status_broadcast,
    jid_to_actor, jid_to_place, normalize_declared_places, parse_user_jid, place_to_jid,
};
