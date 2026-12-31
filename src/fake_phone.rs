//! Test builds only (feature `fake-phone`): a phone at the end of a local socket instead of
//! WhatsApp's servers. Everything behind [`WhatsAppTransport`], [`InboundMessage`], and
//! [`LazyHistorySync`] is the same code that people run.
//!
//! One JSON object per line; `WHATSAPP_FAKE_PHONE` is the socket address (`host:port`).
//!
//! ## Inbound lines (phone -> plugin)
//!
//! - `{"qr": "<qr_data>"}` — emit a pairing QR code.
//! - `{"code": "<pair_code>"}` — emit an 8-digit pairing code.
//! - `{"linked": "<own_jid>"}` — mark pairing complete for `<own_jid>`.
//! - `{"logged_out": true}` — emit a logout event.
//! - `{"group": "<jid>@g.us", "title": "<name>", "members": ["<jid>", ...]}` — register a group's
//!   title and member list.
//! - `{"channel": "<id>@newsletter", "title": "<name>"}` — register a followed channel (newsletter).
//! - `{"message": { ... }}` — deliver one inbound message (live or offline). Supported fields:
//!   - `chat` (required): `<jid>` (`@s.whatsapp.net`, `@g.us`, or `@newsletter`).
//!   - `id` (required): message ID.
//!   - `sender`: `<jid>` (optional for DMs and `@newsletter`, defaults to `chat`; optional for `from_me`).
//!   - `name`: sender push name.
//!   - `at_ms`: Unix timestamp in milliseconds.
//!   - `offline`: `true` to mark `info.is_offline = true`.
//!   - `from_me`: `true` for messages sent by the owner on their own phone.
//!   - `reply_to`: stanza ID being replied to.
//!   - `reply_to_sender`: participant JID of the quoted message.
//!   - `quoted_text`: text of the quoted message.
//!   - `mentions`: `["<jid>", ...]`.
//!   - Body (pick one; default is text):
//!     - `text`: plain text (or caption for media).
//!     - `image`: base64 bytes (`mime_type` defaults to `image/jpeg`).
//!     - `video`: base64 bytes (`mime_type` defaults to `video/mp4`, `seconds`, `gif`).
//!     - `voice`: base64 bytes (`ptt: true`, `mime_type` defaults to `audio/ogg; codecs=opus`, `seconds`).
//!     - `audio`: base64 bytes (`ptt: false`, `mime_type` defaults to `audio/mpeg`, `seconds`).
//!     - `document`: base64 bytes (`filename`, `mime_type` defaults to `application/octet-stream`).
//!     - `sticker`: base64 WebP bytes (`mime_type` defaults to `image/webp`, `is_animated`).
//!     - `reaction`: emoji string (`""` removes) with `target`: target message ID.
//!     - `edit`: replacement text with `target`: target message ID.
//!     - `revoke`: `true` with `target`: target message ID.
//!     - `location`: `{"lat": f64, "lon": f64, "name"?: str, "address"?: str}`.
//!     - `contact`: `{"name": str, "phone": str}`.
//! - `{"history": {"pushnames": {"<jid>": "<name>"}, "conversations": [{"chat": "<jid>", "title"?: "<name>", "messages": [ { ...message fields... } ]}]}}`
//!   — deliver a zlib-compressed `wa::HistorySync` payload as `Event::HistorySync`.
//! - `{"channel_messages": {"channel": "<id>@newsletter", "title"?: "<name>", "messages": [ { ...message fields... } ]}}`
//!   — deliver fetched history messages for a followed channel.
//!
//! ## Outbound lines (plugin -> phone)
//!
//! Handshake: `{"op": "pair", "phone"?: str}` or `{"op": "serve", "own"?: str}`.
//! Actions: `op` is one of `text`, `reaction`, `typing`, `media`, `sticker`, `poll`, `read`,
//! `edit`, or `delete`, each stamped with a sequential `id` (`FAKE00000001`, ...).

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::bytes::Bytes;
use whatsapp_rust::wacore::proto_helpers::MessageExt as _;
use whatsapp_rust::wacore::types::events::{InboundMessage, LazyHistorySync};
use whatsapp_rust::wacore::types::message::{MessageInfo, MessageSource};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{ChatStateType, Jid};

use crate::transport::{
    ChannelInfo, ChannelMessage, GroupSummary, PreparedMedia, PreparedSticker, WhatsAppTransport,
};
use crate::types::bare_jid_string;

pub const ENV_ADDRESS: &str = "WHATSAPP_FAKE_PHONE";

type Groups = Arc<Mutex<HashMap<String, (String, Vec<Jid>, bool, Vec<Jid>)>>>;
type Channels = Arc<Mutex<HashMap<String, String>>>;
type MediaStore = Arc<Mutex<HashMap<String, Vec<u8>>>>;

/// What the phone tells the plugin.
pub enum FromPhone {
    Qr(String),
    Code(String),
    Linked(Jid),
    Message(Box<InboundMessage>),
    HistorySync(Box<LazyHistorySync>),
    /// The account is in one more group.
    Groups,
    Channel {
        jid: Jid,
        title: String,
    },
    ChannelMessages {
        messages: Vec<ChannelMessage>,
    },
    LoggedOut,
}

pub struct FakePhone {
    line: Arc<Mutex<Option<TcpStream>>>,
    own: Option<Jid>,
    sent: u64,
    groups: Groups,
    channels: Channels,
    media: MediaStore,
}

pub struct PhoneLine {
    lines: std::io::Lines<BufReader<TcpStream>>,
    own: Option<Jid>,
    groups: Groups,
    channels: Channels,
    media: MediaStore,
}

/// Calls the phone. `hello` says what for: `{"op": "pair"}` or `{"op": "serve"}`.
///
/// # Errors
/// When nothing listens at the address.
pub fn call(
    address: &str,
    hello: &Value,
    own: Option<Jid>,
) -> Result<(FakePhone, PhoneLine), String> {
    let mut line =
        TcpStream::connect(address).map_err(|e| format!("no phone at {address}: {e}"))?;
    writeln!(line, "{hello}").map_err(|e| e.to_string())?;
    let reader = BufReader::new(line.try_clone().map_err(|e| e.to_string())?);
    let (groups, channels, media) = (
        Groups::default(),
        Channels::default(),
        MediaStore::default(),
    );
    Ok((
        FakePhone {
            line: Arc::new(Mutex::new(Some(line))),
            own: own.clone(),
            sent: 0,
            groups: Arc::clone(&groups),
            channels: Arc::clone(&channels),
            media: Arc::clone(&media),
        },
        PhoneLine {
            lines: reader.lines(),
            own,
            groups,
            channels,
            media,
        },
    ))
}

impl PhoneLine {
    /// Re-dials the phone after the socket dropped, preserving cached groups/channels/media.
    pub fn reconnect(&mut self, address: &str, hello: &Value) -> Result<TcpStream, String> {
        let mut line =
            TcpStream::connect(address).map_err(|e| format!("no phone at {address}: {e}"))?;
        writeln!(line, "{hello}").map_err(|e| e.to_string())?;
        let reader = BufReader::new(line.try_clone().map_err(|e| e.to_string())?);
        self.lines = reader.lines();
        Ok(line)
    }
    /// Waits for the next thing that happens on the phone; `None` when it hung up.
    /// Bad or unreadable lines are logged to stderr and skipped without closing the stream.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<FromPhone> {
        loop {
            let raw = self.lines.next()?.ok()?;
            let v: Value = match serde_json::from_str(&raw) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fake-phone: skipping unreadable line ({err}): {raw}");
                    continue;
                }
            };
            let text = |k: &str| v[k].as_str().map(ToOwned::to_owned);
            if let Some(qr) = text("qr") {
                return Some(FromPhone::Qr(qr));
            } else if let Some(code) = text("code") {
                return Some(FromPhone::Code(code));
            } else if let Some(own) = text("linked") {
                match own.parse::<Jid>() {
                    Ok(parsed) => {
                        self.own = Some(parsed.clone());
                        return Some(FromPhone::Linked(parsed));
                    }
                    Err(err) => {
                        eprintln!("fake-phone: skipping invalid linked JID '{own}': {err}");
                        continue;
                    }
                }
            } else if v["logged_out"] == true {
                return Some(FromPhone::LoggedOut);
            } else if let Some(id) = text("group") {
                let members = v["members"].as_array().into_iter().flatten();
                let members = members.filter_map(|m| m.as_str()?.parse().ok()).collect();
                let admins = v["admins"].as_array().into_iter().flatten();
                let admins = admins.filter_map(|m| m.as_str()?.parse().ok()).collect();
                let is_announcement = v["announcement"] == true;
                let title = text("title").unwrap_or_default();
                self.groups
                    .lock()
                    .expect("groups")
                    .insert(id, (title, members, is_announcement, admins));
                return Some(FromPhone::Groups);
            } else if let Some(id) = text("channel") {
                match id.parse::<Jid>() {
                    Ok(jid) => {
                        let title = text("title").unwrap_or_default();
                        self.channels
                            .lock()
                            .expect("channels")
                            .insert(bare_jid_string(&jid), title.clone());
                        return Some(FromPhone::Channel { jid, title });
                    }
                    Err(err) => {
                        eprintln!("fake-phone: skipping invalid channel JID '{id}': {err}");
                        continue;
                    }
                }
            } else if v["history"].is_object() {
                if let Some(sync) = self.build_history_sync(&v["history"]) {
                    return Some(FromPhone::HistorySync(Box::new(sync)));
                }
                eprintln!("fake-phone: skipping invalid history line: {raw}");
            } else if v["channel_messages"].is_object() {
                if let Some(messages) = self.build_channel_messages(&v["channel_messages"]) {
                    return Some(FromPhone::ChannelMessages { messages });
                }
                eprintln!("fake-phone: skipping invalid channel_messages line: {raw}");
            } else if v["message"].is_object() {
                if let Some(m) = self.message(&v["message"]) {
                    return Some(FromPhone::Message(Box::new(m)));
                }
                eprintln!("fake-phone: skipping invalid message line: {raw}");
            } else {
                eprintln!("fake-phone: skipping unrecognized line: {raw}");
            }
        }
    }

    fn build_message_body(&self, m: &Value, chat: &Jid, id: &str) -> wa::Message {
        let text = |k: &str| m[k].as_str().map(ToOwned::to_owned);
        let strings = |k: &str| {
            let list = m[k].as_array().into_iter().flatten();
            list.filter_map(|x| x.as_str().map(ToOwned::to_owned))
                .collect::<Vec<_>>()
        };
        let quoted_id = text("reply_to");
        let quoted_text = text("quoted_text");
        let context = (quoted_id.is_some() || quoted_text.is_some() || m["mentions"].is_array())
            .then(|| wa::ContextInfo {
                stanza_id: quoted_id,
                participant: text("reply_to_sender"),
                quoted_message: quoted_text
                    .map(|qt| wa::Message {
                        conversation: Some(qt),
                        ..Default::default()
                    })
                    .into(),
                mentioned_jid: strings("mentions"),
                ..Default::default()
            });

        let store_media = |bytes: Vec<u8>| -> u64 {
            let len = bytes.len() as u64;
            self.media
                .lock()
                .expect("media")
                .insert(id.to_owned(), bytes);
            len
        };

        if let Some(bytes) = text("image").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                image_message: Some(wa::message::ImageMessage {
                    caption: text("text"),
                    mimetype: Some(text("mime_type").unwrap_or_else(|| "image/jpeg".to_owned())),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(bytes) = text("video").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                video_message: Some(wa::message::VideoMessage {
                    caption: text("text"),
                    mimetype: Some(text("mime_type").unwrap_or_else(|| "video/mp4".to_owned())),
                    seconds: m["seconds"].as_u64().and_then(|s| u32::try_from(s).ok()),
                    gif_playback: m["gif"].as_bool(),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(bytes) = text("voice").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                audio_message: Some(wa::message::AudioMessage {
                    mimetype: Some(
                        text("mime_type").unwrap_or_else(|| "audio/ogg; codecs=opus".to_owned()),
                    ),
                    seconds: m["seconds"].as_u64().and_then(|s| u32::try_from(s).ok()),
                    ptt: Some(true),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(bytes) = text("audio").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                audio_message: Some(wa::message::AudioMessage {
                    mimetype: Some(text("mime_type").unwrap_or_else(|| "audio/mpeg".to_owned())),
                    seconds: m["seconds"].as_u64().and_then(|s| u32::try_from(s).ok()),
                    ptt: Some(false),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(bytes) = text("document").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                document_message: Some(wa::message::DocumentMessage {
                    caption: text("text"),
                    file_name: text("filename"),
                    mimetype: Some(
                        text("mime_type").unwrap_or_else(|| "application/octet-stream".to_owned()),
                    ),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(bytes) = text("sticker").and_then(|b| STANDARD.decode(b).ok()) {
            let len = store_media(bytes);
            wa::Message {
                sticker_message: Some(wa::message::StickerMessage {
                    mimetype: Some(text("mime_type").unwrap_or_else(|| "image/webp".to_owned())),
                    is_animated: m["is_animated"].as_bool(),
                    file_length: Some(len),
                    direct_path: Some(id.to_owned()),
                    context_info: context.into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(emoji) = m["reaction"].as_str() {
            let target_id = text("target").or_else(|| text("reply_to"));
            wa::Message {
                reaction_message: Some(wa::message::ReactionMessage {
                    key: Some(wa::MessageKey {
                        remote_jid: Some(bare_jid_string(chat)),
                        from_me: Some(false),
                        id: target_id,
                        participant: None,
                    })
                    .into(),
                    text: Some(emoji.to_owned()),
                    sender_timestamp_ms: m["at_ms"].as_i64(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(new_text) = text("edit") {
            let target_id = text("target").or_else(|| text("reply_to"));
            wa::Message {
                protocol_message: Some(wa::message::ProtocolMessage {
                    key: Some(wa::MessageKey {
                        remote_jid: Some(bare_jid_string(chat)),
                        from_me: Some(m["from_me"] == true),
                        id: target_id,
                        participant: None,
                    })
                    .into(),
                    r#type: Some(wa::message::protocol_message::Type::MessageEdit),
                    edited_message: Some(wa::Message {
                        conversation: Some(new_text),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if m["revoke"] == true {
            let target_id = text("target").or_else(|| text("reply_to"));
            wa::Message {
                protocol_message: Some(wa::message::ProtocolMessage {
                    key: Some(wa::MessageKey {
                        remote_jid: Some(bare_jid_string(chat)),
                        from_me: Some(m["from_me"] == true),
                        id: target_id,
                        participant: None,
                    })
                    .into(),
                    r#type: Some(wa::message::protocol_message::Type::Revoke),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if m["location"].is_object() {
            let loc = &m["location"];
            wa::Message {
                location_message: Some(wa::message::LocationMessage {
                    degrees_latitude: loc["lat"].as_f64(),
                    degrees_longitude: loc["lon"].as_f64(),
                    name: loc["name"].as_str().map(ToOwned::to_owned),
                    address: loc["address"].as_str().map(ToOwned::to_owned),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if m["contact"].is_object() {
            let c = &m["contact"];
            let name = c["name"].as_str().unwrap_or("").to_owned();
            let phone = c["phone"].as_str().unwrap_or("");
            let vcard = format!("BEGIN:VCARD\nVERSION:3.0\nFN:{name}\nTEL:{phone}\nEND:VCARD");
            wa::Message {
                contact_message: Some(wa::message::ContactMessage {
                    display_name: Some(name),
                    vcard: Some(vcard),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else if let Some(context) = context {
            wa::Message {
                extended_text_message: Some(wa::message::ExtendedTextMessage {
                    text: text("text"),
                    context_info: Some(context).into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }
        } else {
            wa::Message {
                conversation: text("text"),
                ..Default::default()
            }
        }
    }

    fn message(&self, m: &Value) -> Option<InboundMessage> {
        let text = |k: &str| m[k].as_str().map(ToOwned::to_owned);
        let chat: Jid = m["chat"].as_str()?.parse().ok()?;
        let id = text("id")?;
        let is_from_me = m["from_me"] == true;
        let chat_str = bare_jid_string(&chat);
        let is_group = chat_str.ends_with("@g.us");
        let sender: Jid = if let Some(s) = text("sender") {
            s.parse().ok()?
        } else if is_from_me {
            self.own.clone().unwrap_or_else(|| chat.clone())
        } else if !is_group {
            // Private chats and channels default sender to chat when omitted.
            chat.clone()
        } else {
            return None;
        };
        let message = self.build_message_body(m, &chat, &id);
        let mut info = MessageInfo {
            id,
            push_name: text("name").unwrap_or_default(),
            is_offline: m["offline"] == true,
            ..Default::default()
        };
        info.source = MessageSource {
            is_group,
            is_from_me,
            sender,
            chat,
            ..Default::default()
        };
        if let Some(at) = m["at_ms"].as_i64().and_then(chrono_at) {
            info.timestamp = at;
        }
        Some(
            InboundMessage::builder()
                .message(Arc::new(message))
                .info(Arc::new(info))
                .build(),
        )
    }

    fn build_history_sync(&self, h: &Value) -> Option<LazyHistorySync> {
        let mut conversations = Vec::new();
        for c in h["conversations"].as_array().into_iter().flatten() {
            let chat_str = c["chat"].as_str()?;
            let chat: Jid = chat_str.parse().ok()?;
            let title = c["title"].as_str().map(ToOwned::to_owned);
            let mut messages = Vec::new();
            for (idx, m) in c["messages"].as_array().into_iter().flatten().enumerate() {
                let Some(id) = m["id"].as_str().map(ToOwned::to_owned) else {
                    continue;
                };
                let body = self.build_message_body(m, &chat, &id);
                let ts_secs = m["at_ms"].as_u64().map(|ms| ms / 1_000).unwrap_or(0);
                let is_from_me = m["from_me"] == true;
                let participant = m["sender"].as_str().map(ToOwned::to_owned);
                messages.push(wa::HistorySyncMsg {
                    message: Some(wa::WebMessageInfo {
                        key: Some(wa::MessageKey {
                            remote_jid: Some(bare_jid_string(&chat)),
                            from_me: Some(is_from_me),
                            id: Some(id),
                            participant: participant.clone(),
                        })
                        .into(),
                        message: Some(body).into(),
                        message_timestamp: Some(ts_secs),
                        participant,
                        push_name: m["name"].as_str().map(ToOwned::to_owned),
                        ..Default::default()
                    })
                    .into(),
                    msg_order_id: Some(idx as u64 + 1),
                });
            }
            conversations.push(wa::Conversation {
                id: bare_jid_string(&chat),
                name: title.clone(),
                display_name: title,
                messages,
                ..Default::default()
            });
        }
        let mut pushnames = Vec::new();
        if let Some(map) = h["pushnames"].as_object() {
            for (id, name) in map {
                if let Some(n) = name.as_str() {
                    pushnames.push(wa::Pushname {
                        id: Some(id.clone()),
                        pushname: Some(n.to_owned()),
                    });
                }
            }
        }
        let sync = wa::HistorySync {
            sync_type: wa::history_sync::HistorySyncType::InitialBootstrap,
            conversations,
            pushnames,
            ..Default::default()
        };
        let raw = sync.encode_to_vec();
        let compressed = zlib_store(&raw);
        Some(LazyHistorySync::new(
            Bytes::from(compressed),
            raw.len(),
            wa::history_sync::HistorySyncType::InitialBootstrap as i32,
            Some(1),
            Some(100),
        ))
    }

    fn build_channel_messages(&self, v: &Value) -> Option<Vec<ChannelMessage>> {
        let chat: Jid = v["channel"].as_str()?.parse().ok()?;
        if let Some(title) = v["title"].as_str() {
            self.channels
                .lock()
                .expect("channels")
                .insert(bare_jid_string(&chat), title.to_owned());
        }
        let mut out = Vec::new();
        for (idx, m) in v["messages"].as_array().into_iter().flatten().enumerate() {
            let Some(id) = m["id"].as_str().map(ToOwned::to_owned) else {
                continue;
            };
            let body = self.build_message_body(m, &chat, &id);
            out.push(ChannelMessage {
                channel_jid: chat.clone(),
                message_id: id,
                server_id: m["server_id"].as_u64().unwrap_or(idx as u64 + 1),
                timestamp_ms: m["at_ms"].as_u64().unwrap_or(0),
                is_sender: m["from_me"] == true,
                message: body,
            });
        }
        Some(out)
    }
}

/// Wraps `data` in a valid RFC 1950 zlib stream using uncompressed DEFLATE stored blocks.
fn zlib_store(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 6 + (data.len() / 65_535 + 1) * 5);
    out.extend_from_slice(&[0x78, 0x01]);
    let mut pos = 0;
    while pos < data.len() || pos == 0 {
        let end = (pos + 65_535).min(data.len());
        let chunk = &data[pos..end];
        let is_final = end == data.len();
        out.push(if is_final { 0x01 } else { 0x00 });
        let len = u16::try_from(chunk.len()).expect("chunk <= 65535");
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(chunk);
        pos = end;
        if is_final {
            break;
        }
    }
    let mut s1: u32 = 1;
    let mut s2: u32 = 0;
    for &b in data {
        s1 = (s1 + u32::from(b)) % 65_521;
        s2 = (s2 + s1) % 65_521;
    }
    out.extend_from_slice(&((s2 << 16) | s1).to_be_bytes());
    out
}

fn chrono_at(ms: i64) -> Option<whatsapp_rust::chrono::DateTime<whatsapp_rust::chrono::Utc>> {
    whatsapp_rust::chrono::DateTime::from_timestamp_millis(ms)
}

impl FakePhone {
    /// Shares the current socket slot so the reader thread can clear it on drop and swap it on reconnect.
    #[must_use]
    pub fn stream_slot(&self) -> Arc<Mutex<Option<TcpStream>>> {
        Arc::clone(&self.line)
    }

    fn send(&mut self, mut what: Value) -> Result<String, String> {
        let mut guard = self.line.lock().expect("fake phone stream");
        let Some(stream) = guard.as_mut() else {
            return Err(crate::transport::not_sent_err("the phone is disconnected"));
        };
        self.sent += 1;
        let id = format!("FAKE{:08}", self.sent);
        what["id"] = json!(id);
        writeln!(stream, "{what}").map_err(|e| format!("the phone is off: {e}"))?;
        Ok(id)
    }
}

impl WhatsAppTransport for FakePhone {
    fn own_jid(&self) -> Option<Jid> {
        self.own.clone()
    }

    fn send_text(
        &mut self,
        chat: &Jid,
        text: &str,
        context: Option<wa::ContextInfo>,
    ) -> Result<String, String> {
        let reply_to = context.as_ref().and_then(|c| c.stanza_id.clone());
        let mentions = context.map(|c| c.mentioned_jid).unwrap_or_default();
        self.send(json!({ "op": "text", "chat": bare_jid_string(chat), "text": text, "reply_to": reply_to, "mentions": mentions }))
    }

    fn send_reaction(
        &mut self,
        chat: &Jid,
        target_key: wa::MessageKey,
        emoji: &str,
    ) -> Result<String, String> {
        self.send(json!({ "op": "reaction", "chat": bare_jid_string(chat), "to": target_key.id, "emoji": emoji }))
    }

    fn send_chatstate(&mut self, chat: &Jid, state: ChatStateType) -> Result<(), String> {
        self.send(json!({ "op": "typing", "chat": bare_jid_string(chat), "state": state.as_str() }))
            .map(drop)
    }

    fn send_media(&mut self, chat: &Jid, items: &[PreparedMedia]) -> Result<Vec<String>, String> {
        let send = |i: &PreparedMedia| {
            self.send(json!({ "op": "media", "chat": bare_jid_string(chat), "kind": format!("{:?}", i.kind), "caption": i.caption, "bytes": i.bytes.len() }))
        };
        items.iter().map(send).collect()
    }

    fn send_sticker(&mut self, chat: &Jid, sticker: &PreparedSticker) -> Result<String, String> {
        self.send(
            json!({ "op": "sticker", "chat": bare_jid_string(chat), "bytes": sticker.bytes.len() }),
        )
    }

    fn send_poll(
        &mut self,
        chat: &Jid,
        question: &str,
        options: &[String],
        selectable_count: u32,
    ) -> Result<(String, Vec<u8>), String> {
        let id = self.send(json!({ "op": "poll", "chat": bare_jid_string(chat), "question": question, "options": options, "selectable": selectable_count }))?;
        Ok((id, vec![0; 32]))
    }

    fn mark_read(
        &mut self,
        chat: &Jid,
        _sender: Option<&Jid>,
        message_ids: &[String],
    ) -> Result<(), String> {
        self.send(json!({ "op": "read", "chat": bare_jid_string(chat), "messages": message_ids }))
            .map(drop)
    }

    fn edit_message(
        &mut self,
        chat: &Jid,
        original_id: &str,
        new_text: &str,
    ) -> Result<String, String> {
        self.send(json!({ "op": "edit", "chat": bare_jid_string(chat), "to": original_id, "text": new_text }))
    }

    fn revoke_message(
        &mut self,
        chat: &Jid,
        message_id: &str,
        _original_sender: Option<&Jid>,
    ) -> Result<(), String> {
        self.send(json!({ "op": "delete", "chat": bare_jid_string(chat), "to": message_id }))
            .map(drop)
    }

    fn get_group_participants(&mut self, group: &Jid) -> Result<Vec<Jid>, String> {
        let groups = self.groups.lock().expect("groups");
        Ok(groups
            .get(&bare_jid_string(group))
            .map(|g| g.1.clone())
            .unwrap_or_default())
    }

    fn group_title(&mut self, group: &Jid) -> Option<String> {
        let groups = self.groups.lock().expect("groups");
        groups.get(&bare_jid_string(group)).map(|g| g.0.clone())
    }

    fn channel_title(&mut self, channel: &Jid) -> Option<String> {
        let channels = self.channels.lock().expect("channels");
        channels.get(&bare_jid_string(channel)).cloned()
    }

    fn get_participating_groups(&mut self) -> Result<Vec<GroupSummary>, String> {
        let own = self.own.as_ref().map(|j| bare_jid_string(&j.to_non_ad()));
        let groups = self.groups.lock().expect("groups");
        Ok(groups
            .iter()
            .filter_map(|(id, (title, members, is_announcement, admins))| {
                let own_is_admin = own
                    .as_deref()
                    .is_some_and(|o| admins.iter().any(|a| bare_jid_string(&a.to_non_ad()) == o));
                Some(GroupSummary {
                    lids: Vec::new(),
                    jid: id.parse().ok()?,
                    title: title.clone(),
                    participants: members.clone(),
                    is_announcement: *is_announcement,
                    own_is_admin,
                    made_at_ms: 0,
                })
            })
            .collect())
    }

    fn fetch_message_history(
        &mut self,
        chat: &Jid,
        oldest_msg_id: &str,
        oldest_msg_from_me: bool,
        oldest_msg_timestamp_ms: i64,
        count: i32,
    ) -> Result<String, String> {
        self.send(json!({
            "op": "fetch_history",
            "chat": bare_jid_string(chat),
            "oldest_id": oldest_msg_id,
            "oldest_from_me": oldest_msg_from_me,
            "oldest_at_ms": oldest_msg_timestamp_ms,
            "count": count,
        }))
    }

    fn list_channels(&mut self) -> Result<Vec<ChannelInfo>, String> {
        let channels = self.channels.lock().expect("channels");
        Ok(channels
            .iter()
            .filter_map(|(id, title)| {
                Some(ChannelInfo {
                    jid: id.parse().ok()?,
                    title: title.clone(),
                })
            })
            .collect())
    }

    fn download_media(&mut self, message: &wa::Message) -> Result<Option<Vec<u8>>, String> {
        let base = message.get_base_message();
        let id = base
            .image_message
            .as_option()
            .and_then(|i| i.direct_path.clone())
            .or_else(|| {
                base.video_message
                    .as_option()
                    .and_then(|v| v.direct_path.clone())
            })
            .or_else(|| {
                base.audio_message
                    .as_option()
                    .and_then(|a| a.direct_path.clone())
            })
            .or_else(|| {
                base.document_message
                    .as_option()
                    .and_then(|d| d.direct_path.clone())
            })
            .or_else(|| {
                base.sticker_message
                    .as_option()
                    .and_then(|s| s.direct_path.clone())
            });
        Ok(id.and_then(|id| self.media.lock().expect("media").get(&id).cloned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn fake_phone_reports_certain_disconnect_uncertain_write_error_and_reconnects() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        let hello = json!({ "op": "serve" });
        let (mut phone, mut line) = call(&addr, &hello, None).expect("connect");
        let (server_sock1, _) = listener.accept().expect("accept 1");
        let chat: Jid = "6285100000001@s.whatsapp.net".parse().expect("jid");

        // Disconnected before sending (slot cleared after EOF) -> certain "nothing was sent".
        phone.stream_slot().lock().expect("slot").take();
        let err = phone.send_text(&chat, "hello", None).unwrap_err();
        assert!(
            err.starts_with(crate::transport::NOT_SENT_PREFIX),
            "expected not-sent prefix, got: {err}"
        );

        // Reconnect succeeds and restores sending.
        let new_stream = line.reconnect(&addr, &hello).expect("reconnect");
        let (server_sock2, _) = listener.accept().expect("accept 2");
        *phone.stream_slot().lock().expect("slot") = Some(new_stream);
        let id = phone
            .send_text(&chat, "after reconnect", None)
            .expect("send");
        assert!(id.starts_with("FAKE"));
        let mut reader = BufReader::new(server_sock2.try_clone().expect("clone"));
        let mut buf = String::new();
        reader.read_line(&mut buf).expect("read handshake");
        buf.clear();
        reader.read_line(&mut buf).expect("read msg");
        assert!(buf.contains("after reconnect"));

        // Closed peer while slot still holds socket -> error during write stays uncertain.
        drop(reader);
        drop(server_sock1);
        drop(server_sock2);
        let mut err_during = None;
        for _ in 0..50 {
            match phone.send_text(&chat, "probe", None) {
                Ok(_) => std::thread::sleep(std::time::Duration::from_millis(5)),
                Err(err) => {
                    err_during = Some(err);
                    break;
                }
            }
        }
        let err_during = err_during.expect("expected write error after peer closed");
        assert!(
            !err_during.starts_with(crate::transport::NOT_SENT_PREFIX),
            "write error while connected must stay uncertain, got: {err_during}"
        );
    }
}
