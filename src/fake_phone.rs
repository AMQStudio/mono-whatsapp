//! Test builds only (feature `fake-phone`): a phone at the end of a local socket instead of
//! WhatsApp's servers. Everything behind [`WhatsAppTransport`] and [`InboundMessage`] is the same
//! code that people run. One JSON object a line; `WHATSAPP_FAKE_PHONE` is the address.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use whatsapp_rust::types::events::InboundMessage;
use whatsapp_rust::types::message::{MessageInfo, MessageSource};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{ChatStateType, Jid};

use crate::transport::{PreparedMedia, PreparedSticker, WhatsAppTransport};
use crate::types::bare_jid_string;

pub const ENV_ADDRESS: &str = "WHATSAPP_FAKE_PHONE";

type Groups = Arc<Mutex<HashMap<String, (String, Vec<Jid>)>>>;

/// What the phone tells the plugin.
pub enum FromPhone {
    Qr(String),
    Code(String),
    Linked(Jid),
    Message(Box<InboundMessage>),
    LoggedOut,
}

pub struct FakePhone {
    line: TcpStream,
    own: Option<Jid>,
    sent: u64,
    groups: Groups,
    media: Arc<Mutex<HashMap<String, Vec<u8>>>>,
}

pub struct PhoneLine {
    lines: std::io::Lines<BufReader<TcpStream>>,
    groups: Groups,
    media: Arc<Mutex<HashMap<String, Vec<u8>>>>,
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
    let (groups, media) = (Groups::default(), Arc::default());
    Ok((
        FakePhone {
            line,
            own,
            sent: 0,
            groups: Arc::clone(&groups),
            media: Arc::clone(&media),
        },
        PhoneLine {
            lines: reader.lines(),
            groups,
            media,
        },
    ))
}

impl PhoneLine {
    /// Waits for the next thing that happens on the phone; `None` when it hung up.
    pub fn next(&mut self) -> Option<FromPhone> {
        loop {
            let v: Value = serde_json::from_str(&self.lines.next()?.ok()?).ok()?;
            let text = |k: &str| v[k].as_str().map(ToOwned::to_owned);
            if let Some(qr) = text("qr") {
                return Some(FromPhone::Qr(qr));
            } else if let Some(code) = text("code") {
                return Some(FromPhone::Code(code));
            } else if let Some(own) = text("linked") {
                return Some(FromPhone::Linked(own.parse().ok()?));
            } else if v["logged_out"] == true {
                return Some(FromPhone::LoggedOut);
            } else if let Some(id) = text("group") {
                let members = v["members"].as_array().into_iter().flatten();
                let members = members.filter_map(|m| m.as_str()?.parse().ok()).collect();
                let title = text("title").unwrap_or_default();
                self.groups
                    .lock()
                    .expect("groups")
                    .insert(id, (title, members));
            } else if v["message"].is_object() {
                return self
                    .message(&v["message"])
                    .map(|m| FromPhone::Message(Box::new(m)));
            }
        }
    }

    fn message(&self, m: &Value) -> Option<InboundMessage> {
        let text = |k: &str| m[k].as_str().map(ToOwned::to_owned);
        let chat: Jid = m["chat"].as_str()?.parse().ok()?;
        let id = text("id")?;
        let strings = |k: &str| {
            let list = m[k].as_array().into_iter().flatten();
            list.filter_map(|x| x.as_str().map(ToOwned::to_owned))
                .collect::<Vec<_>>()
        };
        let quoted = text("reply_to");
        let context = (quoted.is_some() || m["mentions"].is_array()).then(|| wa::ContextInfo {
            stanza_id: quoted,
            participant: text("reply_to_sender"),
            mentioned_jid: strings("mentions"),
            ..Default::default()
        });
        let message = if let Some(bytes) = text("image").and_then(|b| STANDARD.decode(b).ok()) {
            self.media
                .lock()
                .expect("media")
                .insert(id.clone(), bytes.clone());
            wa::Message {
                image_message: Some(wa::message::ImageMessage {
                    caption: text("text"),
                    mimetype: Some("image/jpeg".to_owned()),
                    file_length: Some(bytes.len() as u64),
                    direct_path: Some(id.clone()),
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
        };
        let mut info = MessageInfo {
            id,
            push_name: text("name").unwrap_or_default(),
            ..Default::default()
        };
        info.source = MessageSource {
            is_group: chat.to_string().ends_with("@g.us"),
            is_from_me: m["from_me"] == true,
            sender: m["sender"].as_str()?.parse().ok()?,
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
}

fn chrono_at(ms: i64) -> Option<whatsapp_rust::chrono::DateTime<whatsapp_rust::chrono::Utc>> {
    whatsapp_rust::chrono::DateTime::from_timestamp_millis(ms)
}

impl FakePhone {
    fn send(&mut self, mut what: Value) -> Result<String, String> {
        self.sent += 1;
        let id = format!("FAKE{:08}", self.sent);
        what["id"] = json!(id);
        writeln!(self.line, "{what}").map_err(|e| format!("the phone is off: {e}"))?;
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

    fn download_media(&mut self, message: &wa::Message) -> Result<Option<Vec<u8>>, String> {
        let id = message
            .image_message
            .as_option()
            .and_then(|i| i.direct_path.clone());
        Ok(id.and_then(|id| self.media.lock().expect("media").get(&id).cloned()))
    }
}
