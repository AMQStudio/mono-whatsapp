//! Decoupled `WhatsAppTransport` abstraction with `LiveWhatsAppTransport` (over
//! `whatsapp_rust::Client`) and `OfflineWhatsAppTransport` for offline conformance & tests.

use std::collections::HashMap;
use std::sync::Arc;

use whatsapp_rust::client::ClientError;
use whatsapp_rust::media::{self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
use whatsapp_rust::send::SendError;
use whatsapp_rust::upload::UploadOptions;
use whatsapp_rust::wacore::download::MediaType;
use whatsapp_rust::wacore::proto_helpers::{MessageBuilderExt, MessageExt};
use whatsapp_rust::wacore_binary::JidExt as _;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{ChatStateType, Client, Jid, RevokeType, buffa};

use crate::types::{MediaKind, bare_jid_string};

/// How a failure begins when the plugin knows for certain that nothing was sent.
pub const NOT_SENT_PREFIX: &str = "nothing was sent";

/// Formats an error whose message certainly reached nobody before sending began.
pub(crate) fn not_sent_err(detail: impl std::fmt::Display) -> String {
    format!("{NOT_SENT_PREFIX}: {detail}")
}

/// Keeps the `nothing was sent` prefix only when `whatsapp-rust` failed before sending.
pub(crate) fn map_send_error(op: &str, err: SendError) -> String {
    match &err {
        SendError::NotLoggedIn
        | SendError::Client(ClientError::NotConnected | ClientError::NotLoggedIn) => {
            not_sent_err(format!("{op} failed: {err}"))
        }
        _ => format!("{op} failed: {err}"),
    }
}

/// Prepared media item ready for upload + dispatch.
#[derive(Debug, Clone)]
pub struct PreparedMedia {
    pub kind: MediaKind,
    pub bytes: Vec<u8>,
    pub mime_type: Option<String>,
    pub filename: Option<String>,
    pub caption: Option<String>,
    pub ptt: bool,
    pub duration_seconds: Option<u32>,
    pub gif_playback: Option<bool>,
    pub context_info: Option<Box<wa::ContextInfo>>,
}

/// Prepared WebP sticker ready for upload + dispatch.
#[derive(Debug, Clone)]
pub struct PreparedSticker {
    pub bytes: Vec<u8>,
    pub mime_type: Option<String>,
    pub is_animated: bool,
    pub context_info: Option<Box<wa::ContextInfo>>,
}

/// Summary of a WhatsApp group returned during connect backfill.
#[derive(Debug, Clone)]
pub struct GroupSummary {
    pub jid: Jid,
    pub title: String,
    pub participants: Vec<Jid>,
    /// The id that a mention of a member has, and the account with the phone number.
    pub lids: Vec<(Jid, Jid)>,
    /// `true` when only admins can send messages (including community announcement subgroups).
    pub is_announcement: bool,
    /// `true` when the linked own account is an admin or super-admin of this group.
    pub own_is_admin: bool,
    /// When the group was made; 0 when WhatsApp does not say.
    pub made_at_ms: u64,
}

/// Summary of a followed WhatsApp channel (newsletter).
#[derive(Debug, Clone)]
pub struct ChannelInfo {
    pub jid: Jid,
    pub title: String,
}

/// A message fetched from a WhatsApp channel (newsletter).
#[derive(Debug, Clone)]
pub struct ChannelMessage {
    pub channel_jid: Jid,
    pub message_id: String,
    pub server_id: u64,
    /// Unix timestamp in milliseconds.
    pub timestamp_ms: u64,
    pub is_sender: bool,
    pub message: wa::Message,
}

/// Transport abstraction isolating `whatsapp-rust` live network I/O from Waist-2 protocol logic.
pub trait WhatsAppTransport {
    /// Own logged-in bare JID if available.
    fn own_jid(&self) -> Option<Jid>;

    /// The other id of this account, which WhatsApp writes in groups.
    fn own_lid(&self) -> Option<Jid> {
        None
    }

    /// Sends a text message (optionally with `ContextInfo` for quote-reply / mentions).
    fn send_text(
        &mut self,
        chat: &Jid,
        text: &str,
        context: Option<wa::ContextInfo>,
    ) -> Result<String, String>;

    /// Sends an emoji reaction (`""` removes an existing reaction).
    fn send_reaction(
        &mut self,
        chat: &Jid,
        target_key: wa::MessageKey,
        emoji: &str,
    ) -> Result<String, String>;

    /// Sends a typing / recording / paused chatstate indicator.
    fn send_chatstate(&mut self, chat: &Jid, state: ChatStateType) -> Result<(), String>;

    /// Uploads and sends one or more media items sequentially, returning delivered message IDs.
    fn send_media(&mut self, chat: &Jid, items: &[PreparedMedia]) -> Result<Vec<String>, String>;

    /// Uploads and sends a WebP sticker.
    fn send_sticker(&mut self, chat: &Jid, sticker: &PreparedSticker) -> Result<String, String>;

    /// Creates and sends a poll, returning `(message_id, message_secret)`.
    fn send_poll(
        &mut self,
        chat: &Jid,
        question: &str,
        options: &[String],
        selectable_count: u32,
    ) -> Result<(String, Vec<u8>), String>;

    /// Sends read receipts for `message_ids`.
    fn mark_read(
        &mut self,
        chat: &Jid,
        sender: Option<&Jid>,
        message_ids: &[String],
    ) -> Result<(), String>;

    /// Edits a previously sent message.
    fn edit_message(
        &mut self,
        chat: &Jid,
        original_id: &str,
        new_text: &str,
    ) -> Result<String, String>;

    /// Revokes/deletes a message for everyone.
    fn revoke_message(
        &mut self,
        chat: &Jid,
        message_id: &str,
        original_sender: Option<&Jid>,
    ) -> Result<(), String>;

    /// Queries group participants for accurate `VisibleScope` audience construction.
    fn get_group_participants(&mut self, group: &Jid) -> Result<Vec<Jid>, String>;

    /// Downloads decrypted media bytes from an inbound WhatsApp message if downloadable.
    fn download_media(&mut self, message: &wa::Message) -> Result<Option<Vec<u8>>, String>;

    /// The name of a group as its members see it.
    fn group_title(&mut self, _group: &Jid) -> Option<String> {
        None
    }

    /// The name of a channel (newsletter) as its followers see it.
    fn channel_title(&mut self, _channel: &Jid) -> Option<String> {
        None
    }

    /// Returns all participating groups and their metadata (read-only).
    fn get_participating_groups(&mut self) -> Result<Vec<GroupSummary>, String> {
        Ok(Vec::new())
    }

    /// Returns all followed channels (newsletters) (read-only).
    fn list_channels(&mut self) -> Result<Vec<ChannelInfo>, String> {
        Ok(Vec::new())
    }

    /// Fetches recent messages from a followed channel (read-only).
    fn get_channel_messages(
        &mut self,
        _channel: &Jid,
        _count: u32,
    ) -> Result<Vec<ChannelMessage>, String> {
        Ok(Vec::new())
    }

    /// Subscribes to live updates for a followed channel (read-only).
    fn subscribe_channel_live(&mut self, _channel: &Jid) -> Result<(), String> {
        Ok(())
    }

    /// Requests older messages for `chat` on demand from the primary phone (PDO).
    fn fetch_message_history(
        &mut self,
        _chat: &Jid,
        _oldest_msg_id: &str,
        _oldest_msg_from_me: bool,
        _oldest_msg_timestamp_ms: i64,
        _count: i32,
    ) -> Result<String, String> {
        Err("on-demand history fetch not supported on this transport".to_owned())
    }

    /// Looks up the phone-number JID (`<digits>@s.whatsapp.net`) the client knows for a
    /// LID JID. `None` when no mapping is stored.
    fn phone_for_lid(&mut self, _lid: &Jid) -> Option<Jid> {
        None
    }
}

/// What a send gets back while the number is read only.
pub const READ_ONLY: &str = "this WhatsApp number is connected read only: nothing is sent from it";

/// The only way out of the plugin. While the number is read only, nothing passes: no message,
/// reaction, typing sign or read receipt.
#[derive(Debug, Default)]
pub struct Guarded<T> {
    inner: T,
    read_only: bool,
}

impl<T: WhatsAppTransport> Guarded<T> {
    #[must_use]
    pub const fn new(inner: T) -> Self {
        Self {
            inner,
            read_only: false,
        }
    }

    pub const fn set_read_only(&mut self, read_only: bool) {
        self.read_only = read_only;
    }

    #[must_use]
    pub const fn inner(&self) -> &T {
        &self.inner
    }

    fn out(&mut self) -> Result<&mut T, String> {
        if self.read_only {
            Err(READ_ONLY.to_owned())
        } else {
            Ok(&mut self.inner)
        }
    }
}

impl<T: WhatsAppTransport> WhatsAppTransport for Guarded<T> {
    fn own_jid(&self) -> Option<Jid> {
        self.inner.own_jid()
    }

    fn own_lid(&self) -> Option<Jid> {
        self.inner.own_lid()
    }

    fn send_text(
        &mut self,
        chat: &Jid,
        text: &str,
        context: Option<wa::ContextInfo>,
    ) -> Result<String, String> {
        self.out()?.send_text(chat, text, context)
    }

    fn send_reaction(
        &mut self,
        chat: &Jid,
        target_key: wa::MessageKey,
        emoji: &str,
    ) -> Result<String, String> {
        self.out()?.send_reaction(chat, target_key, emoji)
    }

    fn send_chatstate(&mut self, chat: &Jid, state: ChatStateType) -> Result<(), String> {
        self.out()?.send_chatstate(chat, state)
    }

    fn send_media(&mut self, chat: &Jid, items: &[PreparedMedia]) -> Result<Vec<String>, String> {
        self.out()?.send_media(chat, items)
    }

    fn send_sticker(&mut self, chat: &Jid, sticker: &PreparedSticker) -> Result<String, String> {
        self.out()?.send_sticker(chat, sticker)
    }

    fn send_poll(
        &mut self,
        chat: &Jid,
        question: &str,
        options: &[String],
        selectable_count: u32,
    ) -> Result<(String, Vec<u8>), String> {
        self.out()?
            .send_poll(chat, question, options, selectable_count)
    }

    fn mark_read(
        &mut self,
        chat: &Jid,
        sender: Option<&Jid>,
        message_ids: &[String],
    ) -> Result<(), String> {
        self.out()?.mark_read(chat, sender, message_ids)
    }

    fn edit_message(
        &mut self,
        chat: &Jid,
        original_id: &str,
        new_text: &str,
    ) -> Result<String, String> {
        self.out()?.edit_message(chat, original_id, new_text)
    }

    fn revoke_message(
        &mut self,
        chat: &Jid,
        message_id: &str,
        original_sender: Option<&Jid>,
    ) -> Result<(), String> {
        self.out()?
            .revoke_message(chat, message_id, original_sender)
    }

    fn get_group_participants(&mut self, group: &Jid) -> Result<Vec<Jid>, String> {
        self.inner.get_group_participants(group)
    }

    fn download_media(&mut self, message: &wa::Message) -> Result<Option<Vec<u8>>, String> {
        self.inner.download_media(message)
    }

    fn group_title(&mut self, group: &Jid) -> Option<String> {
        self.inner.group_title(group)
    }

    fn channel_title(&mut self, channel: &Jid) -> Option<String> {
        self.inner.channel_title(channel)
    }

    fn get_participating_groups(&mut self) -> Result<Vec<GroupSummary>, String> {
        self.inner.get_participating_groups()
    }

    fn list_channels(&mut self) -> Result<Vec<ChannelInfo>, String> {
        self.inner.list_channels()
    }

    fn get_channel_messages(
        &mut self,
        channel: &Jid,
        count: u32,
    ) -> Result<Vec<ChannelMessage>, String> {
        self.inner.get_channel_messages(channel, count)
    }

    fn subscribe_channel_live(&mut self, channel: &Jid) -> Result<(), String> {
        self.inner.subscribe_channel_live(channel)
    }

    fn fetch_message_history(
        &mut self,
        chat: &Jid,
        oldest_msg_id: &str,
        oldest_msg_from_me: bool,
        oldest_msg_timestamp_ms: i64,
        count: i32,
    ) -> Result<String, String> {
        self.inner.fetch_message_history(
            chat,
            oldest_msg_id,
            oldest_msg_from_me,
            oldest_msg_timestamp_ms,
            count,
        )
    }

    fn phone_for_lid(&mut self, lid: &Jid) -> Option<Jid> {
        self.inner.phone_for_lid(lid)
    }
}

/// Live WhatsApp Web E2EE transport backed by `Arc<whatsapp_rust::Client>`.
///
/// Must be called from a blocking context (e.g. `tokio::task::spawn_blocking` or
/// `tokio::task::block_in_place`) on a multi-threaded Tokio runtime.
pub struct LiveWhatsAppTransport {
    client: Arc<Client>,
    rt: tokio::runtime::Handle,
}

impl LiveWhatsAppTransport {
    /// Wraps an initialized `whatsapp_rust::Client` and Tokio runtime handle.
    #[must_use]
    pub fn new(client: Arc<Client>, rt: tokio::runtime::Handle) -> Self {
        Self { client, rt }
    }

    /// Borrows the underlying `whatsapp_rust::Client`.
    #[must_use]
    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    fn ensure_connected(&self) -> Result<(), String> {
        if !self.client.is_connected() {
            return Err(not_sent_err("WhatsApp is not connected"));
        }
        if !self.client.is_logged_in() {
            return Err(not_sent_err("WhatsApp is not logged in"));
        }
        Ok(())
    }
}

impl WhatsAppTransport for LiveWhatsAppTransport {
    fn own_jid(&self) -> Option<Jid> {
        self.client.pn().or_else(|| self.client.lid())
    }

    fn own_lid(&self) -> Option<Jid> {
        self.client.lid()
    }

    fn send_text(
        &mut self,
        chat: &Jid,
        text: &str,
        context: Option<wa::ContextInfo>,
    ) -> Result<String, String> {
        self.ensure_connected()?;
        let msg = match context {
            Some(ctx) => wa::Message::text_with_context(text, ctx),
            None => wa::Message::text(text),
        };
        let res = self
            .rt
            .block_on(self.client.send_message(chat.clone(), msg))
            .map_err(|e| map_send_error("send_message", e))?;
        Ok(res.message_id)
    }

    fn send_reaction(
        &mut self,
        chat: &Jid,
        target_key: wa::MessageKey,
        emoji: &str,
    ) -> Result<String, String> {
        self.ensure_connected()?;
        let res = self
            .rt
            .block_on(self.client.send_reaction(chat.clone(), target_key, emoji))
            .map_err(|e| map_send_error("send_reaction", e))?;
        Ok(res.message_id)
    }

    fn send_chatstate(&mut self, chat: &Jid, state: ChatStateType) -> Result<(), String> {
        self.rt
            .block_on(self.client.chatstate().send(chat, state))
            .map_err(|e| format!("chatstate send failed: {e}"))
    }

    fn send_media(&mut self, chat: &Jid, items: &[PreparedMedia]) -> Result<Vec<String>, String> {
        self.ensure_connected()?;
        let mut ids = Vec::with_capacity(items.len());
        for (idx, item) in items.iter().enumerate() {
            let media_type = match item.kind {
                MediaKind::Image => MediaType::Image,
                MediaKind::Video => MediaType::Video,
                MediaKind::Document => MediaType::Document,
                MediaKind::Audio | MediaKind::Voice => MediaType::Audio,
            };
            let upload = self
                .rt
                .block_on(self.client.upload(
                    item.bytes.clone(),
                    media_type,
                    UploadOptions::default(),
                ))
                .map_err(|e| {
                    if idx == 0 {
                        not_sent_err(format!("media upload failed: {e}"))
                    } else {
                        format!("media upload failed: {e}")
                    }
                })?;

            let msg = match item.kind {
                MediaKind::Image => media::image_message(
                    upload,
                    ImageOptions {
                        caption: item.caption.clone(),
                        mimetype: item.mime_type.clone(),
                        context_info: item.context_info.clone(),
                        ..Default::default()
                    },
                ),
                MediaKind::Video => media::video_message(
                    upload,
                    VideoOptions {
                        caption: item.caption.clone(),
                        mimetype: item.mime_type.clone(),
                        duration_seconds: item.duration_seconds,
                        gif_playback: item.gif_playback,
                        context_info: item.context_info.clone(),
                        ..Default::default()
                    },
                ),
                MediaKind::Document => media::document_message(
                    upload,
                    DocumentOptions {
                        mimetype: item.mime_type.clone(),
                        file_name: item.filename.clone(),
                        caption: item.caption.clone(),
                        context_info: item.context_info.clone(),
                        ..Default::default()
                    },
                ),
                MediaKind::Audio | MediaKind::Voice => media::audio_message(
                    upload,
                    AudioOptions {
                        mimetype: item.mime_type.clone(),
                        duration_seconds: item.duration_seconds,
                        ptt: Some(item.ptt || item.kind == MediaKind::Voice),
                        context_info: item.context_info.clone(),
                        ..Default::default()
                    },
                ),
            };
            let res = self
                .rt
                .block_on(self.client.send_message(chat.clone(), msg))
                .map_err(|e| {
                    if idx == 0 {
                        map_send_error("media send_message", e)
                    } else {
                        format!("media send_message failed: {e}")
                    }
                })?;
            ids.push(res.message_id);
        }
        Ok(ids)
    }

    fn send_sticker(&mut self, chat: &Jid, sticker: &PreparedSticker) -> Result<String, String> {
        self.ensure_connected()?;
        let upload = self
            .rt
            .block_on(self.client.upload(
                sticker.bytes.clone(),
                MediaType::Sticker,
                UploadOptions::default(),
            ))
            .map_err(|e| not_sent_err(format!("sticker upload failed: {e}")))?;
        let msg = wa::Message {
            sticker_message: buffa::MessageField::some(wa::message::StickerMessage {
                url: Some(upload.url),
                direct_path: Some(upload.direct_path),
                media_key: Some(upload.media_key.to_vec()),
                file_sha256: Some(upload.file_sha256.to_vec()),
                file_enc_sha256: Some(upload.file_enc_sha256.to_vec()),
                file_length: Some(upload.file_length),
                media_key_timestamp: Some(upload.media_key_timestamp),
                mimetype: Some(
                    sticker
                        .mime_type
                        .clone()
                        .unwrap_or_else(|| "image/webp".to_owned()),
                ),
                is_animated: Some(sticker.is_animated),
                context_info: sticker
                    .context_info
                    .clone()
                    .map(|ci| buffa::MessageField::some(*ci))
                    .unwrap_or_default(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let res = self
            .rt
            .block_on(self.client.send_message(chat.clone(), msg))
            .map_err(|e| map_send_error("sticker send_message", e))?;
        Ok(res.message_id)
    }

    fn send_poll(
        &mut self,
        chat: &Jid,
        question: &str,
        options: &[String],
        selectable_count: u32,
    ) -> Result<(String, Vec<u8>), String> {
        let (res, secret) = self
            .rt
            .block_on(
                self.client
                    .polls()
                    .create(chat.clone(), question, options, selectable_count),
            )
            .map_err(|e| format!("poll create failed: {e}"))?;
        Ok((res.message_id, secret))
    }

    fn mark_read(
        &mut self,
        chat: &Jid,
        sender: Option<&Jid>,
        message_ids: &[String],
    ) -> Result<(), String> {
        let id_refs: Vec<&str> = message_ids.iter().map(String::as_str).collect();
        self.rt
            .block_on(self.client.mark_as_read(chat, sender, &id_refs))
            .map_err(|e| format!("mark_as_read failed: {e}"))
    }

    fn edit_message(
        &mut self,
        chat: &Jid,
        original_id: &str,
        new_text: &str,
    ) -> Result<String, String> {
        self.rt
            .block_on(self.client.edit_message(
                chat.clone(),
                original_id,
                wa::Message::text(new_text),
            ))
            .map_err(|e| format!("edit_message failed: {e}"))
    }

    fn revoke_message(
        &mut self,
        chat: &Jid,
        message_id: &str,
        original_sender: Option<&Jid>,
    ) -> Result<(), String> {
        let revoke_type = match original_sender {
            Some(sender) if chat.is_group() => RevokeType::Admin {
                original_sender: sender.clone(),
            },
            _ => RevokeType::Sender,
        };
        self.rt
            .block_on(
                self.client
                    .revoke_message(chat.clone(), message_id, revoke_type),
            )
            .map_err(|e| format!("revoke_message failed: {e}"))
    }

    fn get_group_participants(&mut self, group: &Jid) -> Result<Vec<Jid>, String> {
        let meta = self
            .rt
            .block_on(self.client.groups().get_metadata(group))
            .map_err(|e| format!("get_metadata failed: {e}"))?;
        Ok(meta
            .participants
            .into_iter()
            .map(|p| p.phone_number.unwrap_or(p.jid).to_non_ad())
            .collect())
    }

    fn group_title(&mut self, group: &Jid) -> Option<String> {
        let meta = self.rt.block_on(self.client.groups().get_metadata(group));
        meta.ok().map(|m| m.subject).filter(|s| !s.is_empty())
    }

    fn channel_title(&mut self, channel: &Jid) -> Option<String> {
        let meta = self
            .rt
            .block_on(self.client.newsletter().get_metadata(channel));
        meta.ok().map(|m| m.name).filter(|s| !s.is_empty())
    }

    fn get_participating_groups(&mut self) -> Result<Vec<GroupSummary>, String> {
        let own_pn = self.client.pn().map(|j| bare_jid_string(&j.to_non_ad()));
        let own_lid = self.client.lid().map(|j| bare_jid_string(&j.to_non_ad()));
        let groups = self
            .rt
            .block_on(self.client.groups().get_participating())
            .map_err(|e| format!("get_participating failed: {e}"))?;
        Ok(groups
            .into_values()
            .map(|m| {
                let is_announcement = m.is_announcement || m.is_default_sub_group;
                let own_is_admin = m.participants.iter().any(|p| {
                    if !p.is_admin() {
                        return false;
                    }
                    let candidates = [Some(&p.jid), p.phone_number.as_ref(), p.lid.as_ref()];
                    candidates.into_iter().flatten().any(|j| {
                        let bare = bare_jid_string(&j.to_non_ad());
                        own_pn.as_deref() == Some(bare.as_str())
                            || own_lid.as_deref() == Some(bare.as_str())
                    })
                });
                GroupSummary {
                    jid: m.id.to_non_ad(),
                    title: m.subject,
                    lids: (m.participants.iter())
                        .filter_map(|p| {
                            let lid = p.lid.as_ref().unwrap_or(&p.jid);
                            let phone = p.phone_number.as_ref().unwrap_or(&p.jid);
                            (lid.is_lid() && phone.is_pn())
                                .then(|| (lid.to_non_ad(), phone.to_non_ad()))
                        })
                        .collect(),
                    participants: m
                        .participants
                        .into_iter()
                        .map(|p| p.phone_number.unwrap_or(p.jid).to_non_ad())
                        .collect(),
                    is_announcement,
                    own_is_admin,
                    made_at_ms: m.creation_time.unwrap_or(0).saturating_mul(1000),
                }
            })
            .collect())
    }

    fn list_channels(&mut self) -> Result<Vec<ChannelInfo>, String> {
        let list = self
            .rt
            .block_on(self.client.newsletter().list_subscribed())
            .map_err(|e| format!("list_subscribed failed: {e}"))?;
        Ok(list
            .into_iter()
            .map(|m| ChannelInfo {
                jid: m.jid.to_non_ad(),
                title: m.name,
            })
            .collect())
    }

    fn get_channel_messages(
        &mut self,
        channel: &Jid,
        count: u32,
    ) -> Result<Vec<ChannelMessage>, String> {
        let mut all = Vec::new();
        let mut before: Option<u64> = None;
        let max_pages = if count == 0 { 10 } else { 1 };
        let page_size = if count == 0 { 100 } else { count };
        for _ in 0..max_pages {
            let msgs = self
                .rt
                .block_on(
                    self.client
                        .newsletter()
                        .get_messages(channel.clone(), page_size, before),
                )
                .map_err(|e| format!("newsletter get_messages failed: {e}"))?;
            if msgs.is_empty() {
                break;
            }
            let min_server_id = msgs.iter().map(|m| m.server_id).min();
            for m in msgs {
                let Some(message) = m.message else {
                    continue;
                };
                let id = if m.message_id.is_empty() {
                    m.server_id.to_string()
                } else {
                    m.message_id
                };
                all.push(ChannelMessage {
                    channel_jid: channel.to_non_ad(),
                    message_id: id,
                    server_id: m.server_id,
                    timestamp_ms: m.timestamp.saturating_mul(1_000),
                    is_sender: m.is_sender,
                    message,
                });
            }
            if count != 0 || min_server_id == before {
                break;
            }
            before = min_server_id;
        }
        Ok(all)
    }

    fn subscribe_channel_live(&mut self, channel: &Jid) -> Result<(), String> {
        self.rt
            .block_on(
                self.client
                    .newsletter()
                    .subscribe_live_updates(channel.clone()),
            )
            .map(drop)
            .map_err(|e| format!("newsletter subscribe_live_updates failed: {e}"))
    }

    fn fetch_message_history(
        &mut self,
        chat: &Jid,
        oldest_msg_id: &str,
        oldest_msg_from_me: bool,
        oldest_msg_timestamp_ms: i64,
        count: i32,
    ) -> Result<String, String> {
        self.rt
            .block_on(self.client.fetch_message_history(
                chat,
                oldest_msg_id,
                oldest_msg_from_me,
                oldest_msg_timestamp_ms,
                count,
            ))
            .map_err(|e| format!("fetch_message_history failed: {e}"))
    }

    fn phone_for_lid(&mut self, lid: &Jid) -> Option<Jid> {
        if !lid.is_lid() {
            return None;
        }
        let entry = self
            .rt
            .block_on(self.client.get_lid_pn_entry(lid))
            .ok()
            .flatten()?;
        Some(Jid::pn(entry.phone_number.to_string()))
    }

    fn download_media(&mut self, message: &wa::Message) -> Result<Option<Vec<u8>>, String> {
        let base = message.get_base_message();
        if let Some(img) = base.image_message.as_option() {
            return self
                .rt
                .block_on(self.client.download(img))
                .map(Some)
                .map_err(|e| format!("image download failed: {e}"));
        }
        if let Some(vid) = base.video_message.as_option() {
            return self
                .rt
                .block_on(self.client.download(vid))
                .map(Some)
                .map_err(|e| format!("video download failed: {e}"));
        }
        if let Some(doc) = base.document_message.as_option() {
            return self
                .rt
                .block_on(self.client.download(doc))
                .map(Some)
                .map_err(|e| format!("document download failed: {e}"));
        }
        if let Some(aud) = base.audio_message.as_option() {
            return self
                .rt
                .block_on(self.client.download(aud))
                .map(Some)
                .map_err(|e| format!("audio download failed: {e}"));
        }
        if let Some(stk) = base.sticker_message.as_option() {
            return self
                .rt
                .block_on(self.client.download(stk))
                .map(Some)
                .map_err(|e| format!("sticker download failed: {e}"));
        }
        Ok(None)
    }
}

/// Recorded outbound action captured by [`OfflineWhatsAppTransport`] for deterministic testing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedOutboundAction {
    Text {
        chat: String,
        text: String,
        reply_to_message_id: Option<String>,
        mentions: Vec<String>,
    },
    Reaction {
        chat: String,
        target_id: String,
        emoji: String,
        from_me: Option<bool>,
        participant: Option<String>,
    },
    Chatstate {
        chat: String,
        state: String,
    },
    Media {
        chat: String,
        items: Vec<(MediaKind, usize, Option<String>, bool)>,
    },
    Sticker {
        chat: String,
        byte_len: usize,
        is_animated: bool,
    },
    Poll {
        chat: String,
        question: String,
        options: Vec<String>,
        selectable_count: u32,
    },
    MarkRead {
        chat: String,
        sender: Option<String>,
        message_ids: Vec<String>,
    },
    Edit {
        chat: String,
        original_id: String,
        new_text: String,
    },
    Revoke {
        chat: String,
        message_id: String,
        original_sender: Option<String>,
    },
}

/// Offline & test transport recording all outbound operations without network access.
#[derive(Debug, Default)]
pub struct OfflineWhatsAppTransport {
    pub own_jid: Option<Jid>,
    pub next_seq: u64,
    pub recorded: Vec<RecordedOutboundAction>,
    pub group_participants: HashMap<String, Vec<Jid>>,
    /// LID user part -> phone-number user part (offline stand-in for the client mapping).
    pub lid_to_phone: HashMap<String, String>,
    pub group_titles: HashMap<String, String>,
    pub channel_titles: HashMap<String, String>,
    pub channel_messages: HashMap<String, Vec<ChannelMessage>>,
    pub mock_media_bytes: Option<Vec<u8>>,
    pub fail_next_send: Option<String>,
}

impl OfflineWhatsAppTransport {
    /// Creates an empty [`OfflineWhatsAppTransport`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn next_msg_id(&mut self) -> String {
        self.next_seq = self.next_seq.saturating_add(1);
        format!("wa-offline-msg-{}", self.next_seq)
    }

    fn check_failure(&mut self) -> Result<(), String> {
        if let Some(err) = self.fail_next_send.take() {
            return Err(err);
        }
        Ok(())
    }
}

impl WhatsAppTransport for OfflineWhatsAppTransport {
    fn own_jid(&self) -> Option<Jid> {
        self.own_jid.clone()
    }

    fn send_text(
        &mut self,
        chat: &Jid,
        text: &str,
        context: Option<wa::ContextInfo>,
    ) -> Result<String, String> {
        self.check_failure()?;
        let pid = self.next_msg_id();
        self.recorded.push(RecordedOutboundAction::Text {
            chat: bare_jid_string(chat),
            text: text.to_owned(),
            reply_to_message_id: context.as_ref().and_then(|c| c.stanza_id.clone()),
            mentions: context
                .as_ref()
                .map(|c| c.mentioned_jid.clone())
                .unwrap_or_default(),
        });
        Ok(pid)
    }

    fn send_reaction(
        &mut self,
        chat: &Jid,
        target_key: wa::MessageKey,
        emoji: &str,
    ) -> Result<String, String> {
        self.check_failure()?;
        let pid = self.next_msg_id();
        self.recorded.push(RecordedOutboundAction::Reaction {
            chat: bare_jid_string(chat),
            target_id: target_key.id.unwrap_or_default(),
            emoji: emoji.to_owned(),
            from_me: target_key.from_me,
            participant: target_key.participant,
        });
        Ok(pid)
    }

    fn send_chatstate(&mut self, chat: &Jid, state: ChatStateType) -> Result<(), String> {
        self.recorded.push(RecordedOutboundAction::Chatstate {
            chat: bare_jid_string(chat),
            state: state.as_str().to_owned(),
        });
        Ok(())
    }

    fn send_media(&mut self, chat: &Jid, items: &[PreparedMedia]) -> Result<Vec<String>, String> {
        self.check_failure()?;
        let mut pids = Vec::with_capacity(items.len());
        let mut summary = Vec::with_capacity(items.len());
        for item in items {
            pids.push(self.next_msg_id());
            summary.push((
                item.kind,
                item.bytes.len(),
                item.caption.clone(),
                item.ptt || item.kind == MediaKind::Voice,
            ));
        }
        self.recorded.push(RecordedOutboundAction::Media {
            chat: bare_jid_string(chat),
            items: summary,
        });
        Ok(pids)
    }

    fn send_sticker(&mut self, chat: &Jid, sticker: &PreparedSticker) -> Result<String, String> {
        self.check_failure()?;
        let pid = self.next_msg_id();
        self.recorded.push(RecordedOutboundAction::Sticker {
            chat: bare_jid_string(chat),
            byte_len: sticker.bytes.len(),
            is_animated: sticker.is_animated,
        });
        Ok(pid)
    }

    fn send_poll(
        &mut self,
        chat: &Jid,
        question: &str,
        options: &[String],
        selectable_count: u32,
    ) -> Result<(String, Vec<u8>), String> {
        self.check_failure()?;
        let pid = self.next_msg_id();
        self.recorded.push(RecordedOutboundAction::Poll {
            chat: bare_jid_string(chat),
            question: question.to_owned(),
            options: options.to_vec(),
            selectable_count,
        });
        Ok((pid, vec![0x42u8; 32]))
    }

    fn mark_read(
        &mut self,
        chat: &Jid,
        sender: Option<&Jid>,
        message_ids: &[String],
    ) -> Result<(), String> {
        self.check_failure()?;
        self.recorded.push(RecordedOutboundAction::MarkRead {
            chat: bare_jid_string(chat),
            sender: sender.map(bare_jid_string),
            message_ids: message_ids.to_vec(),
        });
        Ok(())
    }

    fn edit_message(
        &mut self,
        chat: &Jid,
        original_id: &str,
        new_text: &str,
    ) -> Result<String, String> {
        self.check_failure()?;
        let pid = self.next_msg_id();
        self.recorded.push(RecordedOutboundAction::Edit {
            chat: bare_jid_string(chat),
            original_id: original_id.to_owned(),
            new_text: new_text.to_owned(),
        });
        Ok(pid)
    }

    fn revoke_message(
        &mut self,
        chat: &Jid,
        message_id: &str,
        original_sender: Option<&Jid>,
    ) -> Result<(), String> {
        self.check_failure()?;
        self.recorded.push(RecordedOutboundAction::Revoke {
            chat: bare_jid_string(chat),
            message_id: message_id.to_owned(),
            original_sender: original_sender.map(bare_jid_string),
        });
        Ok(())
    }

    fn get_group_participants(&mut self, group: &Jid) -> Result<Vec<Jid>, String> {
        Ok(self
            .group_participants
            .get(&bare_jid_string(group))
            .cloned()
            .unwrap_or_default())
    }

    fn download_media(&mut self, _message: &wa::Message) -> Result<Option<Vec<u8>>, String> {
        Ok(self.mock_media_bytes.clone())
    }

    fn group_title(&mut self, group: &Jid) -> Option<String> {
        self.group_titles.get(&bare_jid_string(group)).cloned()
    }

    fn channel_title(&mut self, channel: &Jid) -> Option<String> {
        self.channel_titles.get(&bare_jid_string(channel)).cloned()
    }

    fn get_participating_groups(&mut self) -> Result<Vec<GroupSummary>, String> {
        Ok(self
            .group_titles
            .iter()
            .filter_map(|(id, title)| {
                let jid: Jid = id.parse().ok()?;
                let participants = self.group_participants.get(id).cloned().unwrap_or_default();
                Some(GroupSummary {
                    lids: Vec::new(),
                    jid,
                    title: title.clone(),
                    participants,
                    is_announcement: false,
                    own_is_admin: true,
                    made_at_ms: 0,
                })
            })
            .collect())
    }

    fn list_channels(&mut self) -> Result<Vec<ChannelInfo>, String> {
        Ok(self
            .channel_titles
            .iter()
            .filter_map(|(id, title)| {
                Some(ChannelInfo {
                    jid: id.parse().ok()?,
                    title: title.clone(),
                })
            })
            .collect())
    }

    fn get_channel_messages(
        &mut self,
        channel: &Jid,
        count: u32,
    ) -> Result<Vec<ChannelMessage>, String> {
        let mut msgs = self
            .channel_messages
            .get(&bare_jid_string(channel))
            .cloned()
            .unwrap_or_default();
        if count > 0 && msgs.len() > count as usize {
            msgs.sort_by_key(|m| m.timestamp_ms);
            let skip = msgs.len() - count as usize;
            msgs = msgs.into_iter().skip(skip).collect();
        }
        Ok(msgs)
    }

    fn phone_for_lid(&mut self, lid: &Jid) -> Option<Jid> {
        if !lid.is_lid() {
            return None;
        }
        self.lid_to_phone
            .get(&lid.user.to_string())
            .map(|p| Jid::pn(p.clone()))
    }
}

#[cfg(test)]
mod certainty_tests {
    use super::*;

    #[test]
    fn maps_pre_send_disconnect_to_not_sent_and_keeps_post_send_uncertain() {
        assert!(
            map_send_error("send_message", SendError::NotLoggedIn).starts_with(NOT_SENT_PREFIX)
        );
        assert!(
            map_send_error("send_message", SendError::Client(ClientError::NotConnected))
                .starts_with(NOT_SENT_PREFIX)
        );
        assert!(
            map_send_error("send_message", SendError::Client(ClientError::NotLoggedIn))
                .starts_with(NOT_SENT_PREFIX)
        );
        let uncertain = map_send_error(
            "send_message",
            SendError::InvalidRequest("socket dropped after write".to_owned()),
        );
        assert!(
            !uncertain.starts_with(NOT_SENT_PREFIX),
            "post-send error must stay uncertain: {uncertain}"
        );
    }
}
