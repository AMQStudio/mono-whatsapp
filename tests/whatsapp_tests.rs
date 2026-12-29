#![forbid(unsafe_code)]

use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use body_whatsapp::{
    CAP_APPROVAL_PROMPT, CAP_CHAT_DELETE, CAP_CHAT_EDIT, CAP_CHAT_MARK_READ, CAP_CHAT_REACT,
    CAP_CHAT_SEND_MEDIA, CAP_CHAT_SEND_POLL, CAP_CHAT_SEND_STICKER, CAP_CHAT_SPEAK,
    CAP_CHAT_TYPING, DEFAULT_BUBBLE_CAP, DEFAULT_SYSTEM_PLACE, INLINE_ATTACHMENT_CAP_BYTES,
    InboundAction, InboundTranslator, MediaKind, MemoryBlobLookup, MemoryBlobStager,
    OfflineWhatsAppTransport, PendingApprovalBinding, PendingApprovalPromptMap, READ_ONLY,
    RecordedOutboundAction, UnreadMessage, WhatsAppBody, WhatsAppPluginConfig,
    WhatsAppTransport as _, default_body_id, default_system_place, jid_to_actor, jid_to_place,
};
use monoharness_body_kit::{EchoRegistry, PersistentBodyRuntime};
use monoharness_body_sdk::{
    ActionCancelParams, ActionExecuteParams, ActionExecuteResult, ActionId, ActorId,
    ApprovalResolveParams, Audience, BlobPutParams, BodyDiscoverParams, BodyHandler,
    CURRENT_PROTOCOL_VERSION, CapabilityId, HAct, MetaValue, ModalitySlot, OpaquePayload,
    PerceptEmitParams, PlaceId, ReceiptOutcome, RpcId, StateQueryParams, StateQueryResult,
    StateQueryStatus, Taint, Time, Waist2ErrorCode, Waist2Headers, Waist2Method, Waist2Request,
    Waist2Response, sha256_hex, sort_capabilities,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use whatsapp_rust::chrono::{TimeZone as _, Utc};
use whatsapp_rust::wacore::poll::{compute_option_hash, encrypt_poll_vote_with_secret};
use whatsapp_rust::wacore::types::events::InboundMessage;
use whatsapp_rust::wacore::types::message::{MessageInfo, MessageSource};
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{ChatStateType, Jid, buffa};

fn exec_params(action_id: &str, cap: &str, place: &str, payload: Vec<u8>) -> ActionExecuteParams {
    ActionExecuteParams {
        headers: Waist2Headers::new(format!("idem-{action_id}")),
        action_id: ActionId::new(action_id),
        capability_id: CapabilityId::new(cap),
        places: vec![PlaceId::new(place)],
        audience: Audience::new([ActorId::new("wa:user:6281111111@s.whatsapp.net")]),
        payload: OpaquePayload::from_bytes(payload),
        timeout_ms: Some(5_000),
        h_act: None,
    }
}

fn inbound_msg(
    id: &str,
    chat: &str,
    sender: &str,
    is_group: bool,
    is_from_me: bool,
    ts_ms: i64,
    message: wa::Message,
) -> InboundMessage {
    let mut info = MessageInfo {
        id: id.to_owned(),
        timestamp: Utc.timestamp_millis_opt(ts_ms).unwrap(),
        ..Default::default()
    };
    info.source = MessageSource {
        chat: chat.parse().unwrap(),
        sender: sender.parse().unwrap(),
        is_group,
        is_from_me,
        ..Default::default()
    };
    InboundMessage::builder()
        .message(Arc::new(message))
        .info(Arc::new(info))
        .build()
}

#[test]
fn discover_returns_all_10_sorted_capabilities_with_hashes() {
    let mut body = WhatsAppBody::offline(default_body_id());
    let d1 = body
        .discover(BodyDiscoverParams {
            headers: Waist2Headers::new("disc-1"),
            body_id: None,
        })
        .unwrap();
    let d2 = body
        .discover(BodyDiscoverParams {
            headers: Waist2Headers::new("disc-2"),
            body_id: None,
        })
        .unwrap();

    assert_eq!(d1, d2);
    assert_eq!(d1.protocol_version, CURRENT_PROTOCOL_VERSION);
    assert_eq!(d1.places, vec![default_system_place()]);
    assert_eq!(d1.capabilities.len(), 10);

    let mut sorted = d1.capabilities.clone();
    sort_capabilities(&mut sorted);
    assert_eq!(d1.capabilities, sorted);

    let ids: Vec<&str> = d1.capabilities.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            CAP_APPROVAL_PROMPT,
            CAP_CHAT_DELETE,
            CAP_CHAT_EDIT,
            CAP_CHAT_MARK_READ,
            CAP_CHAT_REACT,
            CAP_CHAT_SEND_MEDIA,
            CAP_CHAT_SEND_POLL,
            CAP_CHAT_SEND_STICKER,
            CAP_CHAT_SPEAK,
            CAP_CHAT_TYPING,
        ]
    );
    for cap in &d1.capabilities {
        assert!(!cap.capability_schema_hash.as_str().is_empty());
    }
}

#[test]
fn chat_speak_emits_composing_paused_quote_mentions_and_splits_bubbles() {
    let mut body = WhatsAppBody::offline(default_body_id());
    body.set_now_ms(1_700_000_000_000);

    // 1. Structured JSON with quote + mentions
    let payload = json!({
        "text": "Hello @628999!",
        "reply_to_message_id": "orig-msg-1",
        "reply_to_participant": "wa:user:628999:3@s.whatsapp.net",
        "mentions": ["wa:user:628999:3@s.whatsapp.net"]
    });
    let res = body
        .execute(exec_params(
            "act-speak-1",
            CAP_CHAT_SPEAK,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&payload).unwrap(),
        ))
        .unwrap();
    assert!(res.accepted);
    let receipt = res.receipt.unwrap();
    assert_eq!(receipt.outcome, ReceiptOutcome::Done);
    assert_eq!(receipt.delivered_units, Some(1));

    assert_eq!(
        body.transport().recorded,
        vec![
            RecordedOutboundAction::Chatstate {
                chat: "1203630123456@g.us".to_owned(),
                state: "composing".to_owned(),
            },
            RecordedOutboundAction::Text {
                chat: "1203630123456@g.us".to_owned(),
                text: "Hello @628999!".to_owned(),
                reply_to_message_id: Some("orig-msg-1".to_owned()),
                mentions: vec!["628999@s.whatsapp.net".to_owned()],
            },
            RecordedOutboundAction::Chatstate {
                chat: "1203630123456@g.us".to_owned(),
                state: "paused".to_owned(),
            },
        ]
    );
    assert!(body.echo_registry().is_self_echo("wa-offline-msg-1"));

    // 2. Long text > 4096 splits into multiple bubbles
    let long_text = "word ".repeat(1_000); // 5000 bytes
    assert!(long_text.len() > DEFAULT_BUBBLE_CAP);
    let res2 = body
        .execute(exec_params(
            "act-speak-2",
            CAP_CHAT_SPEAK,
            "wa:dm:6281111111@s.whatsapp.net",
            long_text.into_bytes(),
        ))
        .unwrap();
    let r2 = res2.receipt.unwrap();
    assert_eq!(r2.outcome, ReceiptOutcome::Done);
    assert_eq!(r2.delivered_units, Some(2));
    assert!(body.echo_registry().is_self_echo("wa-offline-msg-2"));
    assert!(body.echo_registry().is_self_echo("wa-offline-msg-3"));
}

#[test]
fn chat_react_typing_mark_read_edit_delete_and_poll() {
    let mut body = WhatsAppBody::offline(default_body_id());

    // React add & remove
    let r1 = body
        .execute(exec_params(
            "act-react-add",
            CAP_CHAT_REACT,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({
                "message_id": "msg-target-1",
                "emoji": "🔥",
                "from_me": false
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(r1.receipt.unwrap().outcome, ReceiptOutcome::Done);

    let r2 = body
        .execute(exec_params(
            "act-react-rm",
            CAP_CHAT_REACT,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "message_id": "msg-target-2",
                "emoji": "",
                "participant": "wa:user:6282222222:1@s.whatsapp.net"
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(r2.receipt.unwrap().outcome, ReceiptOutcome::Done);

    // Typing
    let t1 = body
        .execute(exec_params(
            "act-typing",
            CAP_CHAT_TYPING,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({ "state": "recording" })).unwrap(),
        ))
        .unwrap();
    assert_eq!(t1.receipt.unwrap().outcome, ReceiptOutcome::Done);

    // Poll
    let p1 = body
        .execute(exec_params(
            "act-poll",
            CAP_CHAT_SEND_POLL,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "question": "Lunch?",
                "options": ["Sushi", "Ramen"],
                "selectable_count": 1
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(p1.receipt.unwrap().outcome, ReceiptOutcome::Done);
    assert!(body.poll_secrets().get("wa-offline-msg-3").is_some());

    // Mark read
    let mr = body
        .execute(exec_params(
            "act-read",
            CAP_CHAT_MARK_READ,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "message_ids": ["m1", "m2"],
                "sender": "wa:user:6282222222@s.whatsapp.net"
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(mr.receipt.unwrap().delivered_units, Some(2));

    // Edit
    let ed = body
        .execute(exec_params(
            "act-edit",
            CAP_CHAT_EDIT,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({
                "message_id": "wa-offline-msg-1",
                "text": "Edited hello!"
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(ed.receipt.unwrap().outcome, ReceiptOutcome::Done);

    // Delete (admin revoke in group)
    let del = body
        .execute(exec_params(
            "act-del",
            CAP_CHAT_DELETE,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "message_id": "bad-msg-9",
                "sender": "wa:user:6282222222@s.whatsapp.net"
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(del.receipt.unwrap().outcome, ReceiptOutcome::Done);

    assert_eq!(
        body.transport().recorded,
        vec![
            RecordedOutboundAction::Reaction {
                chat: "6281111111@s.whatsapp.net".to_owned(),
                target_id: "msg-target-1".to_owned(),
                emoji: "🔥".to_owned(),
                from_me: Some(false),
                participant: None,
            },
            RecordedOutboundAction::Reaction {
                chat: "1203630123456@g.us".to_owned(),
                target_id: "msg-target-2".to_owned(),
                emoji: String::new(),
                from_me: None,
                participant: Some("6282222222@s.whatsapp.net".to_owned()),
            },
            RecordedOutboundAction::Chatstate {
                chat: "6281111111@s.whatsapp.net".to_owned(),
                state: "recording".to_owned(),
            },
            RecordedOutboundAction::Poll {
                chat: "1203630123456@g.us".to_owned(),
                question: "Lunch?".to_owned(),
                options: vec!["Sushi".to_owned(), "Ramen".to_owned()],
                selectable_count: 1,
            },
            RecordedOutboundAction::MarkRead {
                chat: "1203630123456@g.us".to_owned(),
                sender: Some("6282222222@s.whatsapp.net".to_owned()),
                message_ids: vec!["m1".to_owned(), "m2".to_owned()],
            },
            RecordedOutboundAction::Edit {
                chat: "6281111111@s.whatsapp.net".to_owned(),
                original_id: "wa-offline-msg-1".to_owned(),
                new_text: "Edited hello!".to_owned(),
            },
            RecordedOutboundAction::Revoke {
                chat: "1203630123456@g.us".to_owned(),
                message_id: "bad-msg-9".to_owned(),
                original_sender: Some("6282222222@s.whatsapp.net".to_owned()),
            },
        ]
    );
}

#[test]
fn chat_send_media_single_multi_and_sticker() {
    let lookup = MemoryBlobLookup::default();
    lookup.insert("blob://sha256/abc", b"blob-doc-bytes".to_vec());

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    tmp.write_all(b"disk-voice-bytes").unwrap();
    tmp.flush().unwrap();

    let mut body = WhatsAppBody::offline(default_body_id()).with_blob_lookup(lookup);

    // 1. Single flat media attachment
    let single_res = body
        .execute(exec_params(
            "act-media-1",
            CAP_CHAT_SEND_MEDIA,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({
                "kind": "image",
                "bytes_base64": BASE64_STANDARD.encode(b"img-1"),
                "caption": "pic"
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(single_res.receipt.unwrap().delivered_units, Some(1));

    // 2. Multi-attachment batch mixing base64, blob_ref, and path
    let multi_res = body
        .execute(exec_params(
            "act-media-multi",
            CAP_CHAT_SEND_MEDIA,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "attachments": [
                    {
                        "kind": "video",
                        "bytes_base64": BASE64_STANDARD.encode(b"vid-bytes"),
                        "caption": "clip"
                    },
                    {
                        "kind": "document",
                        "blob_ref": "blob://sha256/abc",
                        "filename": "report.pdf",
                        "mime_type": "application/pdf"
                    },
                    {
                        "kind": "voice",
                        "path": tmp.path().to_str().unwrap(),
                        "duration_seconds": 4
                    }
                ]
            }))
            .unwrap(),
        ))
        .unwrap();
    let multi_rcpt = multi_res.receipt.unwrap();
    assert_eq!(multi_rcpt.outcome, ReceiptOutcome::Done);
    assert_eq!(multi_rcpt.delivered_units, Some(3));

    // 3. Sticker
    let stk_res = body
        .execute(exec_params(
            "act-sticker",
            CAP_CHAT_SEND_STICKER,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({
                "bytes_base64": BASE64_STANDARD.encode(b"RIFFWEBP"),
                "is_animated": true
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(stk_res.receipt.unwrap().delivered_units, Some(1));

    assert_eq!(
        body.transport().recorded,
        vec![
            RecordedOutboundAction::Media {
                chat: "6281111111@s.whatsapp.net".to_owned(),
                items: vec![(MediaKind::Image, 5, Some("pic".to_owned()), false)],
            },
            RecordedOutboundAction::Media {
                chat: "1203630123456@g.us".to_owned(),
                items: vec![
                    (MediaKind::Video, 9, Some("clip".to_owned()), false),
                    (MediaKind::Document, 14, None, false),
                    (MediaKind::Voice, 16, None, true),
                ],
            },
            RecordedOutboundAction::Sticker {
                chat: "6281111111@s.whatsapp.net".to_owned(),
                byte_len: 8,
                is_animated: true,
            },
        ]
    );
}

#[test]
fn inbound_filters_preboot_and_self_echo_and_normalizes_places_and_audiences() {
    let boot_ms = 1_700_000_100_000u64;
    let mut translator = InboundTranslator::new(boot_ms); // default 15s grace
    let mut transport = OfflineWhatsAppTransport::new();
    transport.group_participants.insert(
        "1203630123456@g.us".to_owned(),
        vec![
            "6281111111@s.whatsapp.net".parse().unwrap(),
            "6282222222@s.whatsapp.net".parse().unwrap(),
        ],
    );
    let mut echo = EchoRegistry::default();
    echo.register_echo(
        "echo-msg-1",
        ActionId::new("act-origin-99"),
        0,
        Time::from_millis(boot_ms),
    );
    let mut stager = MemoryBlobStager::default();

    // 1. Pre-boot customer message within 12h (boot - 30s) -> live, NOT history (wants an answer)
    let recent_offline = inbound_msg(
        "old-1",
        "6281111111:12@s.whatsapp.net",
        "6281111111:12@s.whatsapp.net",
        false,
        false,
        (boot_ms - 30_000) as i64,
        wa::Message {
            conversation: Some("customer wrote while asleep".to_owned()),
            ..Default::default()
        },
    );
    let recent_p = translator
        .translate_inbound(&recent_offline, &mut transport, &echo, &mut stager, "k1")
        .expect("offline customer <12h is emitted");
    let recent_json: Value = serde_json::from_slice(recent_p.payload.as_bytes()).unwrap();
    assert!(recent_json.get("history").is_none());
    assert_eq!(recent_p.addressees, vec![ActorId::new("soul")]);

    // 2. Owner message written on own phone (is_from_me) -> emitted with from_me: true, no addressees
    let from_me = inbound_msg(
        "me-1",
        "6281111111@s.whatsapp.net",
        "6289999999@s.whatsapp.net",
        false,
        true,
        (boot_ms + 1_000) as i64,
        wa::Message {
            conversation: Some("sent from my phone".to_owned()),
            ..Default::default()
        },
    );
    let from_me_p = translator
        .translate_inbound(&from_me, &mut transport, &echo, &mut stager, "k2")
        .expect("owner phone message is emitted");
    let from_me_json: Value = serde_json::from_slice(from_me_p.payload.as_bytes()).unwrap();
    assert_eq!(from_me_json["from_me"], true);
    assert!(from_me_json.get("history").is_none());
    assert!(from_me_p.addressees.is_empty());
    assert_eq!(
        from_me_p.actor.as_str(),
        "wa:user:6289999999@s.whatsapp.net"
    );
    assert!(
        from_me_p
            .audience
            .as_ref()
            .unwrap()
            .members
            .contains(&ActorId::new("wa:user:6281111111@s.whatsapp.net"))
    );

    // 3. EchoRegistry hit -> dropped
    let echo_hit = inbound_msg(
        "echo-msg-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            conversation: Some("bot echo".to_owned()),
            ..Default::default()
        },
    );
    assert!(
        translator
            .translate_inbound(&echo_hit, &mut transport, &echo, &mut stager, "k3")
            .is_none()
    );

    // 4. Live DM with device suffix + quote-reply to our echo-msg-1 + LID mention
    let reply_msg = inbound_msg(
        "in-dm-1",
        "6281111111:12@s.whatsapp.net",
        "6281111111:12@s.whatsapp.net",
        false,
        false,
        (boot_ms + 2_000) as i64,
        wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("replying to you".to_owned()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    stanza_id: Some("echo-msg-1".to_owned()),
                    mentioned_jid: vec!["99887766:2@lid".to_owned()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_dm = translator
        .translate_inbound(&reply_msg, &mut transport, &echo, &mut stager, "k4")
        .expect("live DM should translate");
    assert_eq!(p_dm.place.as_str(), "wa:dm:6281111111@s.whatsapp.net");
    assert_eq!(p_dm.actor.as_str(), "wa:user:6281111111@s.whatsapp.net");
    assert_eq!(p_dm.taint, Taint::Untrusted);
    assert_eq!(
        p_dm.correlation_id.as_ref().map(|c| c.as_str()),
        Some("act-origin-99")
    );
    assert_eq!(p_dm.named, vec![ActorId::new("wa:user:99887766@lid")]);
    assert!(!p_dm.audience.unwrap().is_empty());

    // 5. Group message populates non-empty audience from metadata cache + sender
    let grp_msg = inbound_msg(
        "in-grp-1",
        "1203630123456@g.us",
        "6283333333:4@s.whatsapp.net",
        true,
        false,
        (boot_ms + 3_000) as i64,
        wa::Message {
            conversation: Some("hi group".to_owned()),
            ..Default::default()
        },
    );
    let p_grp = translator
        .translate_inbound(&grp_msg, &mut transport, &echo, &mut stager, "k5")
        .expect("group msg should translate");
    assert_eq!(p_grp.place.as_str(), "wa:group:1203630123456@g.us");
    let aud = p_grp.audience.unwrap();
    assert!(aud.len() >= 3);
    assert!(aud.contains(&ActorId::new("wa:user:6281111111@s.whatsapp.net")));
    assert!(aud.contains(&ActorId::new("wa:user:6282222222@s.whatsapp.net")));
    assert!(aud.contains(&ActorId::new("wa:user:6283333333@s.whatsapp.net")));
}

#[test]
fn inbound_translates_media_staging_reactions_polls_locations_and_contacts() {
    let boot_ms = 1_700_000_200_000u64;
    let mut translator = InboundTranslator::new(boot_ms);
    let mut transport = OfflineWhatsAppTransport::new();
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();

    // 1. Large image (> 256 KiB) stages out-of-band via blob/put AttachmentHandle
    let big_bytes = vec![0xABu8; INLINE_ATTACHMENT_CAP_BYTES + 1024];
    transport.mock_media_bytes = Some(big_bytes.clone());
    let big_img = inbound_msg(
        "img-big",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            image_message: buffa::MessageField::some(wa::message::ImageMessage {
                caption: Some("big photo".to_owned()),
                mimetype: Some("image/jpeg".to_owned()),
                file_length: Some(big_bytes.len() as u64),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_img = translator
        .translate_inbound(&big_img, &mut transport, &echo, &mut stager, "m1")
        .unwrap();
    assert_eq!(p_img.attachments.len(), 1);
    assert_eq!(p_img.attachments[0].modality_slot, ModalitySlot::Image);
    assert_eq!(p_img.attachments[0].byte_len, big_bytes.len() as u64);
    let img_json: Value = serde_json::from_slice(p_img.payload.as_bytes()).unwrap();
    assert_eq!(img_json["media"]["custody"], "blob_ref");
    assert!(img_json["media"].get("bytes_base64").is_none());

    // 2. Small animated sticker (<= 256 KiB) travels inline
    transport.mock_media_bytes = Some(b"webp-small".to_vec());
    let stk = inbound_msg(
        "stk-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_100) as i64,
        wa::Message {
            sticker_message: buffa::MessageField::some(wa::message::StickerMessage {
                mimetype: Some("image/webp".to_owned()),
                is_animated: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_stk = translator
        .translate_inbound(&stk, &mut transport, &echo, &mut stager, "m2")
        .unwrap();
    assert!(p_stk.attachments.is_empty());
    let stk_json: Value = serde_json::from_slice(p_stk.payload.as_bytes()).unwrap();
    assert_eq!(stk_json["type"], "sticker");
    assert_eq!(stk_json["is_animated"], true);
    assert_eq!(stk_json["media"]["custody"], "inline_base64");

    // 3. Reaction
    let react = inbound_msg(
        "rx-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_200) as i64,
        wa::Message {
            reaction_message: buffa::MessageField::some(wa::message::ReactionMessage {
                key: buffa::MessageField::some(wa::MessageKey {
                    id: Some("target-99".to_owned()),
                    ..Default::default()
                }),
                text: Some("❤️".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_rx = translator
        .translate_inbound(&react, &mut transport, &echo, &mut stager, "m3")
        .unwrap();
    let rx_json: Value = serde_json::from_slice(p_rx.payload.as_bytes()).unwrap();
    assert_eq!(rx_json["type"], "reaction");
    assert_eq!(rx_json["emoji"], "❤️");
    assert_eq!(rx_json["removed"], false);

    // 4. Poll creation + encrypted poll vote decryption
    let secret = vec![0x77u8; 32];
    let poll_create = inbound_msg(
        "poll-1",
        "1203630123456@g.us",
        "6285555555@s.whatsapp.net",
        true,
        false,
        (boot_ms + 1_300) as i64,
        wa::Message {
            poll_creation_message_v3: buffa::MessageField::some(wa::message::PollCreationMessage {
                name: Some("Color?".to_owned()),
                options: vec![
                    wa::message::poll_creation_message::Option {
                        option_name: Some("Red".to_owned()),
                        ..Default::default()
                    },
                    wa::message::poll_creation_message::Option {
                        option_name: Some("Blue".to_owned()),
                        ..Default::default()
                    },
                ],
                selectable_options_count: Some(1),
                ..Default::default()
            }),
            message_context_info: buffa::MessageField::some(wa::MessageContextInfo {
                message_secret: Some(secret.clone()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let _ = translator
        .translate_inbound(&poll_create, &mut transport, &echo, &mut stager, "m4")
        .unwrap();

    let selected_hash = compute_option_hash("Blue").to_vec();
    let (enc_payload, iv) = encrypt_poll_vote_with_secret(
        &[selected_hash],
        &secret,
        "poll-1",
        "6285555555@s.whatsapp.net",
        "6284444444@s.whatsapp.net",
    )
    .unwrap();
    let poll_vote = inbound_msg(
        "vote-1",
        "1203630123456@g.us",
        "6284444444@s.whatsapp.net",
        true,
        false,
        (boot_ms + 1_400) as i64,
        wa::Message {
            poll_update_message: buffa::MessageField::some(wa::message::PollUpdateMessage {
                poll_creation_message_key: buffa::MessageField::some(wa::MessageKey {
                    remote_jid: Some("1203630123456@g.us".to_owned()),
                    id: Some("poll-1".to_owned()),
                    participant: Some("6285555555@s.whatsapp.net".to_owned()),
                    ..Default::default()
                }),
                vote: buffa::MessageField::some(wa::message::PollEncValue {
                    enc_payload: Some(enc_payload),
                    enc_iv: Some(iv.to_vec()),
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_vote = translator
        .translate_inbound(&poll_vote, &mut transport, &echo, &mut stager, "m5")
        .unwrap();
    let vote_json: Value = serde_json::from_slice(p_vote.payload.as_bytes()).unwrap();
    assert_eq!(vote_json["type"], "poll_vote");
    assert_eq!(vote_json["selected_options"], json!(["Blue"]));

    // 5. Location & Contact
    let loc = inbound_msg(
        "loc-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_500) as i64,
        wa::Message {
            location_message: buffa::MessageField::some(wa::message::LocationMessage {
                degrees_latitude: Some(-6.2),
                degrees_longitude: Some(106.8),
                name: Some("Jakarta".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_loc = translator
        .translate_inbound(&loc, &mut transport, &echo, &mut stager, "m6")
        .unwrap();
    let loc_json: Value = serde_json::from_slice(p_loc.payload.as_bytes()).unwrap();
    assert_eq!(loc_json["type"], "location");
    assert_eq!(loc_json["name"], "Jakarta");

    let contact = inbound_msg(
        "cnt-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_600) as i64,
        wa::Message {
            contact_message: buffa::MessageField::some(wa::message::ContactMessage {
                display_name: Some("Alice".to_owned()),
                vcard: Some("BEGIN:VCARD\nFN:Alice\nEND:VCARD".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_cnt = translator
        .translate_inbound(&contact, &mut transport, &echo, &mut stager, "m7")
        .unwrap();
    let cnt_json: Value = serde_json::from_slice(p_cnt.payload.as_bytes()).unwrap();
    assert_eq!(cnt_json["type"], "contact");
    assert_eq!(cnt_json["display_name"], "Alice");
}

#[test]
fn runtime_enforces_idempotency_crash_journal_isolation_errors_and_blobs() {
    let dir = TempDir::new().unwrap();
    let mut rt = PersistentBodyRuntime::new(Some(dir.path().to_path_buf()));
    let mut body = WhatsAppBody::offline(default_body_id());

    // 1. 3x idempotency_key replay -> single execution
    let req = Waist2Request::new(
        Some(RpcId::Int(1)),
        Waist2Method::ActionExecute,
        exec_params(
            "act-idem-1",
            CAP_CHAT_SPEAK,
            "wa:dm:6281111111@s.whatsapp.net",
            b"once".to_vec(),
        ),
    );
    let wire = serde_json::to_string(&req).unwrap();
    let r1 = rt.dispatch_line(&wire, &mut body).unwrap();
    let r2 = rt.dispatch_line(&wire, &mut body).unwrap();
    let r3 = rt.dispatch_line(&wire, &mut body).unwrap();
    assert_eq!(r1, r2);
    assert_eq!(r2, r3);
    assert_eq!(
        body.transport()
            .recorded
            .iter()
            .filter(|a| matches!(a, RecordedOutboundAction::Text { .. }))
            .count(),
        1
    );

    // 2. Restart recovers journal for state/query
    drop(rt);
    let mut rt2 = PersistentBodyRuntime::new(Some(dir.path().to_path_buf()));
    let mut body2 = WhatsAppBody::offline(default_body_id());
    let sq_req = Waist2Request::new(
        Some(RpcId::Int(2)),
        Waist2Method::StateQuery,
        StateQueryParams {
            headers: Waist2Headers::new("sq-1"),
            action_id: ActionId::new("act-idem-1"),
        },
    );
    let sq_resp: Waist2Response<StateQueryResult> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&sq_req).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        sq_resp.result.unwrap().status,
        StateQueryStatus::Terminal { .. }
    ));

    // 3. Unknown capability -> -32001 ERR_UNKNOWN_CAPABILITY
    let unk_req = Waist2Request::new(
        Some(RpcId::Int(3)),
        Waist2Method::ActionExecute,
        exec_params("act-unk", "wa.nope", DEFAULT_SYSTEM_PLACE, b"x".to_vec()),
    );
    let unk_resp: Waist2Response<ActionExecuteResult> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&unk_req).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        unk_resp.error.unwrap().code,
        Waist2ErrorCode::UnknownCapability.code()
    );

    // 4. Empty audience -> -32006 ERR_UNDECLARED_AUDIENCE
    let mut empty_aud = exec_params(
        "act-aud",
        CAP_CHAT_SPEAK,
        DEFAULT_SYSTEM_PLACE,
        b"x".to_vec(),
    );
    empty_aud.audience = Audience::empty();
    let aud_req = Waist2Request::new(Some(RpcId::Int(4)), Waist2Method::ActionExecute, empty_aud);
    let aud_resp: Waist2Response<ActionExecuteResult> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&aud_req).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        aud_resp.error.unwrap().code,
        Waist2ErrorCode::UndeclaredAudience.code()
    );

    // 5. Foreign place -> refused
    let foreign_req = Waist2Request::new(
        Some(RpcId::Int(5)),
        Waist2Method::ActionExecute,
        exec_params(
            "act-foreign",
            CAP_CHAT_SPEAK,
            "tck:foreign-place-999",
            b"x".to_vec(),
        ),
    );
    let foreign_resp: Waist2Response<ActionExecuteResult> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&foreign_req).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    let f_res = foreign_resp.result.unwrap();
    assert!(!f_res.accepted);
    assert_eq!(f_res.receipt.unwrap().outcome, ReceiptOutcome::Refused);

    // 6. Held action + approval/resolve
    let mut held_params = exec_params(
        "act-held",
        CAP_CHAT_DELETE,
        DEFAULT_SYSTEM_PLACE,
        b"hold".to_vec(),
    );
    held_params.h_act = Some(HAct::new("blake3:hold-01"));
    let held_req = Waist2Request::new(
        Some(RpcId::Int(6)),
        Waist2Method::ActionExecute,
        held_params,
    );
    let held_resp: Waist2Response<ActionExecuteResult> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&held_req).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        held_resp.result.unwrap().receipt.unwrap().outcome,
        ReceiptOutcome::Held
    );

    let approve_req = Waist2Request::new(
        Some(RpcId::Int(7)),
        Waist2Method::ApprovalResolve,
        ApprovalResolveParams {
            headers: Waist2Headers::new("app-1"),
            action_id: ActionId::new("act-held"),
            h_act: HAct::new("blake3:hold-01"),
            state_epoch: 1,
            approved: true,
            resolver: ActorId::new("per_owner"),
            resolved_at_ms: Time::from_millis(2_000),
            signature: None,
            out_of_band_channel: false,
            reason: None,
        },
    );
    let app_wire = serde_json::to_string(&approve_req).unwrap();
    let app_resp = rt2.dispatch_line(&app_wire, &mut body2).unwrap();
    assert!(app_resp.contains("\"applied\":true"));

    // 7. Corrupt blob/put -> -32005 ERR_HASH_MISMATCH
    let bad_blob = Waist2Request::new(
        Some(RpcId::Int(8)),
        Waist2Method::BlobPut,
        BlobPutParams {
            headers: Waist2Headers::new("blob-bad"),
            sha256: sha256_hex(b"expected"),
            byte_len: 3,
            inline_bytes: Some(OpaquePayload::from_bytes(b"bad".as_slice())),
        },
    );
    let blob_resp: Waist2Response<Value> = serde_json::from_str(
        &rt2.dispatch_line(&serde_json::to_string(&bad_blob).unwrap(), &mut body2)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        blob_resp.error.unwrap().code,
        Waist2ErrorCode::HashMismatch.code()
    );

    // 8. Delivery timing probe + cancel + jid helpers
    let mut probe = exec_params(
        "act-probe",
        CAP_CHAT_DELETE,
        DEFAULT_SYSTEM_PLACE,
        b"delivery-timing-probe".to_vec(),
    );
    probe.headers.meta.insert(
        "org.monoharness.delivery_probe".to_owned(),
        MetaValue::Bool(true),
    );
    let probe_res = body2.execute(probe).unwrap();
    let detail: Value =
        serde_json::from_str(probe_res.receipt.unwrap().detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["d_art_ms"], 0);
    assert_eq!(detail["working_cue_ms"], 1_000);
    assert_eq!(detail["progress_note_ms"], 10_000);

    let cancel_res = body2
        .cancel(ActionCancelParams {
            headers: Waist2Headers::new("cancel-1"),
            action_id: ActionId::new("act-speak-cancel"),
            reason: Some("stop".to_owned()),
        })
        .unwrap();
    assert!(cancel_res.cancelled);

    let lid_jid: Jid = "123456:4@lid".parse().unwrap();
    assert_eq!(jid_to_place(&lid_jid).as_str(), "wa:dm:123456@lid");
    assert_eq!(jid_to_actor(&lid_jid).as_str(), "wa:user:123456@lid");

    // 9. Foreign percept refused
    let foreign_percept = PerceptEmitParams {
        headers: Waist2Headers::new("p-foreign"),
        actor: ActorId::new("wa:user:1@s.whatsapp.net"),
        origin_actor: None,
        place: PlaceId::new("tck:foreign"),
        audience: Some(Audience::new([ActorId::new("wa:user:1@s.whatsapp.net")])),
        timestamp_ms: Time::from_millis(1),
        payload: OpaquePayload::from_bytes(b"hi".as_slice()),
        taint: Taint::Untrusted,
        addressees: Vec::new(),
        named: Vec::new(),
        orient: Vec::new(),
        reply_to: None,
        correlation_id: None,
        channel: None,
        delta_obs: None,
        channel_prediction: None,
        length: None,
        negative_flag: None,
        repair: None,
        continued_attention: None,
        f_modal: None,
        embeddings: Vec::new(),
        attachments: Vec::new(),
        dialogue_act_gap: None,
        peer_expertise_margin: None,
    };
    assert!(body2.on_percept(foreign_percept).is_err());
}

#[test]
fn plugin_config_auto_generates_and_reloads_customized_emojis_and_state_dir() {
    let dir = TempDir::new().unwrap();
    let cfg_path = dir.path().join("plugins").join("whatsapp.toml");
    let state_dir = dir.path().join("state");

    // 1. First run via load_or_init_at writes commented default whatsapp.toml
    assert!(!cfg_path.exists());
    let cfg1 = WhatsAppPluginConfig::load_or_init_at(&cfg_path).unwrap();
    assert!(cfg_path.exists());
    assert_eq!(cfg1, WhatsAppPluginConfig::default());
    assert_eq!(cfg1.version, 1);
    assert!(cfg1.auto_typing_on_speak);
    assert!(cfg1.auto_mark_read);
    assert_eq!(cfg1.history_grace_secs, 15);
    assert_eq!(cfg1.approve_emojis, vec!["👍", "✅"]);
    assert_eq!(cfg1.deny_emojis, vec!["👎", "❌"]);

    // Generated TOML parses back cleanly as default
    let raw_generated = std::fs::read_to_string(&cfg_path).unwrap();
    assert!(raw_generated.contains("approve_emojis"));
    assert_eq!(
        toml::from_str::<WhatsAppPluginConfig>(&raw_generated).unwrap(),
        WhatsAppPluginConfig::default()
    );

    // 2. Customize whatsapp.toml and reload on second run
    let customized = r#"
version = 1
auto_typing_on_speak = false
auto_mark_read = false
history_grace_secs = 30
approve_emojis = ["🚀", "🆗"]
deny_emojis = ["🛑", "🚫"]
"#;
    std::fs::write(&cfg_path, customized).unwrap();
    let cfg2 = WhatsAppPluginConfig::load_or_init_at(&cfg_path).unwrap();
    assert!(!cfg2.auto_typing_on_speak);
    assert!(!cfg2.auto_mark_read);
    assert_eq!(cfg2.history_grace_secs, 30);
    assert_eq!(cfg2.approve_emojis, vec!["🚀", "🆗"]);
    assert_eq!(cfg2.deny_emojis, vec!["🛑", "🚫"]);

    // 3. End-to-end binary launch with MONOHARNESS_PLUGIN_CONFIG & MONOHARNESS_PLUGIN_STATE_DIR:
    //    - auto-generates config file on first run
    //    - honors MONOHARNESS_PLUGIN_STATE_DIR for PersistentBodyRuntime state file
    //    - stdout remains strictly NDJSON Waist-2 frames only
    let bin_cfg_path = dir.path().join("env-run").join("whatsapp.toml");
    let discover_req = Waist2Request::new(
        Some(RpcId::Int(1)),
        Waist2Method::BodyDiscover,
        BodyDiscoverParams {
            headers: Waist2Headers::new("env-disc-1"),
            body_id: None,
        },
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_body-whatsapp"))
        .env("MONOHARNESS_PLUGIN_CONFIG", &bin_cfg_path)
        .env("MONOHARNESS_PLUGIN_STATE_DIR", &state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        writeln!(stdin, "{}", serde_json::to_string(&discover_req).unwrap()).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(bin_cfg_path.exists());
    assert!(state_dir.join("waist2_body_state.json").exists());

    let stdout_str = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = stdout_str.lines().collect();
    assert_eq!(lines.len(), 1);
    let resp: Waist2Response<Value> = serde_json::from_str(lines[0]).unwrap();
    assert!(resp.error.is_none());
    assert_eq!(
        resp.result.unwrap()["capabilities"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
}

#[test]
fn approval_prompt_renders_instructions_and_binds_message_id() {
    let custom_cfg = WhatsAppPluginConfig {
        approve_emojis: vec!["🚀".to_owned(), "👌".to_owned()],
        deny_emojis: vec!["🛑".to_owned()],
        ..WhatsAppPluginConfig::default()
    };
    let mut body = WhatsAppBody::offline(default_body_id()).with_config(custom_cfg);
    body.set_now_ms(1_700_000_500_000);

    // 1. Default configured emojis (customized via WhatsAppPluginConfig)
    let payload = json!({
        "action_id": "act-approve-1",
        "h_act": "blake3:act-hash-1",
        "state_epoch": 7,
        "capability_id": "fs.write",
        "target_places": ["fs:/tmp/demo.txt"],
        "summary": "Write 42 bytes to /tmp/demo.txt",
        "expires_at_ms": 1_700_000_560_000u64
    });
    let res = body
        .execute(exec_params(
            "act-prompt-1",
            CAP_APPROVAL_PROMPT,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&payload).unwrap(),
        ))
        .unwrap();
    assert!(res.accepted);
    let receipt = res.receipt.unwrap();
    assert_eq!(receipt.outcome, ReceiptOutcome::Done);
    let detail: Value = serde_json::from_str(receipt.detail.as_deref().unwrap()).unwrap();
    let prompt_msg_id = detail["prompt_message_id"].as_str().unwrap().to_owned();
    assert_eq!(prompt_msg_id, "wa-offline-msg-1");
    assert!(body.echo_registry().is_self_echo(&prompt_msg_id));

    match &body.transport().recorded[0] {
        RecordedOutboundAction::Text { chat, text, .. } => {
            assert_eq!(chat, "1203630123456@g.us");
            assert!(text.contains("act-approve-1"));
            assert!(text.contains("fs.write"));
            assert!(text.contains("Write 42 bytes to /tmp/demo.txt"));
            assert!(text.contains("fs:/tmp/demo.txt"));
            assert!(text.contains("React 🚀 / 👌 to approve or 🛑 to deny."));
        }
        other => panic!("expected Text outbound action, got {other:?}"),
    }

    let binding = body
        .pending_approvals()
        .get(&prompt_msg_id)
        .expect("prompt message_id must be bound");
    assert_eq!(
        binding,
        &PendingApprovalBinding {
            action_id: "act-approve-1".to_owned(),
            h_act: "blake3:act-hash-1".to_owned(),
            state_epoch: 7,
            approve_emojis: vec!["🚀".to_owned(), "👌".to_owned()],
            deny_emojis: vec!["🛑".to_owned()],
            expires_at_ms: 1_700_000_560_000,
        }
    );

    // 2. Per-request emoji override
    let override_payload = json!({
        "action_id": "act-approve-2",
        "h_act": "blake3:act-hash-2",
        "state_epoch": 8,
        "capability_id": "shell.exec",
        "summary": "Run diagnostic script",
        "expires_at_ms": 1_700_000_590_000u64,
        "approve_emojis": ["👍", "✅"],
        "deny_emojis": ["👎", "❌"]
    });
    let res2 = body
        .execute(exec_params(
            "act-prompt-2",
            CAP_APPROVAL_PROMPT,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&override_payload).unwrap(),
        ))
        .unwrap();
    assert_eq!(res2.receipt.unwrap().outcome, ReceiptOutcome::Done);
    match &body.transport().recorded[1] {
        RecordedOutboundAction::Text { text, .. } => {
            assert!(text.contains("React 👍 / ✅ to approve or 👎 / ❌ to deny."));
        }
        other => panic!("expected Text outbound action, got {other:?}"),
    }

    // 3. Invalid payload refused
    let bad_res = body
        .execute(exec_params(
            "act-prompt-bad",
            CAP_APPROVAL_PROMPT,
            "wa:dm:6281111111@s.whatsapp.net",
            serde_json::to_vec(&json!({
                "action_id": "",
                "h_act": "blake3:x",
                "state_epoch": 1,
                "capability_id": "chat.speak",
                "summary": "empty action_id",
                "expires_at_ms": 100
            }))
            .unwrap(),
        ))
        .unwrap();
    assert!(!bad_res.accepted);
    assert_eq!(bad_res.receipt.unwrap().outcome, ReceiptOutcome::Refused);

    // 4. Bounded FIFO eviction on PendingApprovalPromptMap
    let mut bounded = PendingApprovalPromptMap::new(2);
    for idx in 1..=3 {
        bounded.insert(
            format!("msg-{idx}"),
            PendingApprovalBinding {
                action_id: format!("act-{idx}"),
                h_act: format!("h-{idx}"),
                state_epoch: idx,
                approve_emojis: vec!["👍".to_owned()],
                deny_emojis: vec!["👎".to_owned()],
                expires_at_ms: 999,
            },
        );
    }
    assert_eq!(bounded.len(), 2);
    assert!(bounded.get("msg-1").is_none());
    assert!(bounded.get("msg-2").is_some());
    assert!(bounded.get("msg-3").is_some());
}

#[test]
fn inbound_reaction_translates_bound_approval_prompts_and_preserves_normal_reactions() {
    let boot_ms = 1_700_000_600_000u64;
    let mut body = WhatsAppBody::offline(default_body_id());
    body.set_now_ms(boot_ms + 100);

    // Dispatch approval.prompt with default emojis (👍/✅ approve, 👎/❌ deny)
    let prompt_res = body
        .execute(exec_params(
            "act-prompt-rx",
            CAP_APPROVAL_PROMPT,
            "wa:group:1203630123456@g.us",
            serde_json::to_vec(&json!({
                "action_id": "act-held-42",
                "h_act": "blake3:held-42",
                "state_epoch": 12,
                "capability_id": "net.fetch",
                "summary": "Fetch external webhook",
                "expires_at_ms": boot_ms + 60_000
            }))
            .unwrap(),
        ))
        .unwrap();
    let detail: Value =
        serde_json::from_str(prompt_res.receipt.unwrap().detail.as_deref().unwrap()).unwrap();
    let prompt_msg_id = detail["prompt_message_id"].as_str().unwrap().to_owned();

    let mut translator = InboundTranslator::new(boot_ms);
    let mut stager = MemoryBlobStager::default();

    let make_reaction = |id: &str, sender: &str, target_id: &str, emoji: &str, ts_offset: u64| {
        inbound_msg(
            id,
            "1203630123456@g.us",
            sender,
            true,
            false,
            (boot_ms + ts_offset) as i64,
            wa::Message {
                reaction_message: buffa::MessageField::some(wa::message::ReactionMessage {
                    key: buffa::MessageField::some(wa::MessageKey {
                        id: Some(target_id.to_owned()),
                        ..Default::default()
                    }),
                    text: Some(emoji.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
    };

    // 1. Approve with 👍 and ✅ (with device suffix normalized to bare JID)
    for (idx, emoji) in ["👍", "✅"].iter().enumerate() {
        let rx = make_reaction(
            &format!("rx-app-{idx}"),
            "6281111111:5@s.whatsapp.net",
            &prompt_msg_id,
            emoji,
            1_000 + idx as u64,
        );
        let (transport, echo_reg, pending) = body.inbound_context_mut();
        let action = translator
            .translate_inbound_action(
                &rx,
                transport,
                echo_reg,
                pending,
                &mut stager,
                format!("k-app-{idx}"),
            )
            .expect("approve reaction should translate");
        match action {
            InboundAction::ApprovalResolve(resolve) => {
                assert!(resolve.approved);
                assert_eq!(resolve.action_id, ActionId::new("act-held-42"));
                assert_eq!(resolve.h_act, HAct::new("blake3:held-42"));
                assert_eq!(resolve.state_epoch, 12);
                assert_eq!(
                    resolve.resolver,
                    ActorId::new("wa:user:6281111111@s.whatsapp.net")
                );
                assert_eq!(
                    resolve.resolved_at_ms,
                    Time::from_millis(boot_ms + 1_000 + idx as u64)
                );
            }
            other => panic!("expected ApprovalResolve, got {other:?}"),
        }
    }

    // 2. Deny with 👎 and ❌
    for (idx, emoji) in ["👎", "❌"].iter().enumerate() {
        let rx = make_reaction(
            &format!("rx-deny-{idx}"),
            "6282222222:2@s.whatsapp.net",
            &prompt_msg_id,
            emoji,
            2_000 + idx as u64,
        );
        let (transport, echo_reg, pending) = body.inbound_context_mut();
        let action = translator
            .translate_inbound_action(
                &rx,
                transport,
                echo_reg,
                pending,
                &mut stager,
                format!("k-deny-{idx}"),
            )
            .expect("deny reaction should translate");
        match action {
            InboundAction::ApprovalResolve(resolve) => {
                assert!(!resolve.approved);
                assert_eq!(resolve.action_id, ActionId::new("act-held-42"));
                assert_eq!(resolve.h_act, HAct::new("blake3:held-42"));
                assert_eq!(resolve.state_epoch, 12);
                assert_eq!(
                    resolve.resolver,
                    ActorId::new("wa:user:6282222222@s.whatsapp.net")
                );
            }
            other => panic!("expected ApprovalResolve, got {other:?}"),
        }
    }

    // 3. Unrelated emoji on approval prompt -> normal percept/emit
    let unrelated = make_reaction(
        "rx-other",
        "6281111111@s.whatsapp.net",
        &prompt_msg_id,
        "😂",
        3_000,
    );
    let (transport, echo_reg, pending) = body.inbound_context_mut();
    match translator
        .translate_inbound_action(
            &unrelated,
            transport,
            echo_reg,
            pending,
            &mut stager,
            "k-other",
        )
        .unwrap()
    {
        InboundAction::PerceptEmit(percept) => {
            let p_json: Value = serde_json::from_slice(percept.payload.as_bytes()).unwrap();
            assert_eq!(p_json["type"], "reaction");
            assert_eq!(p_json["emoji"], "😂");
        }
        other => panic!("expected PerceptEmit, got {other:?}"),
    }

    // 4. Empty emoji (reaction removal) on approval prompt -> normal percept/emit
    let removed = make_reaction(
        "rx-rm",
        "6281111111@s.whatsapp.net",
        &prompt_msg_id,
        "",
        3_100,
    );
    let (transport, echo_reg, pending) = body.inbound_context_mut();
    match translator
        .translate_inbound_action(&removed, transport, echo_reg, pending, &mut stager, "k-rm")
        .unwrap()
    {
        InboundAction::PerceptEmit(percept) => {
            let p_json: Value = serde_json::from_slice(percept.payload.as_bytes()).unwrap();
            assert_eq!(p_json["type"], "reaction");
            assert_eq!(p_json["removed"], true);
        }
        other => panic!("expected PerceptEmit, got {other:?}"),
    }

    // 5. Reaction with 👍 on a non-approval message -> normal percept/emit
    let normal = make_reaction(
        "rx-normal",
        "6281111111@s.whatsapp.net",
        "some-other-message-id",
        "👍",
        3_200,
    );
    let (transport, echo_reg, pending) = body.inbound_context_mut();
    match translator
        .translate_inbound_action(
            &normal,
            transport,
            echo_reg,
            pending,
            &mut stager,
            "k-normal",
        )
        .unwrap()
    {
        InboundAction::PerceptEmit(percept) => {
            let p_json: Value = serde_json::from_slice(percept.payload.as_bytes()).unwrap();
            assert_eq!(p_json["type"], "reaction");
            assert_eq!(p_json["emoji"], "👍");
            assert_eq!(p_json["target_message_id"], "some-other-message-id");
        }
        other => panic!("expected PerceptEmit, got {other:?}"),
    }
}

fn lid_inbound(
    chat: &str,
    sender: &str,
    alt: Option<&str>,
    is_group: bool,
    ts_ms: i64,
) -> InboundMessage {
    let mut info = MessageInfo {
        id: format!("lid-{ts_ms}"),
        timestamp: Utc.timestamp_millis_opt(ts_ms).unwrap(),
        ..Default::default()
    };
    info.source = MessageSource {
        chat: chat.parse().unwrap(),
        sender: sender.parse().unwrap(),
        sender_alt: alt.map(|a| a.parse().unwrap()),
        is_group,
        ..Default::default()
    };
    InboundMessage::builder()
        .message(Arc::new(wa::Message {
            conversation: Some("hello".to_owned()),
            ..Default::default()
        }))
        .info(Arc::new(info))
        .build()
}

#[test]
fn lid_dm_with_alternate_sender_uses_phone_account_and_reply_reaches_chat() {
    let boot_ms = 1_700_000_100_000u64;
    let mut translator = InboundTranslator::new(boot_ms);
    let mut transport = OfflineWhatsAppTransport::new();
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let msg = lid_inbound(
        "100000000000758@lid",
        "100000000000758@lid",
        Some("6280000000960@s.whatsapp.net"),
        false,
        (boot_ms + 1_000) as i64,
    );
    let p = translator
        .translate_inbound(&msg, &mut transport, &echo, &mut stager, "k")
        .expect("translates");
    assert_eq!(p.actor.as_str(), "wa:user:6280000000960@s.whatsapp.net");
    assert_eq!(p.place.as_str(), "wa:dm:6280000000960@s.whatsapp.net");
    assert!(
        p.audience
            .unwrap()
            .contains(&ActorId::new("wa:user:6280000000960@s.whatsapp.net"))
    );

    // Outbound chat.speak to that place goes to the phone-number chat.
    let mut body = WhatsAppBody::offline(default_body_id());
    body.set_now_ms(1_700_000_000_000);
    let res = body
        .execute(exec_params(
            "act-lid-reply",
            CAP_CHAT_SPEAK,
            p.place.as_str(),
            b"pong".to_vec(),
        ))
        .unwrap();
    assert!(res.accepted);
    assert!(body.transport().recorded.iter().any(|a| matches!(
        a,
        RecordedOutboundAction::Text { chat, text, .. }
            if chat == "6280000000960@s.whatsapp.net" && text == "pong"
    )));
}

#[test]
fn lid_dm_without_alternate_uses_stored_mapping_else_lid() {
    let boot_ms = 1_700_000_100_000u64;
    let mut translator = InboundTranslator::new(boot_ms);
    let mut transport = OfflineWhatsAppTransport::new();
    transport
        .lid_to_phone
        .insert("100000000000758".to_owned(), "6280000000960".to_owned());
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mapped = lid_inbound(
        "100000000000758@lid",
        "100000000000758@lid",
        None,
        false,
        (boot_ms + 1_000) as i64,
    );
    let p = translator
        .translate_inbound(&mapped, &mut transport, &echo, &mut stager, "k1")
        .unwrap();
    assert_eq!(p.actor.as_str(), "wa:user:6280000000960@s.whatsapp.net");
    assert_eq!(p.place.as_str(), "wa:dm:6280000000960@s.whatsapp.net");

    let unknown = lid_inbound(
        "999000111222@lid",
        "999000111222@lid",
        None,
        false,
        (boot_ms + 2_000) as i64,
    );
    let p = translator
        .translate_inbound(&unknown, &mut transport, &echo, &mut stager, "k2")
        .unwrap();
    assert_eq!(p.actor.as_str(), "wa:user:999000111222@lid");
    assert_eq!(p.place.as_str(), "wa:dm:999000111222@lid");
}

#[test]
fn lid_group_sender_and_participants_use_phone_accounts() {
    let boot_ms = 1_700_000_100_000u64;
    let mut translator = InboundTranslator::new(boot_ms);
    let mut transport = OfflineWhatsAppTransport::new();
    transport.group_participants.insert(
        "1203630123456@g.us".to_owned(),
        vec!["777888999@lid".parse().unwrap()],
    );
    transport
        .lid_to_phone
        .insert("777888999".to_owned(), "6282222222".to_owned());
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let msg = lid_inbound(
        "1203630123456@g.us",
        "100000000000758@lid",
        Some("6280000000960@s.whatsapp.net"),
        true,
        (boot_ms + 1_000) as i64,
    );
    let p = translator
        .translate_inbound(&msg, &mut transport, &echo, &mut stager, "k")
        .unwrap();
    assert_eq!(p.place.as_str(), "wa:group:1203630123456@g.us");
    assert_eq!(p.actor.as_str(), "wa:user:6280000000960@s.whatsapp.net");
    let aud = p.audience.unwrap();
    assert!(aud.contains(&ActorId::new("wa:user:6280000000960@s.whatsapp.net")));
    assert!(aud.contains(&ActorId::new("wa:user:6282222222@s.whatsapp.net")));
    assert!(!aud.contains(&ActorId::new("wa:user:100000000000758@lid")));
}

#[test]
fn status_json_reports_needs_pairing_without_a_session_and_opens_no_network() {
    let dir = TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_body-whatsapp"))
        .env("MONOHARNESS_PLUGIN_STATE_DIR", &state_dir)
        .env_remove("MONOHARNESS_PLUGIN_CONFIG")
        .args(["status", "--json"])
        .output()
        .expect("run status");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).expect("json on stdout");
    assert_eq!(v["ready"], json!(false));
    assert_eq!(v["needs"], json!(["pairing"]));
    // The command must not have created a session database.
    assert!(!state_dir.join("session.db").exists());
}

/// People are called what the owner calls them in the address book, before the name they gave
/// themselves, also where somebody mentions them.
#[test]
fn people_have_the_names_of_the_address_book() {
    let contact = body_whatsapp::ContactName {
        jids: vec!["6281111111@s.whatsapp.net".parse().unwrap()],
        name: "Bu Ratih".to_owned(),
        at_ms: 5,
    };
    let dir = tempfile::tempdir().expect("folder");
    let mut names = body_whatsapp::Contacts::load_from_dir(dir.path());
    names.learn(&contact);
    names.save();

    let boot_ms = 1_700_000_000_000;
    let mut translator = InboundTranslator::new(boot_ms);
    translator.contacts = body_whatsapp::Contacts::load_from_dir(dir.path());
    let mut transport = OfflineWhatsAppTransport::new();
    let (echo, mut stager) = (EchoRegistry::default(), MemoryBlobStager::default());
    let said = inbound_msg(
        "m-1",
        "1203630123456@g.us",
        "6281111111@s.whatsapp.net",
        true,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("@6281111111 dan @62811111119".to_owned()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    mentioned_jid: vec!["6281111111@s.whatsapp.net".to_owned()],
                    stanza_id: Some("OLD".to_owned()),
                    participant: Some("6281111111@s.whatsapp.net".to_owned()),
                    quoted_message: buffa::MessageField::some(wa::Message {
                        conversation: Some("jadi datang?".to_owned()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let percept = translator
        .translate_inbound(&said, &mut transport, &echo, &mut stager, "k")
        .expect("a message");
    let read = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).expect("json");
    let shown = read(percept.payload.as_bytes());
    assert_eq!(shown["sender_name"], "Bu Ratih");
    assert_eq!(shown["text"], "@Bu Ratih dan @62811111119");
    assert_eq!(
        shown["mentions"],
        json!([{ "name": "Bu Ratih", "me": false }])
    );
    assert_eq!(
        shown["quoted_from"],
        json!({ "name": "Bu Ratih", "me": false })
    );

    let (_, _, known) = translator
        .person_known(&contact, &mut transport)
        .expect("told");
    assert_eq!(known.place.as_str(), "wa:dm:6281111111@s.whatsapp.net");
    let known = read(known.payload.as_bytes());
    assert_eq!(
        (&known["type"], &known["sender_phone"], &known["history"]),
        (&json!("person"), &json!("+6281111111"), &json!(true))
    );
}

#[test]
fn inbound_sets_addressees_and_audience_for_dm_ambient_group_reply_and_mention() {
    let boot_ms = 1_700_000_500_000u64;
    let mut translator = InboundTranslator::new(boot_ms);
    let mut transport = OfflineWhatsAppTransport::new();
    transport.own_jid = Some("6289999999@s.whatsapp.net".parse().unwrap());
    transport.group_participants.insert(
        "1203630123456@g.us".to_owned(),
        vec![
            "6281111111@s.whatsapp.net".parse().unwrap(),
            "6289999999@s.whatsapp.net".parse().unwrap(),
        ],
    );
    let mut echo = EchoRegistry::default();
    echo.register_echo(
        "bot-echo-1",
        ActionId::new("act-bot-echo-1"),
        0,
        Time::from_millis(boot_ms),
    );
    let pending = PendingApprovalPromptMap::new(16);
    let mut stager = MemoryBlobStager::default();

    // 1. 1:1 DM via translate_inbound and translate_inbound_action -> addressees == ["soul"], audience includes "soul".
    let dm = inbound_msg(
        "dm-soul-1",
        "6281111111@s.whatsapp.net",
        "6281111111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            conversation: Some("hello bot".to_owned()),
            ..Default::default()
        },
    );
    let p_dm = translator
        .translate_inbound(&dm, &mut transport, &echo, &mut stager, "k-dm-1")
        .expect("DM should translate");
    assert_eq!(p_dm.addressees, vec![ActorId::new("soul")]);
    assert!(
        p_dm.audience
            .as_ref()
            .expect("DM audience present")
            .contains(&ActorId::new("soul"))
    );
    // The agent is `soul`, never the bot's own WhatsApp account (own_jid 6289999999).
    assert!(
        !p_dm
            .audience
            .as_ref()
            .expect("DM audience present")
            .contains(&ActorId::new("wa:user:6289999999@s.whatsapp.net"))
    );

    match translator
        .translate_inbound_action(
            &dm,
            &mut transport,
            &echo,
            &pending,
            &mut stager,
            "k-dm-action",
        )
        .expect("DM action should translate")
    {
        InboundAction::PerceptEmit(percept) => {
            assert_eq!(percept.addressees, vec![ActorId::new("soul")]);
            assert!(
                percept
                    .audience
                    .as_ref()
                    .expect("DM audience present")
                    .contains(&ActorId::new("soul"))
            );
        }
        other => panic!("expected PerceptEmit, got {other:?}"),
    }

    // 2. Ambient group message -> addressees is empty.
    let grp_ambient = inbound_msg(
        "grp-ambient-1",
        "1203630123456@g.us",
        "6281111111@s.whatsapp.net",
        true,
        false,
        (boot_ms + 2_000) as i64,
        wa::Message {
            conversation: Some("hey everyone".to_owned()),
            ..Default::default()
        },
    );
    let p_ambient = translator
        .translate_inbound(&grp_ambient, &mut transport, &echo, &mut stager, "k-grp-1")
        .expect("ambient group should translate");
    assert!(p_ambient.addressees.is_empty());

    // 3. Group message replying to a bot echo -> addressees == ["soul"].
    let grp_reply = inbound_msg(
        "grp-reply-1",
        "1203630123456@g.us",
        "6281111111@s.whatsapp.net",
        true,
        false,
        (boot_ms + 3_000) as i64,
        wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("following up".to_owned()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    stanza_id: Some("bot-echo-1".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let p_reply = translator
        .translate_inbound(&grp_reply, &mut transport, &echo, &mut stager, "k-grp-2")
        .expect("group reply to echo should translate");
    assert_eq!(p_reply.addressees, vec![ActorId::new("soul")]);

    // 4. Group message mentioning the bot JID (with device suffix) -> addressees == ["soul"].
    let grp_mention = inbound_msg(
        "grp-mention-1",
        "1203630123456@g.us",
        "6281111111@s.whatsapp.net",
        true,
        false,
        (boot_ms + 4_000) as i64,
        wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("@6289999999 help please".to_owned()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    mentioned_jid: vec!["6289999999:2@s.whatsapp.net".to_owned()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    match translator
        .translate_inbound_action(
            &grp_mention,
            &mut transport,
            &echo,
            &pending,
            &mut stager,
            "k-grp-3",
        )
        .expect("group mention action should translate")
    {
        InboundAction::PerceptEmit(percept) => {
            assert_eq!(percept.addressees, vec![ActorId::new("soul")]);
        }
        other => panic!("expected PerceptEmit, got {other:?}"),
    }
}

#[test]
fn a_read_only_number_is_read_and_nothing_leaves_it() {
    let config = WhatsAppPluginConfig {
        read_only: true,
        ..Default::default()
    };
    let mut phone = OfflineWhatsAppTransport::new();
    phone
        .group_titles
        .insert("123@g.us".to_owned(), "Kelas A".to_owned());
    let mut body = WhatsAppBody::new(default_body_id(), phone).with_config(config);

    let found = body
        .discover(BodyDiscoverParams {
            headers: Waist2Headers::new("disc"),
            body_id: None,
        })
        .unwrap();
    assert!(found.capabilities.is_empty(), "nothing is offered to do");

    // Also what gets past that is stopped at the only way out.
    let chat: Jid = "123@g.us".parse().unwrap();
    let out = body.transport_mut();
    assert_eq!(out.send_text(&chat, "hi", None), Err(READ_ONLY.to_owned()));
    assert!(
        out.send_reaction(&chat, wa::MessageKey::default(), "👍")
            .is_err()
    );
    assert!(out.send_chatstate(&chat, ChatStateType::Composing).is_err());
    assert!(out.mark_read(&chat, None, &["m".to_owned()]).is_err());
    assert!(out.edit_message(&chat, "m", "x").is_err());
    assert!(out.revoke_message(&chat, "m", None).is_err());
    assert!(out.send_media(&chat, &[]).is_err());
    assert!(out.send_poll(&chat, "?", &[], 1).is_err());

    let mut translator = InboundTranslator::new(1_000).with_read_only(true);
    let text = wa::Message {
        conversation: Some("Tugas bab 2 dikumpulkan Senin".to_owned()),
        ..Default::default()
    };
    for (chat, group) in [("123@g.us", true), ("628111@s.whatsapp.net", false)] {
        let message = inbound_msg(
            "m1",
            chat,
            "628111@s.whatsapp.net",
            group,
            false,
            2_000,
            text.clone(),
        );
        let (transport, echo, _) = body.inbound_context_mut();
        let percept = translator
            .translate_inbound(
                &message,
                transport,
                echo,
                &mut MemoryBlobStager::default(),
                "k",
            )
            .unwrap();
        assert!(percept.addressees.is_empty(), "nobody is asked to answer");
        let payload: serde_json::Value =
            serde_json::from_slice(percept.payload.as_bytes()).unwrap();
        assert_eq!(payload["chat_title"].as_str(), group.then_some("Kelas A"));
        assert_eq!(payload["listen_only"], true, "and it says so");
    }
    assert!(body.transport().recorded.is_empty());
}

#[test]
fn only_an_answered_chat_is_marked_read_and_markdown_becomes_whatsapp_text() {
    let mut body = WhatsAppBody::offline(default_body_id());
    let place = |number: &str| PlaceId::new(format!("wa:dm:{number}@s.whatsapp.net"));
    for (number, id) in [("628111", "A1"), ("628111", "A2"), ("628222", "B1")] {
        body.note_unread(
            place(number),
            UnreadMessage {
                chat: format!("{number}@s.whatsapp.net").parse().unwrap(),
                sender: None,
                id: id.to_owned(),
            },
        );
    }
    let text = "## Harga\n**Cuci AC** 75rb\n```\n**kode**\n```";
    body.execute(exec_params(
        "act-1",
        CAP_CHAT_SPEAK,
        "wa:dm:628111@s.whatsapp.net",
        serde_json::to_vec(&json!({ "text": text })).unwrap(),
    ))
    .unwrap();
    let recorded = &body.transport().recorded;
    let read: Vec<String> = recorded
        .iter()
        .filter_map(|action| match action {
            RecordedOutboundAction::MarkRead { message_ids, .. } => Some(message_ids.concat()),
            _ => None,
        })
        .collect();
    assert_eq!(read, ["A1", "A2"]);
    assert!(recorded.iter().any(|action| matches!(
        action,
        RecordedOutboundAction::Text { text, .. }
            if text.starts_with("*Harga*\n*Cuci AC* 75rb\n```\n**kode**")
    )));
}

fn zlib_store_test(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 11);
    out.extend_from_slice(&[0x78, 0x01, 0x01]);
    let len = u16::try_from(data.len()).unwrap();
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&(!len).to_le_bytes());
    out.extend_from_slice(data);
    let (mut s1, mut s2) = (1u32, 0u32);
    for &b in data {
        s1 = (s1 + u32::from(b)) % 65_521;
        s2 = (s2 + s1) % 65_521;
    }
    out.extend_from_slice(&((s2 << 16) | s1).to_be_bytes());
    out
}

#[test]
fn history_sync_orders_oldest_first_applies_limits_skips_media_and_dedups() {
    use body_whatsapp::EmittedLog;
    use whatsapp_rust::buffa::Message as _;
    use whatsapp_rust::bytes::Bytes;
    use whatsapp_rust::wacore::types::events::LazyHistorySync;

    let boot_ms: u64 = 1_760_000_000_000;
    let day_ms: u64 = 86_400_000;
    let group_jid = "120363001@g.us";
    let alice = "6281111111@s.whatsapp.net";
    let bob = "6282222222@s.whatsapp.net";

    let wmi_text =
        |id: &str, sender: &str, from_me: bool, ts_ms: u64, text: &str| wa::HistorySyncMsg {
            message: Some(wa::WebMessageInfo {
                key: Some(wa::MessageKey {
                    remote_jid: Some(group_jid.to_owned()),
                    from_me: Some(from_me),
                    id: Some(id.to_owned()),
                    participant: Some(sender.to_owned()),
                })
                .into(),
                message: Some(wa::Message {
                    conversation: Some(text.to_owned()),
                    ..Default::default()
                })
                .into(),
                message_timestamp: Some(ts_ms / 1_000),
                participant: Some(sender.to_owned()),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };

    let mut img_wmi = wa::WebMessageInfo {
        key: Some(wa::MessageKey {
            remote_jid: Some(group_jid.to_owned()),
            from_me: Some(false),
            id: Some("h-img".to_owned()),
            participant: Some(bob.to_owned()),
        })
        .into(),
        message: Some(wa::Message {
            image_message: Some(wa::message::ImageMessage {
                caption: Some("old photo".to_owned()),
                mimetype: Some("image/jpeg".to_owned()),
                file_length: Some(4096),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into(),
        message_timestamp: Some((boot_ms - 2 * day_ms) / 1_000),
        participant: Some(bob.to_owned()),
        reactions: vec![wa::Reaction {
            key: Some(wa::MessageKey {
                remote_jid: Some(group_jid.to_owned()),
                from_me: Some(false),
                id: Some("h-react".to_owned()),
                participant: Some(alice.to_owned()),
            })
            .into(),
            text: Some("🔥".to_owned()),
            sender_timestamp_ms: Some(i64::try_from(boot_ms - day_ms).unwrap()),
            ..Default::default()
        }],
        ..Default::default()
    };
    img_wmi.push_name = None; // Resolved from HistorySync.pushnames!

    let sync_proto = wa::HistorySync {
        sync_type: wa::history_sync::HistorySyncType::InitialBootstrap,
        conversations: vec![wa::Conversation {
            id: group_jid.to_owned(),
            name: Some("Tim Lapangan".to_owned()),
            messages: vec![
                // Deliberately newest-first + one message older than 30 days + one own message.
                wmi_text("h-too-old", alice, false, boot_ms - 40 * day_ms, "too old"),
                wmi_text("h-3", bob, true, boot_ms - day_ms, "siap"),
                wa::HistorySyncMsg {
                    message: Some(img_wmi).into(),
                    ..Default::default()
                },
                wmi_text("h-1", alice, false, boot_ms - 5 * day_ms, "halo"),
            ],
            ..Default::default()
        }],
        pushnames: vec![
            wa::Pushname {
                id: Some(alice.to_owned()),
                pushname: Some("Alice".to_owned()),
            },
            wa::Pushname {
                id: Some(bob.to_owned()),
                pushname: Some("Bob".to_owned()),
            },
        ],
        ..Default::default()
    };
    let raw = sync_proto.encode_to_vec();
    let lazy = LazyHistorySync::new(
        Bytes::from(zlib_store_test(&raw)),
        raw.len(),
        wa::history_sync::HistorySyncType::InitialBootstrap as i32,
        Some(1),
        Some(100),
    );

    let dir = tempfile::tempdir().unwrap();
    let mut emitted = EmittedLog::load_from_dir(dir.path());
    let mut transport = OfflineWhatsAppTransport::new();
    transport.own_jid = Some("6289999999@s.whatsapp.net".parse().unwrap());
    transport.mock_media_bytes = Some(vec![0xFF, 0xD8, 0xFF]); // Must NOT be downloaded for history!
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut translator = InboundTranslator::new(boot_ms).with_history(true, 30);

    let percepts = translator.translate_history_sync(
        &lazy,
        &mut transport,
        &echo,
        &mut emitted,
        &mut stager,
        "hist",
    );
    let payloads: Vec<Value> = percepts
        .iter()
        .map(|p| serde_json::from_slice(p.payload.as_bytes()).unwrap())
        .collect();

    // h-too-old dropped; h-1, h-img, h-react, h-3 emitted oldest-first per chat.
    let ids: Vec<&str> = payloads
        .iter()
        .map(|v| v["message_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["h-1", "h-img", "h-react", "h-3"]);

    // Common contract fields.
    assert_eq!(payloads[0]["history"], true);
    assert_eq!(payloads[0]["chat_kind"], "group");
    assert_eq!(payloads[0]["chat_title"], "Tim Lapangan");
    assert_eq!(payloads[0]["sender_name"], "Alice");
    assert!(payloads[0].get("from_me").is_none());
    assert!(percepts[0].addressees.is_empty());

    // Old media is metadata-only, never downloaded.
    assert_eq!(payloads[1]["type"], "media");
    assert_eq!(payloads[1]["kind"], "image");
    assert_eq!(payloads[1]["caption"], "old photo");
    assert_eq!(payloads[1]["mime_type"], "image/jpeg");
    assert_eq!(payloads[1]["media"]["custody"], "metadata_only");
    assert!(percepts[1].attachments.is_empty());

    // Reaction from WebMessageInfo.reactions.
    assert_eq!(payloads[2]["type"], "reaction");
    assert_eq!(payloads[2]["target_message_id"], "h-img");
    assert_eq!(payloads[2]["emoji"], "🔥");
    assert_eq!(payloads[2]["removed"], false);
    assert_eq!(payloads[2]["sender_name"], "Alice");

    // Own history message.
    assert_eq!(payloads[3]["from_me"], true);
    assert_eq!(payloads[3]["history"], true);
    assert_eq!(
        percepts[3].actor.as_str(),
        "wa:user:6289999999@s.whatsapp.net"
    );

    // Persist and reload emitted log -> zero duplicates on replay.
    emitted.flush().unwrap();
    let mut reloaded = EmittedLog::load_from_dir(dir.path());
    let dup = translator.translate_history_sync(
        &lazy,
        &mut transport,
        &echo,
        &mut reloaded,
        &mut stager,
        "hist2",
    );
    assert!(dup.is_empty());

    // history_days = 0 keeps everything WhatsApp delivers (no per-chat cap, no day cap).
    let mut unlimited_log = EmittedLog::in_memory();
    let mut unlimited = InboundTranslator::new(boot_ms).with_history(true, 0);
    let unlimited_batch = unlimited.translate_history_sync_batch(
        &lazy,
        &mut transport,
        &echo,
        &unlimited_log,
        &mut stager,
        "all",
    );
    let all_ids: Vec<String> = unlimited_batch
        .percepts
        .iter()
        .map(|(_, _, p)| {
            serde_json::from_slice::<Value>(p.payload.as_bytes()).unwrap()["message_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(all_ids, vec!["h-too-old", "h-1", "h-img", "h-react", "h-3"]);
    assert_eq!(unlimited_batch.oldest_per_chat.len(), 1);
    assert_eq!(unlimited_batch.oldest_per_chat[0].msg_id, "h-too-old");

    // Partial ack simulation: only record the first item, resume picks up from the rest.
    unlimited_log.record(
        &unlimited_batch.percepts[0].0,
        &unlimited_batch.percepts[0].1,
    );
    let resumed = unlimited.translate_history_sync_batch(
        &lazy,
        &mut transport,
        &echo,
        &unlimited_log,
        &mut stager,
        "res",
    );
    let resumed_ids: Vec<String> = resumed
        .percepts
        .iter()
        .map(|(_, _, p)| {
            serde_json::from_slice::<Value>(p.payload.as_bytes()).unwrap()["message_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(resumed_ids, vec!["h-1", "h-img", "h-react", "h-3"]);

    // history = false switches history off.
    let mut off_log = EmittedLog::in_memory();
    let mut disabled = InboundTranslator::new(boot_ms).with_history(false, 0);
    assert!(
        disabled
            .translate_history_sync(
                &lazy,
                &mut transport,
                &echo,
                &mut off_log,
                &mut stager,
                "off"
            )
            .is_empty()
    );
}

#[test]
fn offline_twelve_hour_rule_distinguishes_recent_customer_from_history() {
    let boot_ms: u64 = 1_760_000_000_000;
    let hour_ms: u64 = 3_600_000;
    let mut transport = OfflineWhatsAppTransport::new();
    transport.own_jid = Some("6289999999@s.whatsapp.net".parse().unwrap());
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut translator = InboundTranslator::new(boot_ms).with_history(true, 30);

    // 11h ago from customer -> NOT history, wants answer.
    let m_11h = inbound_msg(
        "c-11h",
        "628111@s.whatsapp.net",
        "628111@s.whatsapp.net",
        false,
        false,
        (boot_ms - 11 * hour_ms) as i64,
        wa::Message {
            conversation: Some("pagi".to_owned()),
            ..Default::default()
        },
    );
    let p_11h = translator
        .translate_inbound(&m_11h, &mut transport, &echo, &mut stager, "k1")
        .unwrap();
    let j_11h: Value = serde_json::from_slice(p_11h.payload.as_bytes()).unwrap();
    assert!(j_11h.get("history").is_none());
    assert_eq!(p_11h.addressees, vec![ActorId::new("soul")]);

    // 13h ago from customer -> IS history, no addressees.
    let m_13h = inbound_msg(
        "c-13h",
        "628111@s.whatsapp.net",
        "628111@s.whatsapp.net",
        false,
        false,
        (boot_ms - 13 * hour_ms) as i64,
        wa::Message {
            conversation: Some("semalam".to_owned()),
            ..Default::default()
        },
    );
    let p_13h = translator
        .translate_inbound(&m_13h, &mut transport, &echo, &mut stager, "k2")
        .unwrap();
    let j_13h: Value = serde_json::from_slice(p_13h.payload.as_bytes()).unwrap();
    assert_eq!(j_13h["history"], true);
    assert!(p_13h.addressees.is_empty());

    // 1h ago from owner phone (pre-boot) -> IS history + from_me, no addressees.
    let m_own = inbound_msg(
        "o-1h",
        "628111@s.whatsapp.net",
        "6289999999@s.whatsapp.net",
        false,
        true,
        (boot_ms - hour_ms) as i64,
        wa::Message {
            conversation: Some("sudah saya balas".to_owned()),
            ..Default::default()
        },
    );
    let p_own = translator
        .translate_inbound(&m_own, &mut transport, &echo, &mut stager, "k3")
        .unwrap();
    let j_own: Value = serde_json::from_slice(p_own.payload.as_bytes()).unwrap();
    assert_eq!(j_own["history"], true);
    assert_eq!(j_own["from_me"], true);
    assert!(p_own.addressees.is_empty());
}

#[test]
fn channels_are_read_only_and_never_offered_by_capabilities() {
    use body_whatsapp::{ChannelMessage, EmittedLog};
    use monoharness_body_sdk::BodyId;
    let boot_ms: u64 = 1_760_000_000_000;
    let ch_jid: Jid = "120363999@newsletter".parse().unwrap();
    let mut transport = OfflineWhatsAppTransport::new();
    transport
        .channel_titles
        .insert("120363999@newsletter".to_owned(), "Berita Mono".to_owned());
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut emitted = EmittedLog::in_memory();
    let mut translator = InboundTranslator::new(boot_ms).with_history(true, 30);

    let percepts = translator.translate_channel_messages(
        vec![
            ChannelMessage {
                channel_jid: ch_jid.clone(),
                message_id: "ch-2".to_owned(),
                server_id: 2,
                timestamp_ms: boot_ms + 1_000,
                is_sender: false,
                message: wa::Message {
                    conversation: Some("rilis baru".to_owned()),
                    ..Default::default()
                },
            },
            ChannelMessage {
                channel_jid: ch_jid.clone(),
                message_id: "ch-1".to_owned(),
                server_id: 1,
                timestamp_ms: boot_ms - 86_400_000,
                is_sender: false,
                message: wa::Message {
                    conversation: Some("rilis lama".to_owned()),
                    ..Default::default()
                },
            },
        ],
        &mut transport,
        &echo,
        &mut emitted,
        &mut stager,
        "ch",
    );
    assert_eq!(percepts.len(), 2);
    assert_eq!(
        percepts[0].place.as_str(),
        "wa:channel:120363999@newsletter"
    );
    assert!(percepts[0].addressees.is_empty());
    let j0: Value = serde_json::from_slice(percepts[0].payload.as_bytes()).unwrap();
    let j1: Value = serde_json::from_slice(percepts[1].payload.as_bytes()).unwrap();
    assert_eq!(j0["message_id"], "ch-1");
    assert_eq!(j0["chat_kind"], "channel");
    assert_eq!(j0["chat_title"], "Berita Mono");
    assert_eq!(j0["history"], true);
    assert_eq!(j1["message_id"], "ch-2");
    assert!(j1.get("history").is_none());

    // Body refuses to register or execute capabilities on a channel place.
    let mut body = WhatsAppBody::offline(BodyId::new("body-whatsapp"));
    body.register_place(PlaceId::new("wa:channel:120363999@newsletter"));
    let disc = body
        .discover(BodyDiscoverParams {
            headers: Waist2Headers::new("disc-ch"),
            body_id: None,
        })
        .unwrap();
    assert!(
        !disc
            .places
            .iter()
            .any(|p| p.as_str().starts_with("wa:channel:"))
    );
    assert!(disc.capabilities.iter().all(|c| {
        !c.places
            .iter()
            .any(|p| p.as_str().starts_with("wa:channel:"))
    }));
    let refused = body
        .execute(exec_params(
            "act-ch",
            CAP_CHAT_SPEAK,
            "wa:channel:120363999@newsletter",
            b"hi".to_vec(),
        ))
        .unwrap();
    assert_eq!(refused.receipt.unwrap().outcome, ReceiptOutcome::Refused);
}

#[test]
fn gif_and_contact_phone_follow_shared_payload_contract() {
    let boot_ms: u64 = 1_760_000_000_000;
    let mut transport = OfflineWhatsAppTransport::new();
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut translator = InboundTranslator::new(boot_ms);

    let gif = inbound_msg(
        "gif-1",
        "628111@s.whatsapp.net",
        "628111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            video_message: Some(wa::message::VideoMessage {
                mimetype: Some("video/mp4".to_owned()),
                gif_playback: Some(true),
                seconds: Some(3),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        },
    );
    let p_gif = translator
        .translate_inbound(&gif, &mut transport, &echo, &mut stager, "g1")
        .unwrap();
    let j_gif: Value = serde_json::from_slice(p_gif.payload.as_bytes()).unwrap();
    assert_eq!(j_gif["type"], "media");
    assert_eq!(j_gif["kind"], "gif");
    assert_eq!(j_gif["chat_kind"], "dm");

    let contact = inbound_msg(
        "ct-1",
        "628111@s.whatsapp.net",
        "628111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 2_000) as i64,
        wa::Message {
            contact_message: Some(wa::message::ContactMessage {
                display_name: Some("Budi".to_owned()),
                vcard: Some(
                    "BEGIN:VCARD\nVERSION:3.0\nFN:Budi\nTEL;type=CELL:+62812345678\nEND:VCARD"
                        .to_owned(),
                ),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        },
    );
    let p_ct = translator
        .translate_inbound(&contact, &mut transport, &echo, &mut stager, "c1")
        .unwrap();
    let j_ct: Value = serde_json::from_slice(p_ct.payload.as_bytes()).unwrap();
    assert_eq!(j_ct["type"], "contact");
    assert_eq!(j_ct["display_name"], "Budi");
    assert_eq!(j_ct["phone"], "+62812345678");
}

#[cfg(feature = "fake-phone")]
#[test]
fn fake_phone_supports_history_groups_channels_media_stickers_reactions_edits_revokes_and_from_me()
{
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use body_whatsapp::EmittedLog;
    use body_whatsapp::fake_phone::{FromPhone, call};
    use std::io::Write as _;
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let webp = b"RIFF\x18\x00\x00\x00WEBPVP8 \x0c\x00\x00\x00\x00\x00\x00\x00\x01\x00\x01\x00";
    let webp_b64 = STANDARD.encode(webp);
    let server = std::thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        let mut buf = [0u8; 256];
        let _ = std::io::Read::read(&mut sock, &mut buf);
        let lines = vec![
            json!({ "group": "1203631@g.us", "title": "Grup Uji", "members": ["6281@s.whatsapp.net"] }),
            json!({ "channel": "1203632@newsletter", "title": "Kanal Uji" }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "sender": "6281@s.whatsapp.net", "id": "m-stk", "sticker": webp_b64, "is_animated": false, "at_ms": 1_760_000_001_000i64 } }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "sender": "6281@s.whatsapp.net", "id": "m-vox", "voice": STANDARD.encode(b"ogg"), "seconds": 4, "at_ms": 1_760_000_002_000i64 } }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "sender": "6281@s.whatsapp.net", "id": "m-rct", "reaction": "👍", "target": "m-stk", "at_ms": 1_760_000_003_000i64 } }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "sender": "6281@s.whatsapp.net", "id": "m-edt", "edit": "diperbarui", "target": "m-stk", "at_ms": 1_760_000_004_000i64 } }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "sender": "6281@s.whatsapp.net", "id": "m-rev", "revoke": true, "target": "m-stk", "at_ms": 1_760_000_005_000i64 } }),
            json!({ "message": { "chat": "6281@s.whatsapp.net", "id": "m-own", "from_me": true, "text": "dari hp", "at_ms": 1_760_000_006_000i64 } }),
            json!({ "history": { "pushnames": { "6281@s.whatsapp.net": "Siti" }, "conversations": [{ "chat": "1203631@g.us", "title": "Grup Uji", "messages": [{ "id": "h-fp-1", "sender": "6281@s.whatsapp.net", "text": "arsip", "at_ms": 1_759_900_000_000i64 }] }] } }),
            json!({ "channel_messages": { "channel": "1203632@newsletter", "title": "Kanal Uji", "messages": [{ "id": "ch-fp-1", "text": "info", "at_ms": 1_760_000_007_000i64 }] } }),
        ];
        for l in lines {
            writeln!(sock, "{l}").unwrap();
        }
        sock.flush().unwrap();
    });

    let own: Jid = "6289@s.whatsapp.net".parse().unwrap();
    let (mut phone, mut line) = call(&addr, &json!({ "op": "serve" }), Some(own)).unwrap();
    let boot_ms = 1_760_000_000_000;
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut emitted = EmittedLog::in_memory();
    let mut tr = InboundTranslator::new(boot_ms).with_history(true, 30);

    let mut seen_types = Vec::new();
    let mut saw_history = false;
    let mut saw_channel = false;
    while let Some(ev) = line.next() {
        match ev {
            FromPhone::Channel { jid, title } => {
                tr.set_channel_title(&jid, title);
                saw_channel = true;
            }
            FromPhone::Message(m) => {
                let p = tr
                    .translate_inbound(&m, &mut phone, &echo, &mut stager, "fp")
                    .unwrap();
                let j: Value = serde_json::from_slice(p.payload.as_bytes()).unwrap();
                if j["type"] == "sticker" {
                    assert_eq!(j["mime_type"], "image/webp");
                    assert_eq!(j["media"]["custody"], "inline_base64");
                }
                if j["message_id"] == "m-vox" {
                    assert_eq!(j["kind"], "voice");
                    assert_eq!(j["seconds"], 4);
                }
                if j["message_id"] == "m-own" {
                    assert_eq!(j["from_me"], true);
                }
                seen_types.push(j["type"].as_str().unwrap().to_owned());
            }
            FromPhone::HistorySync(sync) => {
                let ps = tr.translate_history_sync(
                    &sync,
                    &mut phone,
                    &echo,
                    &mut emitted,
                    &mut stager,
                    "fph",
                );
                assert_eq!(ps.len(), 1);
                let j: Value = serde_json::from_slice(ps[0].payload.as_bytes()).unwrap();
                assert_eq!(j["history"], true);
                assert_eq!(j["chat_title"], "Grup Uji");
                assert_eq!(j["sender_name"], "Siti");
                let phone = j["sender_phone"].as_str().expect("sender_phone");
                assert!(phone.starts_with("+62") && !phone.contains('@'), "{phone}");
                saw_history = true;
            }
            FromPhone::ChannelMessages { messages } => {
                let ps = tr.translate_channel_messages(
                    messages,
                    &mut phone,
                    &echo,
                    &mut emitted,
                    &mut stager,
                    "fpc",
                );
                assert_eq!(ps.len(), 1);
                let j: Value = serde_json::from_slice(ps[0].payload.as_bytes()).unwrap();
                assert_eq!(j["chat_kind"], "channel");
                assert_eq!(j["chat_title"], "Kanal Uji");
            }
            _ => {}
        }
    }
    server.join().unwrap();
    assert!(saw_channel);
    assert!(saw_history);
    assert_eq!(
        seen_types,
        vec!["sticker", "media", "reaction", "edit", "revoke", "text"]
    );
}

#[test]
fn announcement_groups_read_with_flag_and_block_send_unless_admin() {
    use monoharness_body_sdk::BodyId;
    let boot_ms: u64 = 1_760_000_000_000;
    let ann_jid: Jid = "120363777@g.us".parse().unwrap();
    let ann_place = PlaceId::new("wa:group:120363777@g.us");
    let mut transport = OfflineWhatsAppTransport::new();
    transport
        .group_titles
        .insert("120363777@g.us".to_owned(), "Pengumuman Warga".to_owned());
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut tr = InboundTranslator::new(boot_ms);

    // Non-admin member: reads announcement: true, empty addressees, sending refused & hidden.
    tr.set_group_announcement(&ann_jid, true, false);
    let msg = inbound_msg(
        "ann-1",
        "120363777@g.us",
        "628111@s.whatsapp.net",
        true,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            conversation: Some("Besok kerja bakti".to_owned()),
            ..Default::default()
        },
    );
    let p = tr
        .translate_inbound(&msg, &mut transport, &echo, &mut stager, "a1")
        .unwrap();
    let j: Value = serde_json::from_slice(p.payload.as_bytes()).unwrap();
    assert_eq!(j["chat_kind"], "group");
    assert_eq!(j["chat_title"], "Pengumuman Warga");
    assert_eq!(j["announcement"], true);
    assert!(p.addressees.is_empty());

    let mut body = WhatsAppBody::offline(BodyId::new("body-whatsapp"));
    body.set_group_write_access(&ann_place, false);
    body.register_place(ann_place.clone());
    let disc = body
        .discover(BodyDiscoverParams {
            headers: Waist2Headers::new("disc-ann"),
            body_id: None,
        })
        .unwrap();
    assert!(!disc.places.contains(&ann_place));
    let refused = body
        .execute(exec_params(
            "act-ann-denied",
            CAP_CHAT_SPEAK,
            "wa:group:120363777@g.us",
            b"halo".to_vec(),
        ))
        .unwrap();
    assert_eq!(refused.receipt.unwrap().outcome, ReceiptOutcome::Refused);

    // Admin member: sending is allowed again.
    body.set_group_write_access(&ann_place, true);
    body.register_place(ann_place.clone());
    let ok = body
        .execute(exec_params(
            "act-ann-ok",
            CAP_CHAT_SPEAK,
            "wa:group:120363777@g.us",
            b"info admin".to_vec(),
        ))
        .unwrap();
    assert_eq!(ok.receipt.unwrap().outcome, ReceiptOutcome::Done);
}

#[test]
fn status_broadcast_and_on_demand_log_and_poll_retraction() {
    use body_whatsapp::OnDemandLog;
    use whatsapp_rust::wacore::poll::compute_option_hash;

    let boot_ms: u64 = 1_760_000_000_000;
    let mut transport = OfflineWhatsAppTransport::new();
    let echo = EchoRegistry::default();
    let mut stager = MemoryBlobStager::default();
    let mut tr = InboundTranslator::new(boot_ms);

    // status@broadcast is always dropped.
    let status = inbound_msg(
        "st-1",
        "status@broadcast",
        "628111@s.whatsapp.net",
        false,
        false,
        (boot_ms + 1_000) as i64,
        wa::Message {
            conversation: Some("my story".to_owned()),
            ..Default::default()
        },
    );
    assert!(
        tr.translate_inbound(&status, &mut transport, &echo, &mut stager, "st")
            .is_none()
    );

    // OnDemandLog persists requested chats across restarts (once per chat).
    let dir = tempfile::tempdir().unwrap();
    let mut od = OnDemandLog::load_from_dir(dir.path());
    assert!(!od.contains("628111@s.whatsapp.net"));
    assert!(od.record("628111@s.whatsapp.net"));
    assert!(!od.record("628111@s.whatsapp.net"));
    od.flush().unwrap();
    let od_reloaded = OnDemandLog::load_from_dir(dir.path());
    assert!(od_reloaded.contains("628111@s.whatsapp.net"));

    // Real poll vote encryption: select option, then retract (empty selected_options []).
    let secret = vec![0x11u8; 32];
    let creator = "628999@s.whatsapp.net";
    let voter = "628111@s.whatsapp.net";
    tr.poll_secrets.insert(
        "poll-1",
        body_whatsapp::CachedPoll {
            question: "Pilih?".to_owned(),
            options: vec!["A".to_owned(), "B".to_owned()],
            creator_jid: Some(creator.parse().unwrap()),
            message_secret: secret.clone(),
        },
    );
    let make_vote = |id: &str, selected: &[Vec<u8>]| {
        let (enc_payload, iv) =
            encrypt_poll_vote_with_secret(selected, &secret, "poll-1", creator, voter).unwrap();
        inbound_msg(
            id,
            voter,
            voter,
            false,
            false,
            (boot_ms + 2_000) as i64,
            wa::Message {
                poll_update_message: Some(wa::message::PollUpdateMessage {
                    poll_creation_message_key: Some(wa::MessageKey {
                        remote_jid: Some(voter.to_owned()),
                        from_me: Some(true),
                        id: Some("poll-1".to_owned()),
                        participant: None,
                    })
                    .into(),
                    vote: Some(wa::message::PollEncValue {
                        enc_payload: Some(enc_payload),
                        enc_iv: Some(iv.to_vec()),
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
    };
    let h_a = compute_option_hash("A").to_vec();
    let p_pick = tr
        .translate_inbound(
            &make_vote("v-1", &[h_a]),
            &mut transport,
            &echo,
            &mut stager,
            "vp",
        )
        .unwrap();
    let j_pick: Value = serde_json::from_slice(p_pick.payload.as_bytes()).unwrap();
    assert_eq!(j_pick["type"], "poll_vote");
    assert_eq!(j_pick["poll_message_id"], "poll-1");
    assert_eq!(j_pick["selected_options"], json!(["A"]));

    let p_clear = tr
        .translate_inbound(
            &make_vote("v-2", &[]),
            &mut transport,
            &echo,
            &mut stager,
            "vc",
        )
        .unwrap();
    let j_clear: Value = serde_json::from_slice(p_clear.payload.as_bytes()).unwrap();
    assert_eq!(j_clear["type"], "poll_vote");
    assert_eq!(j_clear["poll_message_id"], "poll-1");
    assert_eq!(j_clear["selected_options"], json!([]));
}

#[test]
fn emitted_and_on_demand_logs_append_linearly_for_1000_messages_and_compact_on_load() {
    use body_whatsapp::{EMITTED_LOG_FILENAME, EmittedLog, ON_DEMAND_LOG_FILENAME, OnDemandLog};

    let dir = tempfile::tempdir().unwrap();
    let mut emitted = EmittedLog::load_from_dir(dir.path());
    for i in 0..1_000u32 {
        assert!(emitted.record("628111@s.whatsapp.net", &format!("msg-{i:04}")));
        emitted.flush().unwrap();
    }
    let path = dir.path().join(EMITTED_LOG_FILENAME);
    let file_len = std::fs::metadata(&path).unwrap().len();
    // Append-only: total bytes written equals exact final file size (no quadratic rewrites).
    assert_eq!(emitted.bytes_written(), file_len);
    assert!(
        file_len < 1_000 * 80,
        "expected linear append size for 1000 lines, got {file_len} bytes"
    );

    // Append duplicate + corrupt line, reload compacts once and preserves all 1000 IDs.
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(f, "{{\"c\":\"628111@s.whatsapp.net\",\"id\":\"msg-0000\"}}").unwrap();
        writeln!(f, "not json at all").unwrap();
    }
    let reloaded = EmittedLog::load_from_dir(dir.path());
    for i in 0..1_000u32 {
        assert!(reloaded.contains("628111@s.whatsapp.net", &format!("msg-{i:04}")));
    }
    assert_eq!(std::fs::metadata(&path).unwrap().len(), file_len);

    // OnDemandLog also appends linearly without rewriting.
    let mut od = OnDemandLog::load_from_dir(dir.path());
    for i in 0..200u32 {
        assert!(od.record(&format!("628{i:04}@s.whatsapp.net")));
        od.flush().unwrap();
    }
    let od_len = std::fs::metadata(dir.path().join(ON_DEMAND_LOG_FILENAME))
        .unwrap()
        .len();
    assert_eq!(od.bytes_written(), od_len);
}

#[cfg(feature = "fake-phone")]
#[test]
fn fake_phone_skips_bad_lines_and_defaults_dm_sender_to_chat() {
    use body_whatsapp::fake_phone::{FromPhone, call};
    use std::io::Write as _;
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        let mut buf = [0u8; 128];
        let _ = std::io::Read::read(&mut sock, &mut buf);
        for line in [
            "not valid json".to_owned(),
            json!({ "message": { "chat": "1203631@g.us", "id": "bad-group-no-sender", "text": "x" } })
                .to_string(),
            json!({ "message": { "chat": "628123@s.whatsapp.net", "id": "dm-no-sender", "text": "halo" } })
                .to_string(),
        ] {
            writeln!(sock, "{line}").unwrap();
        }
        sock.flush().unwrap();
    });

    let (_phone, mut line) = call(&addr, &json!({ "op": "serve" }), None).unwrap();
    let mut received = Vec::new();
    while let Some(ev) = line.next() {
        if let FromPhone::Message(m) = ev {
            received.push((m.info.id.clone(), m.info.source.sender.to_string()));
        }
    }
    server.join().unwrap();
    assert_eq!(
        received,
        vec![(
            "dm-no-sender".to_owned(),
            "628123@s.whatsapp.net".to_owned()
        )]
    );
}

#[test]
fn a_group_is_known_before_anybody_writes_there() {
    let mut body = WhatsAppBody::offline(default_body_id());
    let mut translator = InboundTranslator::new(1_000);
    let group = body_whatsapp::transport::GroupSummary {
        lids: Vec::new(),
        jid: "123@g.us".parse().unwrap(),
        title: "Kelas A".to_owned(),
        participants: vec!["628111@s.whatsapp.net".parse().unwrap()],
        is_announcement: true,
        own_is_admin: false,
        made_at_ms: 500,
    };
    translator.set_group_announcement(&group.jid, true, false);
    let (transport, _, _) = body.inbound_context_mut();
    let (chat, _, percept) = translator.group_known(&group, transport).unwrap();
    let payload: serde_json::Value = serde_json::from_slice(percept.payload.as_bytes()).unwrap();
    assert_eq!(chat, "123@g.us");
    assert_eq!(percept.place.as_str(), "wa:group:123@g.us");
    assert_eq!(payload["chat_title"], "Kelas A");
    assert_eq!(payload["history"], true, "it wakes nobody");
    assert_eq!(payload["listen_only"], true);
    assert!(percept.addressees.is_empty());
    assert_eq!(
        percept.audience.unwrap().len(),
        2,
        "its member and the assistant"
    );
}

/// WhatsApp counts a message as delivered as soon as the plugin has it, and never sends it again.
#[test]
fn a_message_the_gateway_never_took_is_there_after_a_restart() {
    use body_whatsapp::{UNHEARD_LOG_FILENAME, UnheardLog};
    use monoharness_body_sdk::{Percept, PerceptEmitParams, Waist2Headers};

    let dir = tempfile::tempdir().unwrap();
    let said = |text: &str| {
        let percept = Percept::minimal(
            ActorId::new("wa:user:1"),
            PlaceId::new("wa:dm:1"),
            Audience::new([ActorId::new("wa:user:1"), ActorId::new("soul")]),
            Time::from_millis(1),
            OpaquePayload::from_bytes(text.as_bytes()),
        );
        PerceptEmitParams::from_percept(Waist2Headers::new(text), percept)
    };
    let mut log = UnheardLog::load_from_dir(dir.path());
    let first = log.add(&said("open today?"));
    let second = log.add(&said("how much?"));
    log.heard(first);

    let mut log = UnheardLog::load_from_dir(dir.path());
    assert_eq!(log.waiting(), [(second, said("how much?"))]);
    let third = log.add(&said("hello?"));
    assert!(
        third > second,
        "a new message takes no number that is in use"
    );
    log.heard(second);
    log.heard(third);
    let kept = std::fs::read(dir.path().join(UNHEARD_LOG_FILENAME)).unwrap();
    assert!(kept.is_empty(), "nothing is left of messages that arrived");
}

#[cfg(feature = "fake-phone")]
mod shutdown_regression {
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use body_whatsapp::{DEFAULT_BODY_ID, UNHEARD_LOG_FILENAME};
    use monoharness_body_sdk::{
        BodyId, BodyShutdownParams, PerceptEmitParams, RpcId, Waist2Headers, Waist2Method,
        Waist2Request, Waist2Response,
    };
    use serde_json::{Value, json};

    /// Keeps one fake-phone connection open for `serve` and accepts `pair` requests.
    fn start_phone(
        on_serve: Option<impl FnOnce(&mut TcpStream) + Send + 'static>,
    ) -> (
        String,
        Arc<Mutex<Option<TcpStream>>>,
        std::thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake phone");
        let addr = listener.local_addr().expect("local addr").to_string();
        let serve_stream: Arc<Mutex<Option<TcpStream>>> = Arc::new(Mutex::new(None));
        let kept = Arc::clone(&serve_stream);
        let handle = std::thread::spawn(move || {
            let mut on_serve = on_serve;
            for conn in listener.incoming() {
                let Ok(mut stream) = conn else { break };
                let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
                let mut hello = String::new();
                if reader.read_line(&mut hello).unwrap_or(0) == 0 {
                    continue;
                }
                let op: Value = serde_json::from_str(&hello).unwrap_or(Value::Null);
                match op.get("op").and_then(Value::as_str) {
                    Some("pair") => {
                        let _ = writeln!(stream, r#"{{"linked":"6281110000@s.whatsapp.net"}}"#);
                        let _ = stream.flush();
                        let mut sink = String::new();
                        let _ = reader.read_line(&mut sink);
                    }
                    Some("serve") => {
                        if let Some(cb) = on_serve.take() {
                            cb(&mut stream);
                        }
                        *kept.lock().expect("kept lock") = Some(stream);
                        // Hold the socket open like a real phone until the plugin disconnects.
                        let mut buf = String::new();
                        while reader.read_line(&mut buf).unwrap_or(0) > 0 {
                            buf.clear();
                        }
                        break;
                    }
                    _ => break,
                }
            }
        });
        (addr, serve_stream, handle)
    }

    fn pair_db(addr: &str, db_path: &Path, state_dir: &Path) {
        let out = Command::new(env!("CARGO_BIN_EXE_body-whatsapp"))
            .args(["pair", "--db", db_path.to_str().expect("utf8 db")])
            .env("WHATSAPP_FAKE_PHONE", addr)
            .env("MONOHARNESS_PLUGIN_STATE_DIR", state_dir)
            .env("MONOHARNESS_BODY_STATE_DIR", state_dir)
            .output()
            .expect("run pair");
        assert!(
            out.status.success(),
            "pair failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn spawn_live(addr: &str, db_path: &Path, state_dir: &Path) -> Child {
        Command::new(env!("CARGO_BIN_EXE_body-whatsapp"))
            .args(["--db", db_path.to_str().expect("utf8 db"), "--live"])
            .env("WHATSAPP_FAKE_PHONE", addr)
            .env("MONOHARNESS_PLUGIN_STATE_DIR", state_dir)
            .env("MONOHARNESS_BODY_STATE_DIR", state_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn body-whatsapp")
    }

    fn shutdown_line(id: &str) -> String {
        let req = Waist2Request::new(
            Some(RpcId::Str(id.to_owned())),
            Waist2Method::BodyShutdown,
            BodyShutdownParams {
                headers: Waist2Headers::new(id),
                body_id: BodyId::new(DEFAULT_BODY_ID),
                reason: Some("regression_test".to_owned()),
            },
        );
        serde_json::to_string(&req).expect("serialize shutdown")
    }

    fn wait_exit_within(child: &mut Child, limit: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return status;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = child.kill();
        let _ = child.wait();
        panic!("body-whatsapp did not stop by itself within {limit:?}");
    }

    fn read_until_id(
        stdout: &mut BufReader<std::process::ChildStdout>,
        wanted_id: &str,
    ) -> Waist2Response<Value> {
        let mut line = String::new();
        loop {
            line.clear();
            let n = stdout.read_line(&mut line).expect("read stdout");
            assert!(n > 0, "stdout closed before response '{wanted_id}'");
            if let Ok(resp) = serde_json::from_str::<Waist2Response<Value>>(&line)
                && matches!(resp.id.as_ref(), Some(RpcId::Str(s)) if s == wanted_id)
            {
                return resp;
            }
        }
    }

    fn read_until_percept(
        stdout: &mut BufReader<std::process::ChildStdout>,
        needle: &str,
    ) -> Waist2Request<PerceptEmitParams> {
        let mut line = String::new();
        loop {
            line.clear();
            let n = stdout.read_line(&mut line).expect("read stdout");
            assert!(n > 0, "stdout closed before percept containing '{needle}'");
            if let Ok(req) = serde_json::from_str::<Waist2Request<PerceptEmitParams>>(&line)
                && req.method == Waist2Method::PerceptEmit
                && String::from_utf8_lossy(req.params.payload.as_bytes()).contains(needle)
            {
                return req;
            }
        }
    }

    #[test]
    fn stops_on_shutdown_with_stdin_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("session.db");
        let state_dir = dir.path().join("state");
        let (addr, kept, server) = start_phone(None::<fn(&mut TcpStream)>);
        pair_db(&addr, &db_path, &state_dir);

        let mut child = spawn_live(&addr, &db_path, &state_dir);
        let mut stdin = child.stdin.take().expect("stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));

        writeln!(stdin, "{}", shutdown_line("stop-closed")).expect("write shutdown");
        stdin.flush().expect("flush");
        drop(stdin);

        let resp = read_until_id(&mut stdout, "stop-closed");
        assert!(resp.error.is_none(), "shutdown returned error: {resp:?}");
        let status = wait_exit_within(&mut child, Duration::from_secs(1));
        assert!(status.success(), "expected exit 0, got {status}");

        drop(kept);
        let _ = server.join();
    }

    #[test]
    fn stops_on_shutdown_with_stdin_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("session.db");
        let state_dir = dir.path().join("state");
        let (addr, kept, server) = start_phone(None::<fn(&mut TcpStream)>);
        pair_db(&addr, &db_path, &state_dir);

        let mut child = spawn_live(&addr, &db_path, &state_dir);
        let mut stdin = child.stdin.take().expect("stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));

        writeln!(stdin, "{}", shutdown_line("stop-open")).expect("write shutdown");
        stdin.flush().expect("flush");
        // Intentionally keep `stdin` open until after the child has exited.

        let resp = read_until_id(&mut stdout, "stop-open");
        assert!(resp.error.is_none(), "shutdown returned error: {resp:?}");
        let status = wait_exit_within(&mut child, Duration::from_secs(1));
        assert!(status.success(), "expected exit 0, got {status}");

        drop(stdin);
        drop(kept);
        let _ = server.join();
    }

    #[test]
    fn message_before_shutdown_is_handed_over_after_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("session.db");
        let state_dir = dir.path().join("state");
        let (addr1, kept1, server1) = start_phone(Some(|stream: &mut TcpStream| {
            let msg = json!({
                "message": {
                    "chat": "6282220000@s.whatsapp.net",
                    "id": "MSG-BEFORE-STOP-1",
                    "text": "still here after stop",
                    "at_ms": 1_700_000_000_000_u64
                }
            });
            let _ = writeln!(stream, "{msg}");
            let _ = stream.flush();
        }));
        pair_db(&addr1, &db_path, &state_dir);

        // First run: receive the message on stdout, do NOT acknowledge it, then shut down.
        let mut child1 = spawn_live(&addr1, &db_path, &state_dir);
        let mut stdin1 = child1.stdin.take().expect("stdin1");
        let mut stdout1 = BufReader::new(child1.stdout.take().expect("stdout1"));

        let first = read_until_percept(&mut stdout1, "still here after stop");
        assert_eq!(first.method, Waist2Method::PerceptEmit);

        writeln!(stdin1, "{}", shutdown_line("stop-1")).expect("write shutdown 1");
        stdin1.flush().expect("flush 1");
        drop(stdin1);

        let resp1 = read_until_id(&mut stdout1, "stop-1");
        assert!(resp1.error.is_none(), "shutdown 1 error: {resp1:?}");
        let status1 = wait_exit_within(&mut child1, Duration::from_secs(1));
        assert!(status1.success(), "expected exit 0, got {status1}");

        let unheard_before =
            std::fs::read_to_string(state_dir.join(UNHEARD_LOG_FILENAME)).expect("unheard log");
        assert!(
            !unheard_before.trim().is_empty(),
            "unacked message must remain in unheard_messages.jsonl"
        );
        drop(kept1);
        let _ = server1.join();

        // Second run: fake phone sends nothing new; the plugin must re-emit the unheard message.
        let (addr2, kept2, server2) = start_phone(None::<fn(&mut TcpStream)>);
        let mut child2 = spawn_live(&addr2, &db_path, &state_dir);
        let mut stdin2 = child2.stdin.take().expect("stdin2");
        let mut stdout2 = BufReader::new(child2.stdout.take().expect("stdout2"));

        let replayed = read_until_percept(&mut stdout2, "still here after stop");
        let ack = Waist2Response::ok(replayed.id, json!({ "accepted": true }));
        writeln!(stdin2, "{}", serde_json::to_string(&ack).expect("ack json")).expect("write ack");
        stdin2.flush().expect("flush ack");
        let unheard_path = state_dir.join(UNHEARD_LOG_FILENAME);
        let cleared_deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < cleared_deadline {
            if std::fs::read_to_string(&unheard_path)
                .map(|s| s.trim().is_empty())
                .unwrap_or(false)
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        writeln!(stdin2, "{}", shutdown_line("stop-2")).expect("write shutdown 2");
        stdin2.flush().expect("flush 2");
        drop(stdin2);

        let resp2 = read_until_id(&mut stdout2, "stop-2");
        assert!(resp2.error.is_none(), "shutdown 2 error: {resp2:?}");
        let status2 = wait_exit_within(&mut child2, Duration::from_secs(1));
        assert!(status2.success(), "expected exit 0, got {status2}");

        let unheard_after =
            std::fs::read_to_string(state_dir.join(UNHEARD_LOG_FILENAME)).expect("unheard log");
        assert!(
            unheard_after.trim().is_empty(),
            "acknowledged message must be cleared from unheard_messages.jsonl, got: {unheard_after}"
        );
        drop(kept2);
        let _ = server2.join();
    }
}
