//! Photos, voice messages and documents of messages that are only known by what they are, such as
//! those from before the phone was linked. Where WhatsApp has the file is remembered when the
//! message comes, and the file is fetched when somebody opens it. The phone is asked for older
//! messages of the chat when that is not known.

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::Deserialize;
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::wacore::download::Downloadable;
use whatsapp_rust::wacore::proto_helpers::MessageExt as _;
use whatsapp_rust::wacore_binary::JidExt as _;
use whatsapp_rust::waproto::whatsapp as wa;
use whatsapp_rust::{Client, Jid, MediaRetryResult, MediaReuploadRequest};

use crate::types::place_to_jid;

/// What the gateway is told of a file that only the app itself may show.
const ONLY_IN_APP: &str = "only_in_app";
const FILE: &str = "files.jsonl";
/// How long the phone may take to answer.
const PATIENCE: Duration = Duration::from_secs(25);
const LOOK_AGAIN: Duration = Duration::from_millis(150);
/// How many older messages the phone gives at once.
const MESSAGES: i32 = 50;
/// A larger file is opened on the phone.
const LARGEST: u64 = 64 * 1024 * 1024;

/// Which message a file belongs to, as the gateway asks for it: `message:` and this as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct FileRef {
    pub place: String,
    pub id: String,
    /// The account of the assistant wrote it.
    #[serde(default)]
    pub from_me: bool,
    /// The phone number of who wrote it, when it is known.
    #[serde(default)]
    pub phone: Option<String>,
    /// The next message of the chat, when there is one.
    #[serde(default)]
    pub next: Option<NextMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NextMessage {
    pub id: String,
    #[serde(default)]
    pub from_me: bool,
    pub at_ms: i64,
}

impl FileRef {
    #[must_use]
    pub fn parse(blob_ref: &str) -> Option<Self> {
        let of: Self = serde_json::from_str(blob_ref.strip_prefix("message:")?).ok()?;
        (!of.id.is_empty()).then_some(of)
    }

    fn chat(&self) -> Result<Jid, String> {
        place_to_jid(&monoharness_body_sdk::PlaceId::new(&self.place))
    }

    fn sender(&self) -> Option<Jid> {
        let phone = self.phone.as_deref()?;
        Some(Jid::pn(phone.trim_start_matches('+')))
    }
}

/// Where a file is, and who sent it as WhatsApp names them in that chat.
#[derive(Debug)]
struct Known {
    sender: Option<Jid>,
    message: wa::Message,
}

/// Where the files of messages are, by message id.
#[derive(Debug, Clone, Default)]
pub struct Files {
    known: Arc<Mutex<HashMap<String, Arc<Known>>>>,
    /// Messages to be seen once, which WhatsApp gives to the phone alone.
    only_on_phone: Arc<Mutex<HashSet<String>>>,
    file: Option<PathBuf>,
}

impl Files {
    #[must_use]
    pub fn load_from_dir(dir: &Path) -> Self {
        let file = dir.join(FILE);
        let read = std::fs::read_to_string(&file).unwrap_or_default();
        let known = read.lines().filter_map(|line| {
            let (id, sender, message): (String, String, String) =
                serde_json::from_str(line).ok()?;
            let message = wa::Message::decode_from_slice(&BASE64.decode(message).ok()?).ok()?;
            let sender = sender.parse().ok();
            Some((id, Arc::new(Known { sender, message })))
        });
        Self {
            known: Arc::new(Mutex::new(known.collect())),
            only_on_phone: Arc::default(),
            file: Some(file),
        }
    }

    /// Remembers where the file of a message is, if it has one.
    pub fn remember(&self, id: &str, sender: Option<Jid>, message: &wa::Message) {
        let Some(media) = only_the_file(message) else {
            if message.is_view_once() {
                (self.only_on_phone.lock().expect("files lock")).insert(id.to_owned());
            }
            return;
        };
        let sender = sender.map(|jid| jid.to_non_ad());
        let named = sender.as_ref().map(ToString::to_string).unwrap_or_default();
        let line = serde_json::to_string(&(id, named, BASE64.encode(media.encode_to_vec())));
        let mut known = self.known.lock().expect("files lock");
        if known
            .insert(
                id.to_owned(),
                Arc::new(Known {
                    sender,
                    message: media,
                }),
            )
            .is_some()
        {
            return;
        }
        let (Some(file), Ok(line)) = (&self.file, line) else {
            return;
        };
        let written = (OpenOptions::new().create(true).append(true).open(file))
            .and_then(|mut file| writeln!(file, "{line}"));
        if let Err(err) = written {
            eprintln!("whatsapp: where a file is was not kept: {err}");
        }
    }

    fn known(&self, id: &str) -> Option<Arc<Known>> {
        self.known.lock().expect("files lock").get(id).cloned()
    }

    async fn message(&self, client: &Arc<Client>, of: &FileRef) -> Result<Arc<Known>, String> {
        if let Some(known) = self.known(&of.id) {
            return Ok(known);
        }
        let Some(next) = &of.next else {
            return Err("where the file is was never told".to_owned());
        };
        (client.fetch_message_history(&of.chat()?, &next.id, next.from_me, next.at_ms, MESSAGES))
            .await
            .map_err(|e| format!("the phone could not be asked: {e}"))?;
        let wait = async {
            loop {
                if let Some(message) = self.known(&of.id) {
                    return Ok(message);
                }
                if (self.only_on_phone.lock().expect("files lock")).contains(&of.id) {
                    return Err(ONLY_IN_APP.to_owned());
                }
                tokio::time::sleep(LOOK_AGAIN).await;
            }
        };
        (tokio::time::timeout(PATIENCE, wait).await).unwrap_or_else(|_| {
            Err("the phone did not answer: it has to be on and online".to_owned())
        })
    }

    /// The bytes of the file of a message.
    ///
    /// # Errors
    /// When the phone does not answer, or has the file no longer.
    pub async fn fetch(&self, client: &Arc<Client>, of: &FileRef) -> Result<Vec<u8>, String> {
        let known = self.message(client, of).await?;
        let base = known.message.get_base_message();
        macro_rules! first_of {
            ($($field:ident),*) => {$(
                if let Some(media) = base.$field.as_option() {
                    if media.file_length.unwrap_or(0) > LARGEST {
                        return Err("the file is too large to be opened here".to_owned());
                    }
                    let now = client.download(media).await;
                    let Err(gone) = now else { return now.map_err(|e| e.to_string()) };
                    // WhatsApp keeps files for some weeks; the phone can give one again.
                    let key = media.media_key.as_deref().unwrap_or_default();
                    let mut again = media.clone();
                    again.direct_path = Some(new_path(client, of, known.sender.clone(), key).await.map_err(|e| format!("{gone}; {e}"))?);
                    again.url = None;
                    return download(client, &again).await;
                }
            )*};
        }
        first_of!(
            image_message,
            video_message,
            document_message,
            audio_message,
            sticker_message
        );
        Err("the message has no file".to_owned())
    }
}

async fn download(client: &Arc<Client>, media: &dyn Downloadable) -> Result<Vec<u8>, String> {
    client.download(media).await.map_err(|e| e.to_string())
}

/// Lets the phone upload a file again and gives back where it is now.
async fn new_path(
    client: &Arc<Client>,
    of: &FileRef,
    sender: Option<Jid>,
    media_key: &[u8],
) -> Result<String, String> {
    let (chat, sender) = (of.chat()?, sender.or_else(|| of.sender()));
    let request = MediaReuploadRequest {
        msg_id: &of.id,
        chat_jid: &chat,
        media_key,
        is_from_me: of.from_me,
        participant: sender.as_ref().filter(|_| chat.is_group()),
    };
    match client.media_reupload().request(&request).await {
        Ok(MediaRetryResult::Success { direct_path }) => Ok(direct_path),
        Ok(other) => Err(format!("the phone has it no longer ({other:?})")),
        Err(e) => Err(e.to_string()),
    }
}

/// The part of a message that says where its file is, without the small picture that comes along.
fn only_the_file(message: &wa::Message) -> Option<wa::Message> {
    let base = message.get_base_message();
    let mut only = wa::Message::default();
    macro_rules! keep {
        ($($field:ident),*) => {$(
            if let Some(media) = base.$field.as_option().filter(|m| m.media_key.is_some()) {
                let mut media = media.clone();
                media.context_info = Default::default();
                only.$field = whatsapp_rust::buffa::MessageField::some(media);
                return Some(only.without_pictures());
            }
        )*};
    }
    keep!(
        image_message,
        video_message,
        document_message,
        audio_message,
        sticker_message
    );
    None
}

trait WithoutPictures {
    fn without_pictures(self) -> Self;
}

impl WithoutPictures for wa::Message {
    fn without_pictures(mut self) -> Self {
        if let Some(media) = self.image_message.as_option_mut() {
            media.jpeg_thumbnail = None;
        }
        if let Some(media) = self.video_message.as_option_mut() {
            media.jpeg_thumbnail = None;
        }
        if let Some(media) = self.document_message.as_option_mut() {
            media.jpeg_thumbnail = None;
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::buffa::MessageField;

    #[test]
    fn where_a_file_is_outlives_a_restart() {
        let dir = tempfile::tempdir().expect("folder");
        let photo = wa::Message {
            image_message: MessageField::some(wa::message::ImageMessage {
                media_key: Some(vec![7; 32]),
                direct_path: Some("/v/1".to_owned()),
                jpeg_thumbnail: Some(vec![1; 900]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let files = Files::load_from_dir(dir.path());
        files.remember("A1", Some(Jid::lid("77")), &photo);
        files.remember("A1", None, &photo);
        files.remember("A2", None, &wa::Message::default());

        let again = Files::load_from_dir(dir.path());
        let known = again.known("A1").expect("remembered");
        assert_eq!(known.sender, Some(Jid::lid("77")));
        let photo = known.message.image_message.as_option().expect("a photo");
        assert_eq!(photo.direct_path.as_deref(), Some("/v/1"));
        assert_eq!(
            (&photo.jpeg_thumbnail, again.known("A2").is_none()),
            (&None, true)
        );
        let lines = std::fs::read_to_string(dir.path().join(FILE)).expect("file");
        assert_eq!(lines.lines().count(), 1);
    }

    #[test]
    fn a_reference_names_the_message_of_a_file() {
        let of = FileRef::parse(
            r#"message:{"place":"wa:group:120363@g.us","id":"3EB0","phone":"+62811","next":{"id":"3EB1","at_ms":5}}"#,
        )
        .expect("a message");
        assert!(of.chat().expect("group").is_group() && !of.from_me);
        assert_eq!(of.sender(), Some(Jid::pn("62811")));
        assert_eq!(of.next.map(|next| next.at_ms), Some(5));
        assert_eq!(FileRef::parse("blob://sha256/ab"), None);
        assert_eq!(
            FileRef::parse(r#"message:{"place":"wa:dm:1","id":""}"#),
            None
        );
    }
}
