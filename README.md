# Mono-WhatsApp

Connects a WhatsApp number to an assistant of MonoHarness. The assistant can read the chats of that number and, unless it is read only, answer in them. It links like WhatsApp Web, as one of the number's linked devices, through [`whatsapp-rust`](https://github.com/oxidezap/whatsapp-rust); this is not Meta's official Business API.

## Link a number

In MonoHarness, open the plugin's page, or ask the assistant to connect WhatsApp. Then, on the phone, open **WhatsApp → Linked devices → Link a device** and

- scan the QR code, when MonoHarness is open on another screen, or
- choose **Link with phone number instead** and type the code, when it is open on the same phone.

Removing the device on the phone disconnects the assistant; link again to continue.

People have the names of the address book on the phone. Photos, videos, voice messages, stickers and documents from before the number was linked are fetched from the phone when they are opened, so the phone has to be on and online for them. What can be seen only once WhatsApp gives to the phone alone.

To let an assistant only read along, switch on **Read only** (`read_only = true`) before you link the number. It then sends nothing at all: no messages, reactions, read marks or typing.

## Build / test

Needs [`mono-sdk`](https://github.com/AMQStudio/mono-sdk) in a folder next to this one:

```sh
git clone https://github.com/AMQStudio/mono-sdk
git clone https://github.com/AMQStudio/mono-whatsapp
cd mono-whatsapp
cargo test
cargo build --release   # produces body-whatsapp
```

Offline smoke (no paired session, pure NDJSON on stdout):

```sh
./target/release/body-whatsapp --offline   # answer body/discover on stdin
```

Link from a terminal, without MonoHarness:

```sh
./target/release/body-whatsapp pair        # QR / phone-number pairing to stderr
```

## Configuration

- Config file: `MONOHARNESS_PLUGIN_CONFIG` (auto-generates a commented default `whatsapp.toml`; `auto_mark_read` defaults to `true`: a message gets blue ticks when an assistant starts to answer it, and one that nobody answers stays unread).
- History sync: `history = true` and `history_days = 0` in `whatsapp.toml` (`history_days = 0` keeps everything WhatsApp delivers with no limit; set a positive number to limit days; `history = false` switches history off). History sync chunks are persisted to `$MONOHARNESS_PLUGIN_STATE_DIR/pending_history/` and emitted one at a time, waiting for the Gateway's acknowledgement before the next one so nothing piles up and live messages go first. After a restart, emission resumes from the first un-acknowledged message using `$MONOHARNESS_PLUGIN_STATE_DIR/emitted_messages.jsonl`. When a `RECENT` history sync arrives, the plugin asks the primary phone once per chat for older messages via PDO (`fetch_message_history`), tracked in `$MONOHARNESS_PLUGIN_STATE_DIR/history_on_demand.jsonl`. Offline non-owner messages newer than 12 hours are emitted without `history` so the assistant still answers them.
- Announcement groups & communities: announcement groups (including community announcement subgroups) are read as `chat_kind: "group"` with `announcement: true`. Sending is refused and omitted from `body/discover` unless the linked number is an admin.
- Status/stories and calls: `status@broadcast` feeds, `InitialStatusV3` history syncs, and call logs are ignored.
- Channels (newsletters, `@newsletter`): followed channels are emitted read-only as `wa:channel:<id>` with `chat_kind: "channel"` and `chat_title`. No capability targets a channel place.
- Own phone messages: messages written from the linked phone (not by this plugin) are emitted with `from_me: true` and no addressees; plugin-sent messages remain dropped as echoes.
- State/session: `MONOHARNESS_PLUGIN_STATE_DIR` (fallback `MONOHARNESS_BODY_STATE_DIR` via `monoharness-body-kit`); SQLite session at `$MONOHARNESS_PLUGIN_STATE_DIR/session.db` unless overridden in config.
- Capability metadata (`kind`, `spill`, `label`) is declared in `mono.plugin.toml`.

## Conformance

Waist-2 B-MUST conformance is authoritative in MonoHarness (`monoharness-conformance`). Run:

```sh
MONOHARNESS_DIR=/path/to/MonoHarness scripts/conformance.sh ./target/release/body-whatsapp
```

License: Apache-2.0.
