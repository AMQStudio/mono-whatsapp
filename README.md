# Mono-WhatsApp

WhatsApp Web Waist-2 (`monoharness.body.v1`) body binary `body-whatsapp` (powered by `whatsapp-rust 0.7`) — extracted from MonoHarness `plugins/whatsapp` into its own repository. Plugin id in MonoHarness Gateway remains `whatsapp`; binary name, config name (`plugins/whatsapp.toml` via `MONOHARNESS_PLUGIN_CONFIG`), state/session directory (`MONOHARNESS_PLUGIN_STATE_DIR`), pairing storage, and wire format are unchanged, so an existing paired session keeps working.

## Build / test

Requires the sibling SDK repository (unpublished gate, see `EXTRACTION.md`):

```sh
# layout: <staging>/Mono-SDK  <staging>/Mono-WhatsApp
cargo test
cargo build --release   # produces body-whatsapp
```

Offline smoke (no paired session, pure NDJSON on stdout):

```sh
./target/release/body-whatsapp --offline   # answer body/discover on stdin
```

Pairing (interactive, unchanged):

```sh
./target/release/body-whatsapp pair        # QR / phone-number pairing to stderr
```

## Configuration

- Config file: `MONOHARNESS_PLUGIN_CONFIG` (auto-generates a commented default `whatsapp.toml`; `auto_mark_read` defaults to `true`: a message gets blue ticks when an assistant starts to answer it, and one that nobody answers stays unread).
- State/session: `MONOHARNESS_PLUGIN_STATE_DIR` (fallback `MONOHARNESS_BODY_STATE_DIR` via `monoharness-body-kit`); SQLite session at `$MONOHARNESS_PLUGIN_STATE_DIR/session.db` unless overridden in config.
- Capability metadata (`kind`, `spill`, `label`) is declared in `mono.plugin.toml`.

## Conformance

Waist-2 B-MUST conformance is authoritative in MonoHarness (`monoharness-conformance`). Run:

```sh
MONOHARNESS_DIR=/path/to/MonoHarness scripts/conformance.sh ./target/release/body-whatsapp
```

License: Apache-2.0.
