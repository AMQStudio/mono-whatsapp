# Extraction

- Source: MonoHarness@`292c7435`, path `plugins/whatsapp/` → repository root. (In MonoHarness this crate was workspace-excluded with its own lockfile; extraction preserves that independence.)
- History attribution: `EXTRACTION-HISTORY.txt` (`git log --follow -- plugins/whatsapp` at extraction; `git-filter-repo` unavailable, no history rewrite in the source repo).
- Package/binary: `body-whatsapp` `0.1.0`, edition 2024, Apache-2.0 (`LICENSE` copied). Gateway plugin id stays `whatsapp`; Gateway preset default args `--live` unchanged.
- Manifest changes vs source (only):
  - Added explicit `[workspace]` root.
  - `monoharness-body-kit` / `monoharness-body-sdk`: `{ version = "0.1.0", path = "../Mono-SDK/..." }` (was `../kit`, `../../sdk/rust`).
  - Independent `Cargo.lock` regenerated in this repo (source lock dropped; versions resolve from the same requirements).
- No `.rs` changes.

## Compatibility contract

- Waist-2 `monoharness.body.v1`, protocol `1.0`; compat `(M_msg == M_gw) && (m_msg <= m_gw)` (authority: MonoHarness `crates/protocol`).
- Binary file name `body-whatsapp` (Gateway discovery by name; preset also searches `plugins/whatsapp/target/` in-tree — extracted binary is found via exe dir/`PATH`), config `whatsapp.toml` via `MONOHARNESS_PLUGIN_CONFIG`, state/session via `MONOHARNESS_PLUGIN_STATE_DIR`/`MONOHARNESS_BODY_STATE_DIR`. Pairing/session SQLite format unchanged (`whatsapp-rust 0.7` pins retained). No migration.

## Gates

1. **SDK publication:** `Mono-SDK` crates unpublished — a lone clone will not build until `../Mono-SDK` sits beside this repo or the crates reach crates.io.
2. **Conformance:** `monoharness-conformance body --level must` runs from MonoHarness (`scripts/conformance.sh`); authority not relocated.
3. **Cutover:** MonoHarness `plugins/whatsapp` stays until independent tests + install/upgrade fixtures pass. Pairing was not exercised during extraction (no real account). No remote/push/publication performed.
- OpenSpec: MonoHarness change `extract-telegram-whatsapp-pilots`.
