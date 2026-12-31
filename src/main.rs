//! Standalone `body-whatsapp` Waist-2 NDJSON `stdio` body and interactive `pair` CLI.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(feature = "fake-phone")]
use body_whatsapp::ChannelMessage;
use body_whatsapp::{
    BlobStager, ContactName, Contacts, DEFAULT_BODY_ID, EmittedLog, FileRef, Files, InboundAction,
    InboundTranslator, LiveWhatsAppTransport, MemoryBlobLookup, OnDemandLog, UnheardLog,
    UnreadMessage, WhatsAppBody, WhatsAppPluginConfig, WhatsAppTransport, bare_jid_string,
    jid_to_place, resolve_state_dir_from_env,
};
use crossterm::event::{self, Event as CrosstermEvent, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::tty::IsTty;
use monoharness_body_kit::PersistentBodyRuntime;
use monoharness_body_sdk::{
    BlobGetParams, BlobGetResult, BlobPutResult, BodyId, InboundFrame, OpaquePayload,
    OutboundBuilder, RpcId, Waist2Error, Waist2Request, Waist2Response, parse_inbound_line,
    sha256_hex,
};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use whatsapp_rust::bot::Bot;
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::store::SqliteStore;
use whatsapp_rust::sync_task::MajorSyncTask;
use whatsapp_rust::wacore::appstate::hash::HashState;
use whatsapp_rust::wacore::appstate::patch_decode::WAPatchName;
use whatsapp_rust::wacore::store::traits::AppSyncStore as _;
use whatsapp_rust::wacore::types::events::{ConnectFailureReason, Event, EventKind};

/// The gateway has too much to do to take a message now.
const RPC_BACKPRESSURE: i32 = -32099;
/// How long after the phone was linked the first full connection may take.
const LINKED_PATIENCE: Duration = Duration::from_secs(10);
/// How long closing that connection may take.
const SHUTDOWN_PATIENCE: Duration = Duration::from_secs(5);
const DEFAULT_PAIR_TIMEOUT_SECS: u64 = 120;
const EXIT_CODE_TIMEOUT: i32 = 124;
const EXIT_CODE_CANCELLED: i32 = 130;
const HISTORY_ACK_TIMEOUT: Duration = Duration::from_secs(30);
const HISTORY_IDLE_POLL: Duration = Duration::from_millis(50);
const ON_DEMAND_HISTORY_COUNT: i32 = 100;
const PENDING_HISTORY_DIR: &str = "pending_history";

#[derive(Debug, Clone, PartialEq, Eq)]
enum CliCommand {
    Pair {
        db_path: PathBuf,
        phone: Option<String>,
        custom_code: Option<String>,
        timeout_secs: u64,
        fresh: bool,
        json_mode: bool,
    },
    Serve {
        db_path: PathBuf,
        body_id: String,
        force_live: bool,
        force_offline: bool,
    },
    /// `status --json`: readiness report (no network).
    Status { db_path: PathBuf },
}

fn parse_cli_args(args: &[String], config: &WhatsAppPluginConfig) -> Result<CliCommand, String> {
    let mut iter = args.iter().peekable();
    let is_pair = iter.peek().is_some_and(|a| a.as_str() == "pair");
    let is_status = iter.peek().is_some_and(|a| a.as_str() == "status");
    if is_pair || is_status {
        iter.next();
    }

    let mut db_path = config.resolve_db_path();
    let mut phone: Option<String> = None;
    let mut custom_code: Option<String> = None;
    let mut timeout_secs = DEFAULT_PAIR_TIMEOUT_SECS;
    let mut fresh = false;
    let mut json_mode = false;
    let mut body_id = DEFAULT_BODY_ID.to_owned();
    let mut force_live = false;
    let mut force_offline = false;

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--db" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "--db requires a path argument".to_owned())?;
                db_path = PathBuf::from(val);
            }
            "--phone" | "-p" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "--phone requires a phone number argument".to_owned())?;
                phone = Some(val.clone());
            }
            "--code" | "-c" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "--code requires a custom pairing code".to_owned())?;
                custom_code = Some(val.clone());
            }
            "--timeout-secs" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "--timeout-secs requires a positive integer".to_owned())?;
                let parsed: u64 = val
                    .parse()
                    .map_err(|_| format!("invalid --timeout-secs value '{val}'"))?;
                if parsed == 0 {
                    return Err("--timeout-secs must be greater than 0".to_owned());
                }
                timeout_secs = parsed;
            }
            "--fresh" => fresh = true,
            "--body-id" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "--body-id requires an identifier".to_owned())?;
                body_id = val.clone();
            }
            "--json" if is_status || is_pair => {
                json_mode = true;
            }
            "--live" => force_live = true,
            "--offline" => force_offline = true,
            "--help" | "-h" => {
                eprintln!(
                    "Usage:\n  \
                     body-whatsapp [--db <path>] [--live] [--offline] [--body-id <id>]\n  \
                     body-whatsapp status --json [--db <path>]\n  \
                     body-whatsapp pair [--db <path>] [--phone <number>] [--code <8char>] [--timeout-secs <secs>] [--fresh]"
                );
                std::process::exit(0);
            }
            other => {
                return Err(format!("unknown argument '{other}'"));
            }
        }
    }

    if is_status {
        Ok(CliCommand::Status { db_path })
    } else if is_pair {
        Ok(CliCommand::Pair {
            db_path,
            phone,
            custom_code,
            timeout_secs,
            fresh,
            json_mode,
        })
    } else {
        Ok(CliCommand::Serve {
            db_path,
            body_id,
            force_live,
            force_offline,
        })
    }
}

/// Formats a QR payload into high-contrast black-on-white ANSI modules with a
/// mandatory quiet zone and raw-mode-safe `\r\n` line endings.
fn format_qr_for_terminal(code: &str, timeout: Duration) -> Result<String, String> {
    let qr = qrcode::QrCode::new(code.as_bytes())
        .map_err(|e| format!("failed to encode QR code: {e}"))?;
    let art = qr
        .render::<qrcode::render::unicode::Dense1x2>()
        .quiet_zone(true)
        .dark_color(qrcode::render::unicode::Dense1x2::Dark)
        .light_color(qrcode::render::unicode::Dense1x2::Light)
        .build();

    let mut out = String::new();
    out.push_str(&format!(
        "=== WhatsApp Link QR (valid for {}s) ===\r\n",
        timeout.as_secs()
    ));
    for line in art.lines() {
        out.push_str("\x1b[30;47m");
        out.push_str(line);
        out.push_str("\x1b[0m\r\n");
    }
    out.push_str("===========================================\r\n");
    Ok(out)
}

fn render_qr_to_stderr(code: &str, timeout: Duration) {
    render_qr_to_stderr_with_options(code, timeout, None, false);
}

fn render_qr_to_stderr_with_options(
    code: &str,
    timeout: Duration,
    banner: Option<&str>,
    clear_previous: bool,
) {
    let mut err = io::stderr().lock();
    if clear_previous {
        let _ = write!(err, "\x1b[2J\x1b[H");
        if let Some(header) = banner {
            let _ = write!(err, "{header}\r\n\r\n");
        }
    }
    match format_qr_for_terminal(code, timeout) {
        Ok(block) => {
            let _ = write!(err, "{block}");
        }
        Err(e) => {
            let _ = write!(err, "{e}\r\n");
        }
    }
    let _ = err.flush();
}

fn render_pair_code_to_stderr(code: &str, timeout: Duration) {
    let mut err = io::stderr().lock();
    let _ = write!(
        err,
        "\r\n=== WhatsApp Pair Code (valid for {}s) ===\r\n  \
         WhatsApp > Linked Devices > Link a Device > Link with phone number instead\r\n  \
         >>> {code} <<<\r\n\
         ===============================================\r\n\r\n",
        timeout.as_secs()
    );
    let _ = err.flush();
}

fn pair_eprintln(msg: &str) {
    let mut err = io::stderr().lock();
    let _ = write!(err, "{msg}\r\n");
    let _ = err.flush();
}

fn sqlite_sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// Removes a SQLite database file and its `-wal` / `-shm` sidecar files if present.
fn remove_sqlite_files(db_path: &Path) -> Result<(), String> {
    let wal_path = sqlite_sidecar_path(db_path, "-wal");
    let shm_path = sqlite_sidecar_path(db_path, "-shm");
    for path in [db_path, wal_path.as_path(), shm_path.as_path()] {
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(format!("failed to remove '{}': {e}", path.display()));
            }
        }
    }
    Ok(())
}

/// RAII guard that enables terminal raw mode on TTY stdin and guarantees restoration
/// on drop or panic.
struct RawModeGuard {
    active: bool,
}

impl RawModeGuard {
    fn enter() -> Self {
        let active = io::stdin().is_tty() && crossterm::terminal::enable_raw_mode().is_ok();
        Self { active }
    }

    fn is_active(&self) -> bool {
        self.active
    }

    fn restore(&mut self) {
        if self.active {
            let _ = crossterm::terminal::disable_raw_mode();
            self.active = false;
        }
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

fn is_cancel_key(key: &crossterm::event::KeyEvent) -> bool {
    if key.kind == KeyEventKind::Release {
        return false;
    }
    match key.code {
        KeyCode::Esc => true,
        KeyCode::Char('q' | 'Q') if !key.modifiers.contains(KeyModifiers::CONTROL) => true,
        KeyCode::Char('c' | 'C') if key.modifiers.contains(KeyModifiers::CONTROL) => true,
        _ => false,
    }
}

fn spawn_key_cancel_watcher(
    cancel_tx: mpsc::Sender<()>,
    stop_flag: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match event::poll(Duration::from_millis(100)) {
                Ok(true) => {
                    if let Ok(CrosstermEvent::Key(key)) = event::read()
                        && is_cancel_key(&key)
                    {
                        let _ = cancel_tx.try_send(());
                        break;
                    }
                }
                Ok(false) => {}
                Err(_) => break,
            }
        }
    })
}

enum PairSignal {
    Connected,
    Exhausted,
    FatalError(String),
    LoggedOutOrPairError(String),
}

enum PairOutcome {
    Connected,
    Cancelled,
    TimedOut,
    Failed(String),
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn ensure_parent_dir(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create directory '{}': {e}", parent.display()))?;
    }
    Ok(())
}

/// Readiness of the WhatsApp session at `db_path` as the JSON the gateway reads
/// (`{"ready", "needs", "detail"}`). Opens the local store only: never touches the network.
async fn readiness_report(db_path: &Path) -> Value {
    let mut report = session_report(db_path).await;
    // The settings are known before the first link, so that a private number can be set to read only.
    let declared = monoharness_body_kit::discover_meta_from_plugin_metadata(include_str!(
        "../plugin-metadata.json"
    ));
    if let Some(meta) = declared {
        report["config_schema"] = meta["config_schema"].clone();
    }
    report
}

async fn session_report(db_path: &Path) -> Value {
    let setup_steps = serde_json::json!([
        {
            "id": "pair",
            "title": "Link WhatsApp Device",
            "description": "Scan QR code or enter 8-digit pairing code in WhatsApp -> Linked Devices",
            "kind": "subprocess_stream",
            "command_args": ["pair", "--json"],
            "params_schema": {
                "type": "object",
                "properties": {
                    "phone": { "type": "string", "description": "Optional phone number (country code + digits) for 8-digit pairing code instead of QR" }
                }
            }
        }
    ]);
    let unpaired = |detail: &str| {
        serde_json::json!({
            "ready": false,
            "needs": ["pairing"],
            "detail": detail,
            "setup_steps": setup_steps,
        })
    };
    if !db_path.exists() {
        return unpaired("no WhatsApp session yet: pair a device");
    }
    let Some(db_str) = db_path.to_str() else {
        return unpaired("session path is not valid UTF-8");
    };
    let store = match SqliteStore::new(db_str).await {
        Ok(s) => s,
        Err(e) => return unpaired(&format!("cannot open the WhatsApp session store: {e}")),
    };
    match store.load_device_data_for_device(1).await {
        Ok(Some(device)) if device.pn.is_some() || device.lid.is_some() => {
            serde_json::json!({ "ready": true, "needs": [], "detail": "paired" })
        }
        Ok(_) => unpaired("the session exists but no device is paired"),
        Err(e) => unpaired(&format!("cannot read the WhatsApp session: {e}")),
    }
}

fn emit_pair_json(val: Value) {
    println!("{val}");
    let _ = io::stdout().flush();
}

fn spool_history_sync(
    dir: &Path,
    sync: &whatsapp_rust::wacore::types::events::LazyHistorySync,
) -> Option<PathBuf> {
    if sync.sync_type()
        == whatsapp_rust::waproto::whatsapp::history_sync::HistorySyncType::InitialStatusV3 as i32
    {
        return None;
    }
    if let Err(err) = fs::create_dir_all(dir) {
        eprintln!("whatsapp: failed to create pending history dir: {err}");
        return None;
    }
    let name = format!(
        "{}-{}-{}-{}.bin",
        now_epoch_ms(),
        sync.sync_type(),
        sync.chunk_order().unwrap_or(0),
        sync.decompressed_size()
    );
    let path = dir.join(&name);
    let tmp = dir.join(format!("{name}.tmp"));
    if let Err(err) = fs::write(&tmp, sync.compressed_bytes().as_ref()) {
        eprintln!("whatsapp: failed to spool history chunk: {err}");
        return None;
    }
    if fs::rename(&tmp, &path).is_err() {
        return None;
    }
    Some(path)
}

fn load_spooled_history(
    dir: &Path,
) -> Vec<(
    PathBuf,
    whatsapp_rust::wacore::types::events::LazyHistorySync,
)> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("bin"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let parts: Vec<&str> = stem.split('-').collect();
        if parts.len() != 4 {
            let _ = fs::remove_file(&path);
            continue;
        }
        let Ok(sync_type) = parts[1].parse::<i32>() else {
            let _ = fs::remove_file(&path);
            continue;
        };
        let chunk_order = parts[2].parse::<u32>().ok();
        let Ok(decompressed_size) = parts[3].parse::<usize>() else {
            let _ = fs::remove_file(&path);
            continue;
        };
        if let Ok(bytes) = fs::read(&path) {
            out.push((
                path,
                whatsapp_rust::wacore::types::events::LazyHistorySync::new(
                    whatsapp_rust::bytes::Bytes::from(bytes),
                    decompressed_size,
                    sync_type,
                    chunk_order,
                    None,
                ),
            ));
        }
    }
    out
}

fn effective_state_dir(db_path: &Path) -> Option<PathBuf> {
    resolve_state_dir_from_env().or_else(|| {
        db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf)
    })
}

async fn run_pair_command(
    db_path: PathBuf,
    phone: Option<String>,
    custom_code: Option<String>,
    timeout_secs: u64,
    fresh: bool,
    json_mode: bool,
    history_enabled: bool,
) -> Result<PairOutcome, String> {
    ensure_parent_dir(&db_path)?;
    if fresh {
        remove_sqlite_files(&db_path)?;
    }
    #[cfg(feature = "fake-phone")]
    if let Ok(address) = env::var(body_whatsapp::fake_phone::ENV_ADDRESS) {
        return pair_fake_phone(&address, &db_path, phone).await;
    }
    let existed_before_pair = db_path.exists();

    let db_str = db_path
        .to_str()
        .ok_or_else(|| format!("non-UTF8 db path: {}", db_path.display()))?;
    let store = SqliteStore::new(db_str)
        .await
        .map_err(|e| format!("failed to open WhatsApp SQLite store '{db_str}': {e}"))?;

    let (signal_tx, mut signal_rx) = mpsc::channel::<PairSignal>(16);
    let (cancel_tx, mut cancel_rx) = mpsc::channel::<()>(1);
    let qr_rendered_once = Arc::new(AtomicBool::new(false));
    let pair_succeeded = Arc::new(AtomicBool::new(false));
    let using_phone = phone.is_some();

    let banner = format!(
        "WhatsApp Pairing — scan QR from WhatsApp > Linked Devices (press Esc, q, or Ctrl+C to cancel; timeout {timeout_secs}s)"
    );
    let banner_qr = banner.clone();
    let qr_rendered_cb = Arc::clone(&qr_rendered_once);
    let signal_tx_ev = signal_tx.clone();
    let pair_succeeded_ev = Arc::clone(&pair_succeeded);

    let spool_dir = effective_state_dir(&db_path).map(|d| d.join(PENDING_HISTORY_DIR));
    let mut builder = Bot::builder().with_backend(store);
    if !history_enabled {
        builder = builder.skip_history_sync();
    }
    let mut builder = builder
        .on_pair_code(move |code, timeout| async move {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "qr_or_code",
                    "code": code,
                    "expires_in_secs": timeout.as_secs(),
                }));
            } else {
                render_pair_code_to_stderr(&code, timeout);
            }
        })
        .on_pair_code_error(move |err, _client| async move {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "live_status",
                    "message": format!("Pair code error: {}", err.error),
                }));
            } else {
                pair_eprintln(&format!("❌ WhatsApp pair code error: {}", err.error));
            }
        })
        .on_event(move |event, _client| {
            let signal_tx = signal_tx_ev.clone();
            let pair_succeeded = Arc::clone(&pair_succeeded_ev);
            let spool_dir = spool_dir.clone();
            async move {
                match &*event {
                    Event::HistorySync(lazy) => {
                        if history_enabled
                            && let Some(ref dir) = spool_dir
                        {
                            let _ = spool_history_sync(dir, lazy);
                        }
                    }
                    Event::PairSuccess(_) => {
                        pair_succeeded.store(true, Ordering::Release);
                        // The phone says it is linked. Whoever looks at the code must not wait for
                        // the first full connection, which can take minutes with much history.
                        tokio::spawn(async move {
                            tokio::time::sleep(LINKED_PATIENCE).await;
                            let _ = signal_tx.send(PairSignal::Connected).await;
                        });
                        if json_mode {
                            emit_pair_json(serde_json::json!({
                                "event": "live_status",
                                "message": "Device linked! Completing handshake & saving session…",
                                "progress_pct": 85,
                            }));
                        } else {
                            pair_eprintln(
                                "✅ Device linked! Completing WhatsApp handshake & saving session...",
                            );
                        }
                    }
                    Event::Connected(_) => {
                        pair_succeeded.store(true, Ordering::Release);
                        let _ = signal_tx.send(PairSignal::Connected).await;
                    }
                    Event::PairError(err) => {
                        pair_eprintln(&format!("❌ WhatsApp pairing error: {:?}", err));
                        let _ = signal_tx
                            .send(PairSignal::LoggedOutOrPairError(format!(
                                "WhatsApp pairing error: {}",
                                err.error
                            )))
                            .await;
                    }
                    Event::PairPasskeyRequest(_) => {
                        let msg = "❌ WhatsApp requested Passkey/WebAuthn verification ('SHORTCAKE_PASSKEY') for this account. Try pairing via phone number (`monoharness pair whatsapp --phone <number>`) or wait and retry.";
                        pair_eprintln(msg);
                        let _ = signal_tx
                            .send(PairSignal::FatalError(
                                "WhatsApp requested Passkey/WebAuthn verification ('SHORTCAKE_PASSKEY').".to_owned(),
                            ))
                            .await;
                    }
                    Event::PairPasskeyError(err) => {
                        pair_eprintln(&format!(
                            "❌ WhatsApp requested Passkey/WebAuthn verification ('SHORTCAKE_PASSKEY') for this account ({}). Try pairing via phone number (`monoharness pair whatsapp --phone <number>`) or wait and retry.",
                            err.error
                        ));
                        let _ = signal_tx
                            .send(PairSignal::FatalError(format!(
                                "WhatsApp Passkey/WebAuthn verification failed ('SHORTCAKE_PASSKEY'): {}",
                                err.error
                            )))
                            .await;
                    }
                    Event::ConnectFailure(cf) => {
                        pair_eprintln(&format!("❌ WhatsApp connection failed: {:?}", cf));
                        if cf.reason.is_logged_out()
                            || matches!(
                                cf.reason,
                                ConnectFailureReason::TempBanned
                                    | ConnectFailureReason::AccountLocked
                            )
                        {
                            let _ = signal_tx
                                .send(PairSignal::LoggedOutOrPairError(format!(
                                    "WhatsApp connection failed: {:?}",
                                    cf.reason
                                )))
                                .await;
                        }
                    }
                    Event::PairingQrCodesExhausted(exhausted) => {
                        if !using_phone || exhausted.disconnected {
                            pair_eprintln("⏱️ QR codes expired without scanning.");
                            let _ = signal_tx.send(PairSignal::Exhausted).await;
                        }
                    }
                    Event::LoggedOut(info) => {
                        pair_eprintln(&format!("❌ Logged out during pairing: {:?}", info));
                        let _ = signal_tx
                            .send(PairSignal::LoggedOutOrPairError(format!(
                                "Logged out during pairing: {:?}",
                                info.reason
                            )))
                            .await;
                    }
                    _ => {}
                }
            }
        });

    if !using_phone {
        builder = builder.on_qr_code(move |code, timeout| {
            let banner = banner_qr.clone();
            let rendered_once = Arc::clone(&qr_rendered_cb);
            async move {
                if json_mode {
                    emit_pair_json(serde_json::json!({
                        "event": "qr_or_code",
                        "qr_data": code,
                        "expires_in_secs": timeout.as_secs(),
                    }));
                } else {
                    let is_refresh = rendered_once.swap(true, Ordering::AcqRel);
                    let clear = is_refresh && io::stderr().is_tty();
                    render_qr_to_stderr_with_options(&code, timeout, Some(&banner), clear);
                }
            }
        });
    }

    if let Some(phone_number) = phone {
        builder = builder.with_pair_code(PairCodeOptions {
            phone_number,
            custom_code,
            ..Default::default()
        });
    }

    let bot = builder
        .build()
        .await
        .map_err(|e| format!("failed to build WhatsApp bot: {e}"))?;

    let mut raw_guard = if json_mode {
        RawModeGuard { active: false }
    } else {
        RawModeGuard::enter()
    };
    if json_mode {
        emit_pair_json(serde_json::json!({
            "event": "live_status",
            "message": "Connecting to WhatsApp to request pairing code…",
            "progress_pct": 15,
        }));
    } else {
        pair_eprintln(&banner);
    }

    let watcher_stop = Arc::new(AtomicBool::new(false));
    let watcher_handle = if raw_guard.is_active() {
        Some(spawn_key_cancel_watcher(
            cancel_tx,
            Arc::clone(&watcher_stop),
        ))
    } else {
        drop(cancel_tx);
        None
    };

    let mut handle = bot.spawn();
    let deadline = tokio::time::sleep(Duration::from_secs(timeout_secs));
    tokio::pin!(deadline);

    let mut cleanup_db = false;
    let outcome = tokio::select! {
        _ = &mut handle => {
            if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                cleanup_db = true;
            }
            PairOutcome::Failed("WhatsApp pairing session ended unexpectedly.".to_owned())
        }
        sig = signal_rx.recv() => {
            match sig {
                Some(PairSignal::Connected) => {
                    // Allow persistence manager to flush Signal/ADV keys cleanly to SQLite.
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    let _ = tokio::time::timeout(SHUTDOWN_PATIENCE, handle.shutdown()).await;
                    PairOutcome::Connected
                }
                Some(PairSignal::Exhausted) => {
                    handle.shutdown().await;
                    if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                        cleanup_db = true;
                    }
                    PairOutcome::TimedOut
                }
                Some(PairSignal::LoggedOutOrPairError(msg)) => {
                    handle.shutdown().await;
                    cleanup_db = true;
                    PairOutcome::Failed(msg)
                }
                Some(PairSignal::FatalError(msg)) => {
                    handle.shutdown().await;
                    if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                        cleanup_db = true;
                    }
                    PairOutcome::Failed(msg)
                }
                None => {
                    handle.shutdown().await;
                    if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                        cleanup_db = true;
                    }
                    PairOutcome::Failed("WhatsApp pairing event channel closed.".to_owned())
                }
            }
        }
        _ = &mut deadline => {
            handle.shutdown().await;
            if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                cleanup_db = true;
            }
            PairOutcome::TimedOut
        }
        // Without a keyboard to watch the sender is gone, which is not a wish to cancel.
        Some(()) = cancel_rx.recv() => {
            handle.shutdown().await;
            if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                cleanup_db = true;
            }
            PairOutcome::Cancelled
        }
        _ = tokio::signal::ctrl_c() => {
            handle.shutdown().await;
            if !existed_before_pair && !pair_succeeded.load(Ordering::Acquire) {
                cleanup_db = true;
            }
            PairOutcome::Cancelled
        }
    };

    watcher_stop.store(true, Ordering::Relaxed);
    if let Some(jh) = watcher_handle {
        let _ = jh.join();
    }
    raw_guard.restore();

    if cleanup_db {
        let _ = remove_sqlite_files(&db_path);
    }

    match &outcome {
        PairOutcome::Connected => {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "completed",
                    "summary": "WhatsApp device linked and session saved",
                }));
            } else {
                eprintln!("✅ Session saved to {}", db_path.display());
            }
        }
        PairOutcome::Cancelled => {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "failed",
                    "error": "Pairing cancelled",
                }));
            } else {
                eprintln!("Pairing cancelled by user.");
            }
        }
        PairOutcome::TimedOut => {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "failed",
                    "error": format!("Pairing timed out after {timeout_secs}s"),
                }));
            } else {
                eprintln!(
                    "⏱️ Pairing timed out after {timeout_secs}s without connecting. Retry (`monoharness pair whatsapp --fresh`) or try phone-number pairing (`monoharness pair whatsapp --phone <country_code+number>`)."
                );
            }
        }
        PairOutcome::Failed(err) => {
            if json_mode {
                emit_pair_json(serde_json::json!({
                    "event": "failed",
                    "error": err,
                }));
            }
        }
    }

    Ok(outcome)
}

/// Captures any inline `blob/put` payloads into `blob_lookup` before `PersistentBodyRuntime`
/// handles them so outbound `chat.send_media` / `chat.send_sticker` can resolve `blob_ref`.
fn mirror_blob_put_if_present(line: &str, blob_lookup: &MemoryBlobLookup) {
    let Ok(val) = serde_json::from_str::<Value>(line) else {
        return;
    };
    if val.get("method").and_then(Value::as_str) != Some("blob/put") {
        return;
    }
    let Ok(params) = serde_json::from_value::<monoharness_body_sdk::BlobPutParams>(
        val.get("params").cloned().unwrap_or(Value::Null),
    ) else {
        return;
    };
    if let Ok(digest) = monoharness_body_sdk::verify_blob_put(&params)
        && let Some(inline) = params.inline_bytes
    {
        let blob_ref = format!("blob://sha256/{digest}");
        blob_lookup.insert(blob_ref, inline.0);
    }
}

fn run_offline_stdio(body_id: String, config: WhatsAppPluginConfig) -> Result<(), String> {
    let blob_lookup = MemoryBlobLookup::default();
    let mut runtime = PersistentBodyRuntime::new(resolve_state_dir_from_env());
    let mut body = WhatsAppBody::offline(BodyId::new(body_id))
        .with_config(config)
        .with_blob_lookup(blob_lookup.clone());

    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut writer = stdout.lock();
    for line in stdin.lock().lines() {
        let line = line.map_err(|e| format!("stdin read error: {e}"))?;
        mirror_blob_put_if_present(&line, &blob_lookup);
        if let Some(out) = runtime.dispatch_line(&line, &mut body) {
            writeln!(writer, "{out}").map_err(|e| format!("stdout write error: {e}"))?;
            writer
                .flush()
                .map_err(|e| format!("stdout flush error: {e}"))?;
        }
    }
    Ok(())
}

type PendingOutbound = Arc<Mutex<HashMap<RpcId, oneshot::Sender<Waist2Response<Value>>>>>;

/// The line that hands `percept` to the gateway, and where its answer arrives.
fn percept_request(
    outbound: &Mutex<OutboundBuilder>,
    pending: &PendingOutbound,
    percept: monoharness_body_sdk::PerceptEmitParams,
) -> Option<(String, oneshot::Receiver<Waist2Response<Value>>)> {
    let id = outbound.lock().expect("outbound lock").next_rpc_id();
    let req = Waist2Request::new(
        Some(id.clone()),
        monoharness_body_sdk::Waist2Method::PerceptEmit,
        percept,
    );
    let wire = serde_json::to_string(&req).ok()?;
    let (tx, rx) = oneshot::channel();
    pending.lock().expect("pending lock").insert(id, tx);
    Some((wire, rx))
}

struct StdioBlobStager {
    rt: tokio::runtime::Handle,
    outbound: Arc<Mutex<OutboundBuilder>>,
    pending: PendingOutbound,
    stdout_tx: mpsc::Sender<String>,
}

impl BlobStager for StdioBlobStager {
    fn stage_blob(
        &mut self,
        bytes: &[u8],
        content_type: Option<&str>,
        scope_id: Option<&str>,
    ) -> Result<BlobPutResult, String> {
        let req = {
            let mut ob = self
                .outbound
                .lock()
                .map_err(|_| "outbound builder lock poisoned".to_owned())?;
            ob.blob_put(bytes, content_type, scope_id)
        };
        let req_id = req
            .id
            .clone()
            .ok_or_else(|| "missing rpc id on blob/put".to_owned())?;
        let wire = serde_json::to_string(&req)
            .map_err(|e| format!("failed to serialize blob/put: {e}"))?;

        let (tx, rx) = oneshot::channel();
        {
            let mut map = self
                .pending
                .lock()
                .map_err(|_| "pending map lock poisoned".to_owned())?;
            map.insert(req_id.clone(), tx);
        }

        if self.stdout_tx.blocking_send(wire).is_err() {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&req_id);
            }
            return Err("stdout channel closed while staging blob".to_owned());
        }

        let resp = self.rt.block_on(async {
            match tokio::time::timeout(Duration::from_secs(10), rx).await {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(_)) => Err("blob/put response channel dropped".to_owned()),
                Err(_) => Err("timed out waiting for Gateway blob/put response".to_owned()),
            }
        });

        let resp = match resp {
            Ok(r) => r,
            Err(err) => {
                if let Ok(mut map) = self.pending.lock() {
                    map.remove(&req_id);
                }
                return Err(err);
            }
        };

        if let Some(err) = resp.error {
            return Err(format!(
                "Gateway rejected blob/put [{}]: {}",
                err.code, err.message
            ));
        }
        let val = resp
            .result
            .ok_or_else(|| "Gateway blob/put response missing result".to_owned())?;
        serde_json::from_value::<BlobPutResult>(val)
            .map_err(|e| format!("invalid Gateway BlobPutResult: {e}"))
    }
}

/// Events delivered to [`serve`] from either live WhatsApp or `fake-phone`.
enum ServeEvent {
    Wa(Arc<Event>),
    #[cfg(feature = "fake-phone")]
    ChannelTitle(whatsapp_rust::Jid, String),
    #[cfg(feature = "fake-phone")]
    ChannelMessages(Vec<ChannelMessage>),
    #[cfg(feature = "fake-phone")]
    Groups,
}

/// Ends the plugin after the phone removed this device: its session can never be used again, and
/// without it `status` says that a device must be linked.
fn end_unlinked(db_path: &Path) -> ! {
    if let Err(err) = remove_sqlite_files(db_path) {
        eprintln!("the ended WhatsApp session was not removed: {err}");
    }
    eprintln!("WhatsApp removed this device: link it again");
    std::process::exit(1);
}

#[cfg(feature = "fake-phone")]
fn next_reconnect_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

#[cfg(feature = "fake-phone")]
fn sleep_unless_stopped(stop: &AtomicBool, total: Duration) -> bool {
    let mut slept = Duration::ZERO;
    while slept < total {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        let step = (total - slept).min(Duration::from_millis(25));
        std::thread::sleep(step);
        slept += step;
    }
    !stop.load(Ordering::Acquire)
}

/// The same as [`run_live_stdio`], with a phone at a local address in place of WhatsApp's servers.
#[cfg(feature = "fake-phone")]
async fn run_with_fake_phone(
    address: &str,
    db_path: &Path,
    body_id: String,
    config: WhatsAppPluginConfig,
) -> Result<(), String> {
    use body_whatsapp::fake_phone::{FromPhone, call};
    let db = db_path.to_str().ok_or("non-UTF8 db path")?;
    let store = SqliteStore::new(db).await.map_err(|e| e.to_string())?;
    let device = store.load_device_data_for_device(1).await;
    let own = device.map_err(|e| e.to_string())?.and_then(|d| d.pn);
    let hello = serde_json::json!({ "op": "serve", "own": own.as_ref().map(ToString::to_string) });
    let (phone, mut line) = call(address, &hello, own)?;
    let phone_slot = phone.stream_slot();
    let reader_slot = Arc::clone(&phone_slot);
    let stop_slot = Arc::clone(&phone_slot);
    let stop_flag = Arc::new(AtomicBool::new(false));
    let reader_stop = Arc::clone(&stop_flag);
    let reader_addr = address.to_owned();
    let (live_tx, live_rx) = std::sync::mpsc::channel::<ServeEvent>();
    let (history_tx, history_rx) = std::sync::mpsc::channel::<ServeEvent>();
    let state_dir = effective_state_dir(db_path);
    let session = db_path.to_owned();
    let reader = std::thread::spawn(move || {
        const INITIAL_DELAY: Duration = Duration::from_millis(200);
        const MAX_DELAY: Duration = Duration::from_secs(5);
        const GOOD_CONN_WINDOW: Duration = Duration::from_secs(2);
        let mut delay = INITIAL_DELAY;
        loop {
            let connected_at = std::time::Instant::now();
            let mut saw_message = false;
            while let Some(happened) = line.next() {
                saw_message = true;
                match happened {
                    FromPhone::LoggedOut => end_unlinked(&session),
                    FromPhone::Message(m) => {
                        let event = Event::Messages(
                            whatsapp_rust::types::events::MessageBatch::builder()
                                .messages(vec![*m].into())
                                .origin(whatsapp_rust::types::events::BatchOrigin::Live)
                                .build(),
                        );
                        if live_tx.send(ServeEvent::Wa(Arc::new(event))).is_err() {
                            return;
                        }
                    }
                    FromPhone::Groups => {
                        if live_tx.send(ServeEvent::Groups).is_err() {
                            return;
                        }
                    }
                    FromPhone::HistorySync(sync) => {
                        if history_tx
                            .send(ServeEvent::Wa(Arc::new(Event::HistorySync(sync))))
                            .is_err()
                        {
                            return;
                        }
                    }
                    FromPhone::Channel { jid, title } => {
                        if live_tx.send(ServeEvent::ChannelTitle(jid, title)).is_err() {
                            return;
                        }
                    }
                    FromPhone::ChannelMessages { messages } => {
                        if history_tx
                            .send(ServeEvent::ChannelMessages(messages))
                            .is_err()
                        {
                            return;
                        }
                    }
                    _ => {}
                }
            }
            // Mark disconnected immediately so sends fail with "nothing was sent" before writing.
            reader_slot.lock().expect("phone slot").take();
            if reader_stop.load(Ordering::Acquire) {
                break;
            }
            // Reset backoff only after a genuinely working connection (not an immediate hangup).
            if saw_message || connected_at.elapsed() >= GOOD_CONN_WINDOW {
                delay = INITIAL_DELAY;
            }
            loop {
                if !sleep_unless_stopped(&reader_stop, delay) {
                    return;
                }
                delay = next_reconnect_backoff(delay, MAX_DELAY);
                if let Ok(new_stream) = line.reconnect(&reader_addr, &hello) {
                    *reader_slot.lock().expect("phone slot") = Some(new_stream);
                    break;
                }
            }
        }
    });
    serve(
        phone,
        live_rx,
        history_rx,
        now_epoch_ms(),
        body_id,
        config,
        state_dir,
        None,
        async move {
            stop_flag.store(true, Ordering::Release);
            if let Some(stream) = stop_slot.lock().expect("phone slot").take() {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            let _ = tokio::task::spawn_blocking(move || reader.join()).await;
        },
    )
    .await
}

/// Links the phone at a local address, with the same steps on the gateway's screen.
#[cfg(feature = "fake-phone")]
async fn pair_fake_phone(
    address: &str,
    db_path: &Path,
    phone: Option<String>,
) -> Result<PairOutcome, String> {
    use body_whatsapp::fake_phone::{FromPhone, call};
    let say = |v: Value| emit_pair_json(v);
    say(
        serde_json::json!({ "event": "live_status", "message": "Connecting to WhatsApp to request pairing code…", "progress_pct": 15 }),
    );
    let (_phone, mut line) = call(
        address,
        &serde_json::json!({ "op": "pair", "phone": phone }),
        None,
    )?;
    while let Some(happened) = line.next() {
        match happened {
            FromPhone::Qr(code) => say(
                serde_json::json!({ "event": "qr_or_code", "qr_data": code, "expires_in_secs": 60 }),
            ),
            FromPhone::Code(code) => say(
                serde_json::json!({ "event": "qr_or_code", "code": code, "expires_in_secs": 180 }),
            ),
            FromPhone::Linked(own) => {
                say(
                    serde_json::json!({ "event": "live_status", "message": "Device linked! Completing handshake & saving session…", "progress_pct": 85 }),
                );
                ensure_parent_dir(db_path)?;
                let db = db_path.to_str().ok_or("non-UTF8 db path")?;
                let store = SqliteStore::new(db).await.map_err(|e| e.to_string())?;
                let id = store.create_new_device().await.map_err(|e| e.to_string())?;
                let device = store.load_device_data_for_device(id).await;
                let mut device = device.map_err(|e| e.to_string())?.ok_or("no device")?;
                device.pn = Some(own);
                let saved = store.save_device_data_for_device(1, &device).await;
                saved.map_err(|e| e.to_string())?;
                say(
                    serde_json::json!({ "event": "completed", "summary": "WhatsApp device linked and session saved" }),
                );
                return Ok(PairOutcome::Connected);
            }
            _ => {}
        }
    }
    say(serde_json::json!({ "event": "failed", "error": "Pairing timed out" }));
    Ok(PairOutcome::TimedOut)
}

async fn run_live_stdio(
    db_path: PathBuf,
    body_id: String,
    config: WhatsAppPluginConfig,
) -> Result<(), String> {
    ensure_parent_dir(&db_path)?;
    #[cfg(feature = "fake-phone")]
    if let Ok(address) = env::var(body_whatsapp::fake_phone::ENV_ADDRESS) {
        return run_with_fake_phone(&address, &db_path, body_id, config).await;
    }
    let db_str = db_path
        .to_str()
        .ok_or_else(|| format!("non-UTF8 db path: {}", db_path.display()))?;
    let store = SqliteStore::new(db_str)
        .await
        .map_err(|e| format!("failed to open WhatsApp SQLite store '{db_str}': {e}"))?;

    let known = effective_state_dir(&db_path).map(|dir| Contacts::load_from_dir(&dir));
    let has_names = known.is_some_and(|names| !names.is_empty());
    if !has_names {
        forget_contact_version(&store).await;
    }

    let boot_ts_ms = now_epoch_ms();
    let (live_tx, live_rx) = std::sync::mpsc::channel::<ServeEvent>();
    let (history_tx, history_rx) = std::sync::mpsc::channel::<ServeEvent>();
    // Shared so shutdown can drop both senders even though whatsapp-rust keeps event
    // handlers alive for as long as any `Arc<Client>` clone exists.
    let event_senders = Arc::new(Mutex::new(Some((live_tx, history_tx))));
    let event_senders_cb = Arc::clone(&event_senders);

    let mut builder = Bot::builder().with_backend(store);
    if !config.history {
        builder = builder.skip_history_sync();
    }
    let files =
        effective_state_dir(&db_path).map_or_else(Files::default, |dir| Files::load_from_dir(&dir));
    let session = db_path.clone();
    let names_asked = AtomicBool::new(has_names);
    let bot = builder
        .on_qr_code(|code, timeout| async move {
            render_qr_to_stderr(&code, timeout);
        })
        .on_pair_code(|code, timeout| async move {
            render_pair_code_to_stderr(&code, timeout);
        })
        .on_event_for(
            &[
                EventKind::Messages,
                EventKind::Connected,
                EventKind::LoggedOut,
                EventKind::ConnectFailure,
                EventKind::HistorySync,
                EventKind::ContactUpdate,
            ],
            move |event, client| {
                match &*event {
                    Event::LoggedOut(_) => end_unlinked(&session),
                    Event::ConnectFailure(why) if why.reason.is_logged_out() => {
                        end_unlinked(&session)
                    }
                    // The names came while the phone was linked, before anybody was here to hear them.
                    Event::Connected(_) if !names_asked.swap(true, Ordering::AcqRel) => {
                        tokio::spawn(async move {
                            client
                                .process_sync_task(MajorSyncTask::AppStateSync {
                                    name: WAPatchName::CriticalUnblockLow,
                                    full_sync: true,
                                })
                                .await;
                        });
                    }
                    _ => {}
                }
                if let Some((live_tx, history_tx)) = event_senders_cb
                    .lock()
                    .expect("event senders lock")
                    .as_ref()
                {
                    if matches!(&*event, Event::HistorySync(_)) {
                        let _ = history_tx.send(ServeEvent::Wa(event));
                    } else {
                        let _ = live_tx.send(ServeEvent::Wa(event));
                    }
                }
                async {}
            },
        )
        .build()
        .await
        .map_err(|e| format!("failed to build WhatsApp bot: {e}"))?;

    let bot_handle = bot.spawn();
    let transport =
        LiveWhatsAppTransport::new(bot_handle.client(), tokio::runtime::Handle::current());
    let state_dir = effective_state_dir(&db_path);
    let fetch = FetchFile::new(files, bot_handle.client());
    serve(
        transport,
        live_rx,
        history_rx,
        boot_ts_ms,
        body_id,
        config,
        state_dir,
        Some(fetch),
        async move {
            bot_handle.shutdown().await;
            drop(event_senders.lock().expect("event senders lock").take());
        },
    )
    .await?;
    Ok(())
}

/// WhatsApp gives the whole address book only to a device that has seen nothing of it. One that has
/// lost the names, or heard them while nobody kept them, starts from the beginning.
async fn forget_contact_version(store: &SqliteStore) {
    let book = WAPatchName::CriticalUnblockLow.as_str();
    if let Err(err) = store.set_version(book, HashState::default()).await {
        eprintln!("whatsapp: the address book is not read anew: {err}");
    }
}

/// Writes what the WhatsApp library warns about to the log of the gateway.
struct Warnings;

impl log::Log for Warnings {
    fn enabled(&self, about: &log::Metadata) -> bool {
        about.level() <= log::max_level()
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("whatsapp library: {}", record.args());
        }
    }

    fn flush(&self) {}
}

/// Answers `blob/get` for the file of a message beside everything else, for the phone may take long.
struct FetchFile {
    files: Files,
    client: Arc<whatsapp_rust::Client>,
}

impl FetchFile {
    fn new(files: Files, client: Arc<whatsapp_rust::Client>) -> Self {
        Self { files, client }
    }

    /// `false` when `line` asks for something else.
    fn takes(&self, line: &str, answers: &mpsc::Sender<String>) -> bool {
        if !line.contains("blob/get") {
            return false;
        }
        let Ok(asked) = serde_json::from_str::<Waist2Request<BlobGetParams>>(line) else {
            return false;
        };
        let Some(of) = FileRef::parse(&asked.params.blob_ref) else {
            return false;
        };
        let (files, client, answers) = (
            self.files.clone(),
            Arc::clone(&self.client),
            answers.clone(),
        );
        tokio::spawn(async move {
            let answer = match files.fetch(&client, &of).await {
                Ok(bytes) => Waist2Response::ok(
                    asked.id,
                    BlobGetResult {
                        blob_ref: asked.params.blob_ref,
                        sha256: sha256_hex(&bytes),
                        byte_len: bytes.len() as u64,
                        bytes: Some(OpaquePayload(bytes)),
                    },
                ),
                Err(why) => {
                    eprintln!("whatsapp: a file was not fetched: {why}");
                    Waist2Response::err(
                        asked.id,
                        Waist2Error::invalid_receipt_transition(format!("file not found: {why}")),
                    )
                }
            };
            if let Ok(line) = serde_json::to_string(&answer) {
                let _ = answers.send(line).await;
            }
        });
        true
    }
}

/// Carries messages between WhatsApp and the gateway until the gateway closes the line.
#[allow(clippy::too_many_arguments)]
async fn serve<T: WhatsAppTransport + Send + 'static>(
    transport: T,
    live_rx: std::sync::mpsc::Receiver<ServeEvent>,
    history_rx: std::sync::mpsc::Receiver<ServeEvent>,
    boot_ts_ms: u64,
    body_id: String,
    config: WhatsAppPluginConfig,
    state_dir: Option<PathBuf>,
    files: Option<FetchFile>,
    stop_connection: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let rt_handle = tokio::runtime::Handle::current();
    let blob_lookup = MemoryBlobLookup::default();
    let grace_ms = config.history_grace_secs.saturating_mul(1_000);
    let history_enabled = config.history;
    let history_days = config.history_days;
    let auto_mark_read = config.auto_mark_read && !config.read_only;
    let read_only = config.read_only;
    let body = Arc::new(Mutex::new(
        WhatsAppBody::new(BodyId::new(body_id), transport)
            .with_live_mode(true)
            .with_config(config)
            .with_blob_lookup(blob_lookup.clone()),
    ));
    let runtime = Arc::new(Mutex::new(PersistentBodyRuntime::new(
        resolve_state_dir_from_env(),
    )));

    let (stdout_tx, mut stdout_rx) = mpsc::channel::<String>(256);
    let stdout_task = tokio::task::spawn_blocking(move || {
        let stdout = io::stdout();
        let mut lock = stdout.lock();
        while let Some(line) = stdout_rx.blocking_recv() {
            if writeln!(lock, "{line}").is_err() || lock.flush().is_err() {
                break;
            }
        }
    });

    let pending_outbound: PendingOutbound = Arc::new(Mutex::new(HashMap::new()));
    let outbound_builder = Arc::new(Mutex::new(OutboundBuilder::new("body-whatsapp")));

    // Dedicated blocking RPC worker ensures sequential execution without blocking stdin reads.
    let (rpc_tx, mut rpc_rx) = mpsc::channel::<String>(128);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let rpc_body = Arc::clone(&body);
    let rpc_runtime = Arc::clone(&runtime);
    let rpc_stdout = stdout_tx.clone();
    let rpc_blob_lookup = blob_lookup.clone();
    let rpc_pending = Arc::clone(&pending_outbound);
    let rpc_worker = tokio::task::spawn_blocking(move || {
        let mut shutdown_tx = Some(shutdown_tx);
        while let Some(line) = rpc_rx.blocking_recv() {
            mirror_blob_put_if_present(&line, &rpc_blob_lookup);
            let is_shutdown = serde_json::from_str::<Value>(&line)
                .ok()
                .and_then(|v| {
                    v.get("method")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
                .is_some_and(|m| m == "body/shutdown");

            let out = {
                let mut rt_guard = rpc_runtime.lock().expect("runtime lock");
                let mut body_guard = rpc_body.lock().expect("body lock");
                body_guard.set_now_ms(now_epoch_ms());
                rt_guard.dispatch_line(&line, &mut *body_guard)
            };

            if let Some(out_line) = out
                && rpc_stdout.blocking_send(out_line).is_err()
            {
                break;
            }

            if is_shutdown {
                if let Ok(mut map) = rpc_pending.lock() {
                    map.clear();
                }
                if let Some(tx) = shutdown_tx.take() {
                    let _ = tx.send(());
                }
                break;
            }
        }
    });

    // Dedicated inbound WhatsApp event translator task.
    // Live events always take priority over queued history batches.
    let stopping = Arc::new(AtomicBool::new(false));
    let ev_stopping = Arc::clone(&stopping);
    let ev_body = Arc::clone(&body);
    let ev_stdout = stdout_tx.clone();
    let ev_pending = Arc::clone(&pending_outbound);
    let ev_outbound = Arc::clone(&outbound_builder);
    let ev_rt = rt_handle.clone();
    let files = files.map(Arc::new);
    let fetch_of_events = files.clone();
    let event_worker = tokio::task::spawn_blocking(move || {
        use std::collections::VecDeque;
        use std::sync::mpsc::RecvTimeoutError;

        let mut emitted_log = state_dir
            .as_deref()
            .map_or_else(EmittedLog::in_memory, EmittedLog::load_from_dir);
        let mut on_demand_log = state_dir
            .as_deref()
            .map_or_else(OnDemandLog::in_memory, OnDemandLog::load_from_dir);
        let pending_dir = state_dir.as_deref().map(|d| d.join(PENDING_HISTORY_DIR));
        let mut translator = InboundTranslator::new(boot_ts_ms)
            .with_grace_ms(grace_ms)
            .with_history(history_enabled, history_days)
            .with_read_only(read_only);
        if let Some(fetch) = &fetch_of_events {
            translator.files = fetch.files.clone();
        }
        translator.contacts = state_dir
            .as_deref()
            .map_or_else(Contacts::default, Contacts::load_from_dir);
        let mut stager = StdioBlobStager {
            rt: ev_rt.clone(),
            outbound: Arc::clone(&ev_outbound),
            pending: Arc::clone(&ev_pending),
            stdout_tx: ev_stdout.clone(),
        };
        let mut seq: u64 = 0;

        struct PendingChunk {
            spool_path: Option<PathBuf>,
            items: VecDeque<(String, String, monoharness_body_sdk::PerceptEmitParams)>,
            failed: bool,
        }
        let mut pending_chunks: VecDeque<PendingChunk> = VecDeque::new();

        let unheard = Arc::new(Mutex::new(
            state_dir
                .as_deref()
                .map_or_else(UnheardLog::default, UnheardLog::load_from_dir),
        ));
        let hand_over = |n: u64, percept: monoharness_body_sdk::PerceptEmitParams| {
            let (outbound, pending) = (Arc::clone(&ev_outbound), Arc::clone(&ev_pending));
            let (stdout, unheard) = (ev_stdout.clone(), Arc::clone(&unheard));
            // The first try is sent here, so that messages keep their order.
            let Some((wire, mut answer)) = percept_request(&outbound, &pending, percept.clone())
            else {
                return;
            };
            if stdout.blocking_send(wire).is_err() {
                return;
            }
            ev_rt.spawn(async move {
                // Without an answer the gateway has stopped. The message waits for the next start.
                while let Ok(resp) = answer.await {
                    if resp.error.is_none_or(|e| e.code != RPC_BACKPRESSURE) {
                        unheard.lock().expect("unheard lock").heard(n);
                        return;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let Some((wire, next)) = percept_request(&outbound, &pending, percept.clone())
                    else {
                        return;
                    };
                    if stdout.send(wire).await.is_err() {
                        return;
                    }
                    answer = next;
                }
            });
        };
        let send_percept = |percept: monoharness_body_sdk::PerceptEmitParams| {
            let n = unheard.lock().expect("unheard lock").add(&percept);
            if !ev_stopping.load(Ordering::Acquire) {
                hand_over(n, percept);
            }
        };

        let send_percept_and_wait = |percept: monoharness_body_sdk::PerceptEmitParams| -> bool {
            if ev_stopping.load(Ordering::Acquire) {
                return false;
            }
            let (req_id, wire) = {
                let mut ob = ev_outbound.lock().expect("outbound lock");
                let id = ob.next_rpc_id();
                let req = monoharness_body_sdk::Waist2Request::new(
                    Some(id.clone()),
                    monoharness_body_sdk::Waist2Method::PerceptEmit,
                    percept,
                );
                match serde_json::to_string(&req) {
                    Ok(w) => (id, w),
                    Err(_) => return false,
                }
            };
            let (tx, rx) = oneshot::channel();
            {
                let Ok(mut map) = ev_pending.lock() else {
                    return false;
                };
                map.insert(req_id.clone(), tx);
            }
            if ev_stdout.blocking_send(wire).is_err() {
                if let Ok(mut map) = ev_pending.lock() {
                    map.remove(&req_id);
                }
                return false;
            }
            match ev_rt.block_on(async { tokio::time::timeout(HISTORY_ACK_TIMEOUT, rx).await }) {
                Ok(Ok(resp)) => resp.error.is_none(),
                _ => {
                    if let Ok(mut map) = ev_pending.lock() {
                        map.remove(&req_id);
                    }
                    false
                }
            }
        };

        let send_approval = |resolve: monoharness_body_sdk::ApprovalResolveParams| {
            let req = {
                let mut ob = ev_outbound.lock().expect("outbound lock");
                let id = ob.next_rpc_id();
                monoharness_body_sdk::Waist2Request::new(
                    Some(id),
                    monoharness_body_sdk::Waist2Method::ApprovalResolve,
                    resolve,
                )
            };
            if let Ok(wire) = serde_json::to_string(&req) {
                let _ = ev_stdout.blocking_send(wire);
            }
        };

        let maybe_request_older_history =
            |sync_type: i32,
             oldest_per_chat: Vec<body_whatsapp::OldestChatMessage>,
             on_demand_log: &mut OnDemandLog| {
                let is_recent = sync_type
                    == whatsapp_rust::waproto::whatsapp::history_sync::HistorySyncType::Recent
                        as i32;
                if !history_enabled || !is_recent {
                    return;
                }
                for anchor in oldest_per_chat {
                    let key = bare_jid_string(&anchor.chat_jid);
                    if on_demand_log.contains(&key) {
                        continue;
                    }
                    let res = {
                        let mut body_guard = ev_body.lock().expect("body lock");
                        let (transport, _, _) = body_guard.inbound_context_mut();
                        transport.fetch_message_history(
                            &anchor.chat_jid,
                            &anchor.msg_id,
                            anchor.from_me,
                            anchor.timestamp_ms,
                            ON_DEMAND_HISTORY_COUNT,
                        )
                    };
                    if res.is_ok() {
                        on_demand_log.record(&key);
                    }
                }
                let _ = on_demand_log.flush();
            };

        // Resume any history sync chunks persisted across restarts (files stay until fully acked).
        if history_enabled && let Some(ref dir) = pending_dir {
            for (path, sync) in load_spooled_history(dir) {
                seq = seq.saturating_add(1);
                let prefix = format!("wa-spool-{boot_ts_ms}-{seq}");
                let batch = {
                    let mut body_guard = ev_body.lock().expect("body lock");
                    let (transport, echo_reg, _) = body_guard.inbound_context_mut();
                    translator.translate_history_sync_batch(
                        &sync,
                        transport,
                        echo_reg,
                        &emitted_log,
                        &mut stager,
                        &prefix,
                    )
                };
                maybe_request_older_history(
                    sync.sync_type(),
                    batch.oldest_per_chat,
                    &mut on_demand_log,
                );
                if batch.percepts.is_empty() {
                    let _ = fs::remove_file(&path);
                } else {
                    pending_chunks.push_back(PendingChunk {
                        spool_path: Some(path),
                        items: batch.percepts.into(),
                        failed: false,
                    });
                }
            }
        }

        // The groups of the account: who is in them, who may write, and that they are there at all.
        let know_groups = |translator: &mut InboundTranslator,
                           emitted_log: &EmittedLog,
                           pending_chunks: &mut VecDeque<PendingChunk>| {
            let mut body_guard = ev_body.lock().expect("body lock");
            let (transport, _, _) = body_guard.inbound_context_mut();
            let mut items = VecDeque::new();
            let mut may_write = Vec::new();
            for g in transport.get_participating_groups().unwrap_or_default() {
                translator.set_group_title(&g.jid, g.title.clone());
                translator.set_group_announcement(&g.jid, g.is_announcement, g.own_is_admin);
                may_write.push((jid_to_place(&g.jid), !g.is_announcement || g.own_is_admin));
                let known = translator.group_known(&g, transport);
                items.extend(known.filter(|(chat, id, _)| !emitted_log.contains(chat, id)));
                translator.group_audience.seed(&g.jid, g.participants);
            }
            for (place, may) in may_write {
                body_guard.register_place(place.clone());
                body_guard.set_group_write_access(&place, may);
            }
            if !items.is_empty() {
                pending_chunks.push_back(PendingChunk {
                    spool_path: None,
                    items,
                    failed: false,
                });
            }
        };

        let handle_live = |ev: ServeEvent,
                           translator: &mut InboundTranslator,
                           emitted_log: &mut EmittedLog,
                           stager: &mut StdioBlobStager,
                           pending_chunks: &mut VecDeque<PendingChunk>,
                           seq: &mut u64| {
            match ev {
                #[cfg(feature = "fake-phone")]
                ServeEvent::ChannelTitle(jid, title) => {
                    translator.set_channel_title(&jid, title);
                }
                #[cfg(feature = "fake-phone")]
                ServeEvent::Groups => know_groups(translator, emitted_log, pending_chunks),
                #[cfg(feature = "fake-phone")]
                ServeEvent::ChannelMessages(_) => {}
                ServeEvent::Wa(event) => match &*event {
                    Event::ContactUpdate(update) => {
                        let Some(contact) = ContactName::of(update) else {
                            return;
                        };
                        translator.contacts.learn(&contact);
                        translator.contacts.save();
                        let known = {
                            let mut body_guard = ev_body.lock().expect("body lock");
                            let (transport, _, _) = body_guard.inbound_context_mut();
                            translator.person_known(&contact, transport)
                        };
                        if let Some(item) = known
                            && !emitted_log.contains(&item.0, &item.1)
                        {
                            pending_chunks.push_back(PendingChunk {
                                spool_path: None,
                                items: VecDeque::from([item]),
                                failed: false,
                            });
                        }
                    }
                    Event::Connected(_) => {
                        eprintln!("WhatsApp live session connected.");
                        know_groups(translator, emitted_log, pending_chunks);
                        let own = {
                            let mut body_guard = ev_body.lock().expect("body lock");
                            let (transport, _, _) = body_guard.inbound_context_mut();
                            InboundTranslator::own_contact(transport)
                                .and_then(|own| translator.person_known(&own, transport))
                        };
                        if let Some(own) = own
                            && !emitted_log.contains(&own.0, &own.1)
                        {
                            pending_chunks.push_back(PendingChunk {
                                spool_path: None,
                                items: VecDeque::from([own]),
                                failed: false,
                            });
                        }
                        let channels = {
                            let mut body_guard = ev_body.lock().expect("body lock");
                            let (transport, _, _) = body_guard.inbound_context_mut();
                            transport.list_channels().unwrap_or_default()
                        };
                        for ch in channels {
                            translator.set_channel_title(&ch.jid, ch.title);
                            let mut msgs = {
                                let mut body_guard = ev_body.lock().expect("body lock");
                                let (transport, _, _) = body_guard.inbound_context_mut();
                                let _ = transport.subscribe_channel_live(&ch.jid);
                                if history_enabled {
                                    transport
                                        .get_channel_messages(&ch.jid, 0)
                                        .unwrap_or_default()
                                } else {
                                    Vec::new()
                                }
                            };
                            if !msgs.is_empty() {
                                *seq = seq.saturating_add(1);
                                let prefix = format!("wa-chan-{boot_ts_ms}-{}", *seq);
                                let items = {
                                    let mut body_guard = ev_body.lock().expect("body lock");
                                    let (transport, echo_reg, _) = body_guard.inbound_context_mut();
                                    translator.translate_channel_messages_batch(
                                        &mut msgs,
                                        transport,
                                        echo_reg,
                                        emitted_log,
                                        stager,
                                        &prefix,
                                    )
                                };
                                if !items.is_empty() {
                                    pending_chunks.push_back(PendingChunk {
                                        spool_path: None,
                                        items: items.into(),
                                        failed: false,
                                    });
                                }
                            }
                        }
                    }
                    Event::Messages(batch) => {
                        let mut sorted: Vec<_> = batch.iter().collect();
                        if matches!(
                            batch.origin,
                            whatsapp_rust::types::events::BatchOrigin::OfflineDrain
                        ) {
                            sorted.sort_by_key(|m| {
                                (
                                    bare_jid_string(&m.info.source.chat),
                                    m.info.timestamp.timestamp_millis(),
                                    m.info.id.as_str(),
                                )
                            });
                        }
                        for inbound in sorted {
                            let chat_key = bare_jid_string(&inbound.info.source.chat);
                            if emitted_log.contains(&chat_key, &inbound.info.id) {
                                continue;
                            }
                            *seq = seq.saturating_add(1);
                            let key = format!("wa-inbound-{boot_ts_ms}-{}", *seq);
                            let action_opt = {
                                let mut body_guard = ev_body.lock().expect("body lock");
                                let action = {
                                    let (transport, echo_reg, pending_approvals) =
                                        body_guard.inbound_context_mut();
                                    translator.translate_inbound_action(
                                        inbound,
                                        transport,
                                        echo_reg,
                                        pending_approvals,
                                        stager,
                                        key,
                                    )
                                };
                                if let Some(InboundAction::PerceptEmit(ref percept)) = action {
                                    body_guard.register_place(percept.place.clone());
                                    let is_channel =
                                        whatsapp_rust::wacore_binary::JidExt::is_newsletter(
                                            &inbound.info.source.chat,
                                        );
                                    let is_history =
                                        serde_json::from_slice::<Value>(percept.payload.as_bytes())
                                            .ok()
                                            .and_then(|v| v.get("history").and_then(Value::as_bool))
                                            .unwrap_or(false);
                                    if auto_mark_read
                                        && !is_history
                                        && !inbound.info.source.is_from_me
                                        && !is_channel
                                        && !percept.addressees.is_empty()
                                    {
                                        // whatsapp-rust: `sender` (the `participant` attr) is only
                                        // valid for group messages.
                                        let source = &inbound.info.source;
                                        let is_group =
                                            whatsapp_rust::wacore_binary::JidExt::is_group(
                                                &source.chat,
                                            );
                                        body_guard.note_unread(
                                            percept.place.clone(),
                                            UnreadMessage {
                                                chat: source.chat.clone(),
                                                sender: is_group.then(|| source.sender.clone()),
                                                id: inbound.info.id.clone(),
                                            },
                                        );
                                    }
                                }
                                action
                            };
                            match action_opt {
                                Some(InboundAction::PerceptEmit(percept)) => {
                                    emitted_log.record(&chat_key, &inbound.info.id);
                                    send_percept(*percept);
                                }
                                Some(InboundAction::ApprovalResolve(resolve)) => {
                                    emitted_log.record(&chat_key, &inbound.info.id);
                                    send_approval(*resolve);
                                }
                                None => {}
                            }
                        }
                        let _ = emitted_log.flush();
                    }
                    _ => {}
                },
            }
        };

        let left = unheard.lock().expect("unheard lock").waiting();
        for (n, percept) in left {
            hand_over(n, percept);
        }

        let mut live_closed = false;
        let mut history_closed = false;
        while !live_closed || !history_closed || !pending_chunks.is_empty() {
            // Drain all ready live events first so they always pass ahead of history.
            while let Ok(ev) = live_rx.try_recv() {
                handle_live(
                    ev,
                    &mut translator,
                    &mut emitted_log,
                    &mut stager,
                    &mut pending_chunks,
                    &mut seq,
                );
            }

            // Pull queued history items when no chunk is waiting.
            if pending_chunks.is_empty() && !history_closed {
                match history_rx.try_recv() {
                    Ok(ServeEvent::Wa(event)) => {
                        if let Event::HistorySync(lazy) = &*event
                            && history_enabled
                        {
                            let spool_path = pending_dir
                                .as_deref()
                                .and_then(|dir| spool_history_sync(dir, lazy));
                            if ev_stopping.load(Ordering::Acquire) {
                                continue;
                            }
                            seq = seq.saturating_add(1);
                            let prefix = format!("wa-hist-{boot_ts_ms}-{seq}");
                            let batch = {
                                let mut body_guard = ev_body.lock().expect("body lock");
                                let (transport, echo_reg, _) = body_guard.inbound_context_mut();
                                translator.translate_history_sync_batch(
                                    lazy,
                                    transport,
                                    echo_reg,
                                    &emitted_log,
                                    &mut stager,
                                    &prefix,
                                )
                            };
                            maybe_request_older_history(
                                lazy.sync_type(),
                                batch.oldest_per_chat,
                                &mut on_demand_log,
                            );
                            if batch.percepts.is_empty() {
                                if let Some(path) = spool_path {
                                    let _ = fs::remove_file(path);
                                }
                            } else {
                                pending_chunks.push_back(PendingChunk {
                                    spool_path,
                                    items: batch.percepts.into(),
                                    failed: false,
                                });
                            }
                        }
                    }
                    #[cfg(feature = "fake-phone")]
                    Ok(ServeEvent::ChannelMessages(mut msgs)) => {
                        if history_enabled {
                            seq = seq.saturating_add(1);
                            let prefix = format!("wa-chan-{boot_ts_ms}-{seq}");
                            let items = {
                                let mut body_guard = ev_body.lock().expect("body lock");
                                let (transport, echo_reg, _) = body_guard.inbound_context_mut();
                                translator.translate_channel_messages_batch(
                                    &mut msgs,
                                    transport,
                                    echo_reg,
                                    &emitted_log,
                                    &mut stager,
                                    &prefix,
                                )
                            };
                            if !items.is_empty() {
                                pending_chunks.push_back(PendingChunk {
                                    spool_path: None,
                                    items: items.into(),
                                    failed: false,
                                });
                            }
                        }
                    }
                    #[cfg(feature = "fake-phone")]
                    Ok(ServeEvent::ChannelTitle(_, _) | ServeEvent::Groups) => {}
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        history_closed = true;
                    }
                }
            }

            // Emit exactly ONE history percept at a time and wait for the app's answer.
            if let Some(chunk) = pending_chunks.front_mut() {
                if ev_stopping.load(Ordering::Acquire) {
                    // Leave spooled history chunks on disk and stop waiting for acks.
                    pending_chunks.clear();
                    continue;
                }
                if let Some((chat_key, msg_id, percept)) = chunk.items.pop_front() {
                    let acked = send_percept_and_wait(percept);
                    if acked {
                        emitted_log.record(&chat_key, &msg_id);
                        let _ = emitted_log.flush();
                    } else {
                        chunk.failed = true;
                    }
                }
                if chunk.items.is_empty() {
                    let finished = pending_chunks.pop_front().expect("front chunk");
                    if !finished.failed
                        && let Some(path) = finished.spool_path
                    {
                        let _ = fs::remove_file(path);
                    }
                }
                continue;
            }

            if live_closed {
                if !history_closed {
                    std::thread::sleep(HISTORY_IDLE_POLL);
                }
                continue;
            }

            match live_rx.recv_timeout(HISTORY_IDLE_POLL) {
                Ok(ev) => handle_live(
                    ev,
                    &mut translator,
                    &mut emitted_log,
                    &mut stager,
                    &mut pending_chunks,
                    &mut seq,
                ),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    live_closed = true;
                }
            }
        }
        let _ = emitted_log.flush();
        let _ = on_demand_log.flush();
    });

    // Read stdin on a dedicated OS thread rather than `tokio::io::stdin()`, because Tokio's
    // blocking pool stalls `Runtime::drop()` if stdin stays open after `body/shutdown`.
    let (stdin_tx, mut stdin_rx) = mpsc::channel::<io::Result<String>>(128);
    std::thread::spawn(move || {
        let stdin = io::stdin();
        for line_res in stdin.lock().lines() {
            if stdin_tx.blocking_send(line_res).is_err() {
                break;
            }
        }
    });
    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                break;
            }
            line_res = stdin_rx.recv() => {
                match line_res {
                    Some(Ok(line)) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        match parse_inbound_line(trimmed) {
                            Ok(InboundFrame::Response(resp)) => {
                                if let Some(ref id) = resp.id
                                    && let Ok(mut map) = pending_outbound.lock()
                                    && let Some(tx) = map.remove(id)
                                {
                                    let _ = tx.send(resp);
                                }
                            }
                            Ok(InboundFrame::Request(_)) | Err(_) => {
                                if files.as_ref().is_some_and(|f| f.takes(trimmed, &stdout_tx)) {
                                    continue;
                                }
                                if rpc_tx.send(trimmed.to_owned()).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    None => break,
                    Some(Err(err)) => {
                        eprintln!("body-whatsapp stdin error: {err}");
                        break;
                    }
                }
            }
        }
    }

    drop(rpc_tx);
    drop(stdout_tx);
    let _ = rpc_worker.await;
    if let Ok(mut map) = pending_outbound.lock() {
        map.clear();
    }
    stopping.store(true, Ordering::Release);
    stop_connection.await;
    let _ = event_worker.await;
    let _ = stdout_task.await;
    Ok(())
}

fn main() {
    if log::set_logger(&Warnings).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
    let config = match WhatsAppPluginConfig::load_or_init_from_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("body-whatsapp config error: {err}");
            std::process::exit(1);
        }
    };
    let args: Vec<String> = env::args().skip(1).collect();
    let cmd = match parse_cli_args(&args, &config) {
        Ok(cmd) => cmd,
        Err(err) => {
            eprintln!("body-whatsapp argument error: {err}");
            std::process::exit(2);
        }
    };

    match cmd {
        CliCommand::Status { db_path } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to build tokio runtime");
            let report = rt.block_on(readiness_report(&db_path));
            println!("{report}");
        }
        CliCommand::Pair {
            db_path,
            phone,
            custom_code,
            timeout_secs,
            fresh,
            json_mode,
        } => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("failed to build tokio runtime");
            match rt.block_on(run_pair_command(
                db_path,
                phone,
                custom_code,
                timeout_secs,
                fresh,
                json_mode,
                config.history,
            )) {
                Ok(PairOutcome::Connected) => {}
                Ok(PairOutcome::Cancelled) => std::process::exit(EXIT_CODE_CANCELLED),
                Ok(PairOutcome::TimedOut) => std::process::exit(EXIT_CODE_TIMEOUT),
                Ok(PairOutcome::Failed(err)) => {
                    eprintln!("body-whatsapp pair failed: {err}");
                    std::process::exit(1);
                }
                Err(err) => {
                    eprintln!("body-whatsapp pair failed: {err}");
                    std::process::exit(1);
                }
            }
        }
        CliCommand::Serve {
            db_path,
            body_id,
            force_live,
            force_offline,
        } => {
            let use_offline = force_offline || (!force_live && !db_path.exists());
            if use_offline {
                if let Err(err) = run_offline_stdio(body_id, config) {
                    eprintln!("body-whatsapp stdio error: {err}");
                    std::process::exit(1);
                }
            } else {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .expect("failed to build tokio runtime");
                if let Err(err) = rt.block_on(run_live_stdio(db_path, body_id, config)) {
                    eprintln!("body-whatsapp live stdio error: {err}");
                    std::process::exit(1);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::KeyEvent;

    #[test]
    fn parse_cli_args_supports_pair_timeout_fresh_and_phone() {
        let cfg = WhatsAppPluginConfig::default();
        let args: Vec<String> = [
            "pair",
            "--timeout-secs",
            "60",
            "--fresh",
            "--phone",
            "628123",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();

        let cmd = parse_cli_args(&args, &cfg).expect("valid pair args");
        assert_eq!(
            cmd,
            CliCommand::Pair {
                db_path: cfg.resolve_db_path(),
                phone: Some("628123".to_owned()),
                custom_code: None,
                timeout_secs: 60,
                fresh: true,
                json_mode: false,
            }
        );

        let defaults = parse_cli_args(&["pair".to_owned()], &cfg).expect("default pair args");
        assert_eq!(
            defaults,
            CliCommand::Pair {
                db_path: cfg.resolve_db_path(),
                phone: None,
                custom_code: None,
                timeout_secs: DEFAULT_PAIR_TIMEOUT_SECS,
                fresh: false,
                json_mode: false,
            }
        );

        let json_cmd = parse_cli_args(&["pair".to_owned(), "--json".to_owned()], &cfg)
            .expect("pair --json args");
        assert_eq!(
            json_cmd,
            CliCommand::Pair {
                db_path: cfg.resolve_db_path(),
                phone: None,
                custom_code: None,
                timeout_secs: DEFAULT_PAIR_TIMEOUT_SECS,
                fresh: false,
                json_mode: true,
            }
        );

        assert!(
            parse_cli_args(
                &[
                    "pair".to_owned(),
                    "--timeout-secs".to_owned(),
                    "0".to_owned()
                ],
                &cfg
            )
            .is_err()
        );
        assert!(
            parse_cli_args(
                &[
                    "pair".to_owned(),
                    "--timeout-secs".to_owned(),
                    "abc".to_owned()
                ],
                &cfg
            )
            .is_err()
        );
    }

    #[test]
    fn format_qr_for_terminal_uses_crlf_quiet_zone_and_high_contrast_ansi() {
        let payload = "2@example-whatsapp-pairing-payload";
        let rendered = format_qr_for_terminal(payload, Duration::from_secs(60)).expect("qr render");

        assert!(rendered.contains("valid for 60s"));
        assert!(!rendered.contains("QR raw:"));

        // Every newline must be preceded by \r so raw-mode terminals never staircase.
        for (idx, b) in rendered.bytes().enumerate() {
            if b == b'\n' {
                assert!(
                    idx > 0 && rendered.as_bytes()[idx - 1] == b'\r',
                    "bare \\n found at byte {idx}"
                );
            }
        }

        let qr_lines: Vec<&str> = rendered
            .split("\r\n")
            .filter(|line| line.starts_with("\x1b[30;47m"))
            .collect();
        assert!(!qr_lines.is_empty());

        let no_qz_art = qrcode::QrCode::new(payload.as_bytes())
            .unwrap()
            .render::<qrcode::render::unicode::Dense1x2>()
            .quiet_zone(false)
            .dark_color(qrcode::render::unicode::Dense1x2::Dark)
            .light_color(qrcode::render::unicode::Dense1x2::Light)
            .build();
        let no_qz_lines: Vec<&str> = no_qz_art.lines().collect();

        // Quiet zone adds light padding around all sides (more rows and wider rows).
        let stripped_first = qr_lines[0]
            .trim_start_matches("\x1b[30;47m")
            .trim_end_matches("\x1b[0m");
        assert!(qr_lines.len() > no_qz_lines.len());
        assert!(stripped_first.chars().count() > no_qz_lines[0].chars().count());
        assert!(stripped_first.chars().all(|c| c == ' '));
        for line in &qr_lines {
            assert!(line.ends_with("\x1b[0m"));
        }
    }

    #[test]
    fn remove_sqlite_files_cleans_db_wal_and_shm_safely() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("session.db");
        let wal_path = dir.path().join("session.db-wal");
        let shm_path = dir.path().join("session.db-shm");
        let keep_path = dir.path().join("keep.txt");

        fs::write(&db_path, b"db").unwrap();
        fs::write(&wal_path, b"wal").unwrap();
        fs::write(&shm_path, b"shm").unwrap();
        fs::write(&keep_path, b"keep").unwrap();

        remove_sqlite_files(&db_path).expect("cleanup succeeds");
        assert!(!db_path.exists());
        assert!(!wal_path.exists());
        assert!(!shm_path.exists());
        assert!(keep_path.exists());

        // Idempotent when files are already absent.
        remove_sqlite_files(&db_path).expect("idempotent cleanup succeeds");
    }

    #[test]
    fn is_cancel_key_matches_esc_q_and_ctrl_c_only() {
        assert!(is_cancel_key(&KeyEvent::new(
            KeyCode::Esc,
            KeyModifiers::NONE
        )));
        assert!(is_cancel_key(&KeyEvent::new(
            KeyCode::Char('q'),
            KeyModifiers::NONE
        )));
        assert!(is_cancel_key(&KeyEvent::new(
            KeyCode::Char('Q'),
            KeyModifiers::SHIFT
        )));
        assert!(is_cancel_key(&KeyEvent::new(
            KeyCode::Char('c'),
            KeyModifiers::CONTROL
        )));
        assert!(!is_cancel_key(&KeyEvent::new(
            KeyCode::Char('a'),
            KeyModifiers::NONE
        )));
        assert!(!is_cancel_key(&KeyEvent::new(
            KeyCode::Char('q'),
            KeyModifiers::CONTROL
        )));

        let mut release = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
        release.kind = KeyEventKind::Release;
        assert!(!is_cancel_key(&release));
    }

    #[tokio::test]
    async fn readiness_report_advertises_generic_setup_steps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("missing.db");
        let report = readiness_report(&db_path).await;
        assert_eq!(report["ready"].as_bool(), Some(false));
        let steps = report["setup_steps"].as_array().expect("setup_steps array");
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0]["id"].as_str(), Some("pair"));
        assert_eq!(steps[0]["kind"].as_str(), Some("subprocess_stream"));
        let args: Vec<&str> = steps[0]["command_args"]
            .as_array()
            .expect("command_args")
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(args, vec!["pair", "--json"]);
    }

    #[cfg(feature = "fake-phone")]
    #[test]
    fn fake_phone_reconnect_backoff_grows_caps_and_stops_immediately() {
        let max = Duration::from_secs(5);
        let mut d = Duration::from_millis(200);
        let mut seq = Vec::new();
        for _ in 0..7 {
            seq.push(d);
            d = next_reconnect_backoff(d, max);
        }
        assert_eq!(
            seq,
            vec![
                Duration::from_millis(200),
                Duration::from_millis(400),
                Duration::from_millis(800),
                Duration::from_millis(1600),
                Duration::from_millis(3200),
                Duration::from_secs(5),
                Duration::from_secs(5),
            ]
        );
        let stop = AtomicBool::new(true);
        let t0 = std::time::Instant::now();
        assert!(!sleep_unless_stopped(&stop, Duration::from_secs(5)));
        assert!(t0.elapsed() < Duration::from_millis(200));
    }
}
