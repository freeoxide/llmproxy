//! A minimal in-process Redis server for tests: the command subset the
//! store actually issues (strings, hashes, sets, sorted sets and streams),
//! plus `MULTI`/`EXEC` transactions, executed with real Redis command
//! semantics (one command or one transaction at a time, integer counters,
//! lazy key expiry) over a real TCP socket on loopback, speaking RESP2.
//!
//! Limitation: this server cannot interpret Lua. `EVAL` runs only the
//! crate's own scripts — the cooldown set-if-greater script
//! ([`crate::cooldowns::SET_IF_GREATER`]), the increment-with-expiry
//! script and the budget-window script — executed natively under the
//! one lock that serializes commands, matching a real server's script
//! atomicity, and rejects every other script with an error. The real
//! Lua scripts are exercised by the ignored live suite
//! (`tests/live_server.rs`).
//!
//! This exists so the store's client code runs against the real wire
//! protocol, not a mock of the client library, in environments that have
//! no Redis server binary. It is exposed behind the `test-server`
//! feature — never enabled in production builds — for this crate's own
//! tests and for downstream integration tests (the app's replica-arm
//! runtime tests).

use std::collections::{BTreeMap, HashMap};
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// One snapshot of the live string keyspace, taken after a mutating
/// command while tracing is on.
pub type KeySnapshot = BTreeMap<String, String>;

/// Handle to the running test server.
pub struct TestRedis {
    addr: std::net::SocketAddr,
    db: Arc<Db>,
    // Connection threads block in accept() for the process's lifetime;
    // they die with the test binary. (Leaking a bounded number of threads
    // per test beats deadlocking Drop on join.)
    _threads: Vec<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Db {
    strings: Mutex<HashMap<String, (String, Option<u64>)>>,
    hashes: Mutex<HashMap<String, (Vec<(String, String)>, Option<u64>)>>,
    sets: Mutex<HashMap<String, Vec<String>>>,
    zsets: Mutex<HashMap<String, Vec<(f64, String)>>>,
    streams: Mutex<HashMap<String, Vec<String>>>,
    stream_seq: Mutex<u64>,
    last_xadd_args: Mutex<Vec<String>>,
    trace: Mutex<Option<Vec<KeySnapshot>>>,
    /// Command names recorded while logging is on, in arrival order.
    command_log: Mutex<Option<Vec<String>>>,
    /// Held while one command, or one transaction's queued commands, run.
    gate: Mutex<()>,
    /// The faults a test armed, in the order they fire.
    drops: Mutex<Vec<Dropped>>,
    /// Pauses a test armed to interleave deterministically.
    pauses: Mutex<Vec<ArmedPause>>,
    /// Whether CLUSTER INFO reports cluster mode.
    cluster_enabled: Mutex<bool>,
}

/// A one-shot pause armed with [`TestRedis::pause_next`]: when the
/// next matching command arrives, its connection thread signals the
/// handle and waits until [`PauseHandle::release`] before handling
/// the command, so a test can run another operation in between.
pub struct PauseHandle {
    triggered: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
    release: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

impl Clone for PauseHandle {
    fn clone(&self) -> Self {
        Self {
            triggered: Arc::clone(&self.triggered),
            release: Arc::clone(&self.release),
        }
    }
}

impl std::fmt::Debug for PauseHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PauseHandle").finish_non_exhaustive()
    }
}

impl PauseHandle {
    /// Blocks (call from `spawn_blocking`) until the paused command
    /// arrives; false if none arrives within ten seconds.
    pub fn wait_triggered(&self) -> bool {
        let receiver = self
            .triggered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        receiver.recv_timeout(Duration::from_secs(10)).is_ok()
    }

    /// Lets the paused command proceed.
    pub fn release(&self) {
        let (lock, notified) = &*self.release;
        let mut done = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *done = true;
        notified.notify_all();
    }
}

struct ArmedPause {
    commands: Vec<String>,
    key_suffix: String,
    signal: std::sync::mpsc::Sender<()>,
    release: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

/// Close the connection instead of answering the `nth` `command` whose key
/// ends with `key_suffix`, counting from 1.
struct Dropped {
    command: String,
    key_suffix: String,
    /// Matching commands still to answer before this one fires.
    earlier: usize,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

impl std::fmt::Debug for TestRedis {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestRedis")
            .field("addr", &self.addr)
            .field("threads", &self._threads.len())
            .finish()
    }
}

impl TestRedis {
    /// Start the server on an ephemeral loopback port.
    ///
    /// # Errors
    ///
    /// `std::io::Error` when the loopback listener cannot be bound.
    pub fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let db = Arc::new(Db::default());
        let mut threads = Vec::new();
        // A bounded pool of connection threads is plenty for tests.
        for _ in 0..4 {
            let Ok(cloned) = listener.try_clone() else {
                break;
            };
            let db = Arc::clone(&db);
            threads.push(std::thread::spawn(move || {
                loop {
                    let (stream, _) = match cloned.accept() {
                        Ok(pair) => pair,
                        Err(_) => return,
                    };
                    serve_connection(stream, &db);
                }
            }));
        }
        Ok(Self {
            addr,
            db,
            _threads: threads,
        })
    }

    /// The URL the store connects to.
    #[must_use]
    pub fn url(&self) -> String {
        format!("redis://{}", self.addr)
    }

    /// Close the connection instead of answering the next `command` whose
    /// key ends with `key_suffix` (`EVAL`'s keys follow its script and
    /// their count): what a dropped connection looks like to the client,
    /// with every command before it already applied, unless it sat in a
    /// transaction that never reached `EXEC`. Armed faults fire one at a
    /// time, each on the next command that matches.
    pub fn drop_next(&self, command: &str, key_suffix: &str) {
        self.drop_nth(command, key_suffix, 1);
    }

    /// Like [`Self::drop_next`], on the `nth` command that matches, counting
    /// from 1: the ones before it are answered as usual.
    pub fn drop_nth(&self, command: &str, key_suffix: &str, nth: usize) {
        self.db
            .drops
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Dropped {
                command: command.to_ascii_uppercase(),
                key_suffix: key_suffix.to_owned(),
                earlier: nth.saturating_sub(1),
            });
    }

    /// Pause the connection thread that next sends one of `commands`
    /// whose key ends with `key_suffix`, before that command is
    /// handled: the returned handle signals when the pause lands and
    /// [`PauseHandle::release`] lets the command proceed. This
    /// interleaves two operations deterministically at exactly the
    /// command the test names (command names may differ between
    /// implementations of the same step, so several may be named).
    pub fn pause_next(&self, commands: &[&str], key_suffix: &str) -> PauseHandle {
        let (signal, triggered) = std::sync::mpsc::channel();
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        self.db
            .pauses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(ArmedPause {
                commands: commands
                    .iter()
                    .map(|name| name.to_ascii_uppercase())
                    .collect(),
                key_suffix: key_suffix.to_owned(),
                signal,
                release: Arc::clone(&release),
            });
        PauseHandle {
            triggered: Arc::new(Mutex::new(triggered)),
            release,
        }
    }

    /// Report cluster mode from CLUSTER INFO (or not), for the
    /// connect-time hash-tag refusal tests.
    pub fn set_cluster_enabled(&self, enabled: bool) {
        *self
            .db
            .cluster_enabled
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = enabled;
    }

    /// Number of entries in a stream (XLEN equivalent).
    #[must_use]
    pub fn stream_len(&self, key: &str) -> usize {
        self.db
            .streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .map_or(0, Vec::len)
    }

    /// The arguments of the most recent XADD (after the command name),
    /// for tests asserting what the store sent.
    #[must_use]
    pub fn last_xadd_args(&self) -> Vec<String> {
        self.db
            .last_xadd_args
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Raw string value, honoring expiry like the server does.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<String> {
        self.db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .and_then(|(value, expiry)| {
                (expiry.is_none_or(|at| now_ms() < at)).then(|| value.clone())
            })
    }

    /// The unix-ms instant a live string key expires at, as `PEXPIRETIME`
    /// reports it; `None` when the key is gone or never expires.
    #[must_use]
    pub fn expiry_ms(&self, key: &str) -> Option<u64> {
        self.db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
            .and_then(|(_, expiry)| *expiry)
    }

    /// Raw hash field value, honoring expiry like the server does.
    #[must_use]
    pub fn hash_get(&self, key: &str, field: &str) -> Option<String> {
        let map = self
            .db
            .hashes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(key)
            .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
            .and_then(|(fields, _)| fields.iter().find(|(name, _)| name == field))
            .map(|(_, value)| value.clone())
    }
    /// Begin recording a snapshot of the live string keyspace after every
    /// mutating command (`SET SETEX DEL EXPIRE INCR DECR INCRBY DECRBY
    /// EVAL ZADD ZREM`): every state a concurrent reader of the store
    /// could observe.
    pub fn start_trace(&self) {
        *self
            .db
            .trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Vec::new());
    }

    /// Take the recorded snapshots and stop tracing.
    #[must_use]
    pub fn take_trace(&self) -> Vec<KeySnapshot> {
        self.db
            .trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default()
    }

    /// Begin recording the name of every command received, in arrival
    /// order, so a test can prove how many round trips a check costs.
    pub fn start_command_log(&self) {
        *self
            .db
            .command_log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Vec::new());
    }

    /// Take the recorded command names and stop recording.
    #[must_use]
    pub fn take_command_log(&self) -> Vec<String> {
        self.db
            .command_log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default()
    }
}

/// Pauses this connection before handling `args` when a test armed a
/// matching pause, signalling the test and waiting for its release.
fn pause_if_armed(db: &Arc<Db>, args: &[String]) {
    let armed = {
        let mut pauses = db
            .pauses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let position = pauses.iter().position(|pause| {
            args.first().is_some_and(|name| {
                pause
                    .commands
                    .iter()
                    .any(|c| c == &name.to_ascii_uppercase())
            }) && keys_of(args)
                .iter()
                .any(|key| key.ends_with(pause.key_suffix.as_str()))
        });
        position.map(|at| pauses.swap_remove(at))
    };
    let Some(pause) = armed else {
        return;
    };
    if pause.signal.send(()).is_err() {
        // The test dropped its handle; the release below still lets
        // this command proceed when its flag is set by release().
    }
    let (lock, notified) = &*pause.release;
    let mut done = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*done {
        done = notified
            .wait(done)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
    }
}

fn serve_connection(stream: TcpStream, db: &Arc<Db>) {
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(clone) => clone,
        Err(_) => return,
    });
    let mut writer = stream;
    // What a `MULTI` on this connection queued, run at its `EXEC`.
    let mut queued: Option<Vec<Vec<String>>> = None;
    loop {
        let args = match read_command(&mut reader) {
            Some(args) => args,
            None => return,
        };
        {
            let mut log = db
                .command_log
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(log) = log.as_mut()
                && let Some(name) = args.first()
            {
                log.push(name.to_ascii_uppercase());
            }
        }
        pause_if_armed(db, &args);
        if drops(db, &args) {
            return;
        }
        let reply = {
            let _one_at_a_time = db
                .gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            step(&mut queued, &args, db)
        };
        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

/// One command's reply for a connection whose open transaction, if any,
/// holds `queued`: a command inside one waits there, and `EXEC` runs the
/// queue one command after another and answers with their replies.
fn step(queued: &mut Option<Vec<Vec<String>>>, args: &[String], db: &Arc<Db>) -> String {
    let name = args.first().map(String::as_str).unwrap_or_default();
    if name.eq_ignore_ascii_case("MULTI") {
        if queued.is_some() {
            return error("MULTI calls can not be nested");
        }
        *queued = Some(Vec::new());
        return simple("OK");
    }
    if name.eq_ignore_ascii_case("EXEC") {
        let Some(batch) = queued.take() else {
            return error("EXEC without MULTI");
        };
        let replies: Vec<String> = batch.iter().map(|args| handle(args, db)).collect();
        return format!("*{}\r\n{}", replies.len(), replies.concat());
    }
    match queued {
        Some(batch) => {
            batch.push(args.to_vec());
            simple("QUEUED")
        }
        None => handle(args, db),
    }
}

/// Whether an armed fault is for this command; that fault then fires. A
/// fault with commands still to answer first counts one off and stands.
fn drops(db: &Arc<Db>, args: &[String]) -> bool {
    let mut armed = db
        .drops
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fired = armed.iter_mut().position(
        |Dropped {
             command,
             key_suffix,
             earlier,
         }| {
            args.first()
                .is_some_and(|name| name.eq_ignore_ascii_case(command))
                && keys_of(args)
                    .iter()
                    .any(|key| key.ends_with(key_suffix.as_str()))
                && if *earlier == 0 {
                    true
                } else {
                    *earlier -= 1;
                    false
                }
        },
    );
    if let Some(at) = fired {
        armed.swap_remove(at);
    }
    fired.is_some()
}

/// A command's keys: what follows its name, except for `EVAL`, whose keys
/// follow its script and their count.
fn keys_of(args: &[String]) -> &[String] {
    match args.first().map(String::as_str) {
        Some(name) if name.eq_ignore_ascii_case("EVAL") => {
            let count = args
                .get(2)
                .and_then(|count| count.parse::<usize>().ok())
                .unwrap_or(0);
            let keys = 3..3_usize.saturating_add(count);
            args.get(keys).unwrap_or(&[])
        }
        Some(_) => args.get(1..).unwrap_or(&[]),
        None => &[],
    }
}

/// Reads one RESP2 command (array of bulk strings); `None` on EOF or a
/// malformed frame (which ends the connection, as a real server would
/// close it).
fn read_command<R: Read>(reader: &mut R) -> Option<Vec<String>> {
    let mut line = Vec::new();
    read_line(reader, &mut line)?;
    let header = String::from_utf8_lossy(&line).trim().to_owned();
    let count: usize = header.strip_prefix('*')?.parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let mut header = Vec::new();
        read_line(reader, &mut header)?;
        let len_header = String::from_utf8_lossy(&header).trim().to_owned();
        let len: usize = len_header.strip_prefix('$')?.parse().ok()?;
        let mut payload = vec![0_u8; len];
        reader.read_exact(&mut payload).ok()?;
        let mut crlf = [0_u8; 2];
        reader.read_exact(&mut crlf).ok()?;
        args.push(String::from_utf8_lossy(&payload).into_owned());
    }
    Some(args)
}

fn read_line<R: Read>(reader: &mut R, buffer: &mut Vec<u8>) -> Option<()> {
    buffer.clear();
    loop {
        let mut byte = [0_u8; 1];
        if reader.read_exact(&mut byte).is_err() {
            return None;
        }
        let [value] = byte;
        if value == b'\n' {
            if buffer.last() == Some(&b'\r') {
                buffer.pop();
            }
            return Some(());
        }
        buffer.push(value);
    }
}

fn integer(value: i64) -> String {
    format!(":{value}\r\n")
}

fn simple(value: &str) -> String {
    format!("+{value}\r\n")
}

fn error(message: &str) -> String {
    format!("-ERR {message}\r\n")
}

fn bulk(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("${}\r\n{value}\r\n", value.len()),
        None => "$-1\r\n".to_owned(),
    }
}

fn live(map: &HashMap<String, (String, Option<u64>)>, key: &str) -> Option<String> {
    map.get(key)
        .and_then(|(value, expiry)| (expiry.is_none_or(|at| now_ms() < at)).then(|| value.clone()))
}

fn hash_live(map: &HashMap<String, (Vec<(String, String)>, Option<u64>)>, key: &str) -> bool {
    map.get(key)
        .is_some_and(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
}

fn handle_hash_set(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(field), Some(value)) = (rest.first(), rest.get(1), rest.get(2)) else {
        return error("HSET needs a key, a field and a value");
    };
    let mut map = db
        .hashes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !hash_live(&map, key) {
        map.remove(key);
    }
    let entry = map.entry(key.clone()).or_default();
    match entry.0.iter_mut().find(|(name, _)| name == field) {
        Some((_, stored)) => {
            *stored = value.clone();
            integer(0)
        }
        None => {
            entry.0.push((field.clone(), value.clone()));
            integer(1)
        }
    }
}

fn handle_hash_del(db: &Arc<Db>, rest: &[String]) -> String {
    let Some(key) = rest.first() else {
        return error("HDEL needs a key");
    };
    let fields = rest.get(1..).unwrap_or(&[]);
    let mut map = db
        .hashes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(entry) = map
        .get_mut(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
    else {
        return integer(0);
    };
    let before = entry.0.len();
    entry.0.retain(|(name, _)| !fields.contains(name));
    let removed = before - entry.0.len();
    // As in Redis, a hash with no fields left does not exist.
    if entry.0.is_empty() {
        map.remove(key);
    }
    integer(i64::try_from(removed).unwrap_or(i64::MAX))
}

fn handle_hash_get_all(db: &Arc<Db>, rest: &[String]) -> String {
    let key = rest.first().map(String::as_str).unwrap_or_default();
    let map = db
        .hashes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fields = map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .map_or(&[][..], |(fields, _)| fields.as_slice());
    let mut payload = format!("*{}\r\n", fields.len() * 2);
    for (field, value) in fields {
        payload.push_str(&bulk(Some(field)));
        payload.push_str(&bulk(Some(value)));
    }
    payload
}

fn handle_get(db: &Arc<Db>, rest: &[String]) -> String {
    let key = rest.first().map(String::as_str).unwrap_or_default();
    let map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    bulk(live(&map, key).as_deref())
}

fn handle_set(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(value)) = (rest.first(), rest.get(1)) else {
        return error("SET needs a key and value");
    };
    let mut keep_ttl = false;
    let mut expiry: Option<u64> = None;
    let mut index = 2;
    while let Some(option) = rest.get(index) {
        match option.to_ascii_uppercase().as_str() {
            "PX" => {
                let ms: u64 = rest
                    .get(index + 1)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                expiry = Some(now_ms() + ms);
                index += 2;
            }
            "EX" => {
                let secs: u64 = rest
                    .get(index + 1)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                expiry = Some(now_ms() + secs * 1000);
                index += 2;
            }
            "KEEPTTL" => {
                keep_ttl = true;
                index += 1;
            }
            other => return error(&format!("unsupported SET option {other}")),
        }
    }
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let existing_ttl = map.get(key).and_then(|(_, at)| *at);
    map.insert(
        key.clone(),
        (value.clone(), if keep_ttl { existing_ttl } else { expiry }),
    );
    simple("OK")
}

/// `EVAL script numkeys key ... arg ...` — only the crate's own scripts
/// are run, natively and under the gate that serializes commands (the
/// atomicity a real server gives every script); any other script is
/// refused, because this server cannot interpret Lua.
fn live_string_value(db: &Arc<Db>, key: &str) -> Option<String> {
    let map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    live(&map, key)
}

fn incrby_string_value(db: &Arc<Db>, key: &str, delta: i64) -> i64 {
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let (current, expiry) = match map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
    {
        Some((value, expiry)) => (value.parse::<i64>().unwrap_or(0), *expiry),
        None => (0, None),
    };
    let next = current.saturating_add(delta);
    map.insert(key.to_owned(), (next.to_string(), expiry));
    next
}

fn decr_clamped_string_value(db: &Arc<Db>, key: &str, amount: i64) -> i64 {
    if amount == 0 {
        return 0;
    }
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some((value, expiry)) = map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .cloned()
    else {
        return 0;
    };
    let next = value.parse::<i64>().unwrap_or(0).saturating_sub(amount);
    if next < 0 {
        map.insert(key.to_owned(), ("0".to_owned(), expiry));
        return 0;
    }
    map.insert(key.to_owned(), (next.to_string(), expiry));
    next
}

fn expire_string_value(db: &Arc<Db>, key: &str, secs: u64) {
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((_, at)) = map
        .get_mut(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
    {
        *at = Some(now_ms() + secs.saturating_mul(1_000));
    }
}

fn hash_del_count(db: &Arc<Db>, key: &str, field: &str) -> i64 {
    let mut map = db
        .hashes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(entry) = map
        .get_mut(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
    else {
        return 0;
    };
    let before = entry.0.len();
    entry.0.retain(|(name, _)| name != field);
    let removed = before - entry.0.len();
    if entry.0.is_empty() {
        map.remove(key);
    }
    i64::try_from(removed).unwrap_or(i64::MAX)
}

fn zrem_count(db: &Arc<Db>, key: &str, member: &str) -> i64 {
    let mut zsets = db
        .zsets
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let removed = match zsets.get_mut(key) {
        Some(bucket) => {
            let before = bucket.len();
            bucket.retain(|(_, existing)| existing != member);
            before - bucket.len()
        }
        None => 0,
    };
    i64::try_from(removed).unwrap_or(0)
}

fn arg_i64(args: &[String], index: usize) -> i64 {
    args.get(index)
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
}

/// The one-script settlement, natively, mirroring the Lua exactly:
/// claim the lease only when its record still equals ARGV[1], then
/// delete it and its index entry, charge today's spent, release the
/// day reservation clamped at zero, make the minute's net token move,
/// release both slots clamped, and per window hold apply its mode
/// (release only, charge-then-release, or the net tokens move),
/// releasing a hold only when its HDEL removes the listing. Returns
/// 1 when claimed, 0 when the record had already changed or gone.
fn clamp_string_at_zero(db: &Arc<Db>, key: &str) {
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some((value, expiry)) = map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .cloned()
    else {
        return;
    };
    if value.parse::<i64>().unwrap_or(0) < 0 {
        map.insert(key.to_owned(), ("0".to_owned(), expiry));
    }
}

/// Pinned FNV-1a digest of crate::SETTLE_LEASE: repin only together with the handler below.
#[cfg(test)]
const SETTLE_LEASE_DIGEST: u64 = 0x28be_61df_a3a3_f2fe;

/// The settle script's up-front type check, natively: exactly the
/// keys the settlement would write, conditionally as the Lua checks
/// them (charged spent, nonzero reservation release, the tok net
/// move, held slots, and per window hold by mode). Answers the
/// {-1, KEYS index} reply for the first wrong-typed key.
fn settle_type_reply(db: &Arc<Db>, keys: &[String], argv: &[String]) -> Option<String> {
    let check = |at: usize, types: &[&str]| -> Option<String> {
        let Some(key) = keys.get(at) else {
            return Some(error("EVAL needs the settlement keys"));
        };
        if types.contains(&key_type_name(db, key).as_str()) {
            None
        } else {
            Some(reply2(-1, i64::try_from(at + 1).unwrap_or(i64::MAX)))
        }
    };
    if let Some(reply) = check(1, &["none", "zset"]) {
        return Some(reply);
    }
    if argv.get(2).map(String::as_str) == Some("1")
        && let Some(reply) = check(2, &["none", "string"])
    {
        return Some(reply);
    }
    if arg_i64(argv, 5) != 0
        && let Some(reply) = check(3, &["none", "string"])
    {
        return Some(reply);
    }
    let reserved_tokens = arg_i64(argv, 8);
    let tok_key = keys.get(4).map_or("", String::as_str);
    let tok_existed = reserved_tokens > 0 && live_string_value(db, tok_key).is_some();
    let delta = arg_i64(argv, 7) - if tok_existed { reserved_tokens } else { 0 };
    if (delta != 0 || tok_existed)
        && let Some(reply) = check(4, &["none", "string"])
    {
        return Some(reply);
    }
    if argv.get(10).map(String::as_str) == Some("1")
        && let Some(reply) = check(5, &["none", "string"])
    {
        return Some(reply);
    }
    if argv.get(11).map(String::as_str) == Some("1")
        && let Some(reply) = check(6, &["none", "string"])
    {
        return Some(reply);
    }
    let num_windows = usize::try_from(arg_i64(argv, 12).max(0)).unwrap_or(0);
    for index in 0..num_windows {
        let key_base = 7usize.saturating_add(index.saturating_mul(3));
        let arg_base = 13usize.saturating_add(index.saturating_mul(5));
        let reserved = arg_i64(argv, arg_base);
        match arg_i64(argv, arg_base + 4) {
            2 => {
                if let Some(reply) = check(key_base, &["none", "string"]) {
                    return Some(reply);
                }
                if let Some(reply) = check(key_base + 1, &["none", "hash"]) {
                    return Some(reply);
                }
            }
            1 => {
                if let Some(reply) = check(key_base + 2, &["none", "string"]) {
                    return Some(reply);
                }
                if let Some(reply) = check(key_base + 1, &["none", "hash"]) {
                    return Some(reply);
                }
                if reserved != 0
                    && let Some(reply) = check(key_base, &["none", "string"])
                {
                    return Some(reply);
                }
            }
            0 => {
                if let Some(reply) = check(key_base + 1, &["none", "hash"]) {
                    return Some(reply);
                }
                if reserved != 0
                    && let Some(reply) = check(key_base, &["none", "string"])
                {
                    return Some(reply);
                }
            }
            _ => {}
        }
    }
    None
}

fn handle_eval_settle_lease(db: &Arc<Db>, rest: &[String]) -> String {
    let Some(numkeys) = rest.get(1).and_then(|value| value.parse::<usize>().ok()) else {
        return error("EVAL arguments are not numbers");
    };
    let Some(keys) = rest.get(2..2usize.saturating_add(numkeys)) else {
        return error("EVAL needs its declared keys");
    };
    let argv = rest.get(2usize.saturating_add(numkeys)..).unwrap_or(&[]);
    let (Some(record_key), Some(index_key), Some(spent_key), Some(resv_key), Some(tok_key)) = (
        keys.first(),
        keys.get(1),
        keys.get(2),
        keys.get(3),
        keys.get(4),
    ) else {
        return error("EVAL needs the settlement keys");
    };
    if live_string_value(db, record_key).as_deref() != argv.first().map(String::as_str) {
        return reply2(0, 0);
    }
    if let Some(reply) = settle_type_reply(db, keys, argv) {
        return reply;
    }
    {
        let mut map = db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(record_key);
    }
    let lease = argv.get(1).map(String::as_str).unwrap_or_default();
    let _ = zrem_count(db, index_key, lease);
    if argv.get(2).map(String::as_str) == Some("1") {
        let _ = incrby_string_value(db, spent_key, arg_i64(argv, 3));
        expire_string_value(
            db,
            spent_key,
            u64::try_from(arg_i64(argv, 4).max(0)).unwrap_or(0),
        );
    }
    let _ = decr_clamped_string_value(db, resv_key, arg_i64(argv, 5));
    let reserved_tokens = arg_i64(argv, 8);
    let tok_existed = reserved_tokens > 0 && live_string_value(db, tok_key).is_some();
    let delta = arg_i64(argv, 7) - if tok_existed { reserved_tokens } else { 0 };
    if delta != 0 || tok_existed {
        let _ = incrby_string_value(db, tok_key, delta);
        clamp_string_at_zero(db, tok_key);
    }
    if argv.get(6).map(String::as_str) == Some("1") {
        expire_string_value(
            db,
            tok_key,
            u64::try_from(arg_i64(argv, 9).max(0)).unwrap_or(0),
        );
    }
    if argv.get(10).map(String::as_str) == Some("1")
        && let Some(member_key) = keys.get(5)
    {
        let _ = decr_clamped_string_value(db, member_key, 1);
    }
    if argv.get(11).map(String::as_str) == Some("1")
        && let Some(model_key) = keys.get(6)
    {
        let _ = decr_clamped_string_value(db, model_key, 1);
    }
    settle_lease_windows_mirror(db, keys, argv, lease);
    reply2(1, 0)
}

fn release_settle_hold(db: &Arc<Db>, listed: &str, taken: &str, lease: &str, reserved: i64) {
    if hash_del_count(db, listed, lease) == 1 {
        let _ = decr_clamped_string_value(db, taken, reserved);
    }
}

fn settle_lease_windows_mirror(db: &Arc<Db>, keys: &[String], argv: &[String], lease: &str) {
    let num_windows = usize::try_from(arg_i64(argv, 12).max(0)).unwrap_or(0);
    for window_index in 0..num_windows {
        let key_base = 7usize.saturating_add(window_index.saturating_mul(3));
        let arg_base = 13usize.saturating_add(window_index.saturating_mul(5));
        let (Some(taken), Some(listed), Some(charge_key)) = (
            keys.get(key_base),
            keys.get(key_base + 1),
            keys.get(key_base + 2),
        ) else {
            continue;
        };
        let reserved = arg_i64(argv, arg_base);
        let charge_amount = arg_i64(argv, arg_base + 1);
        let taken_ttl = u64::try_from(arg_i64(argv, arg_base + 2).max(0)).unwrap_or(0);
        let charge_ttl = u64::try_from(arg_i64(argv, arg_base + 3).max(0)).unwrap_or(0);
        match arg_i64(argv, arg_base + 4) {
            2 => {
                let existed = live_string_value(db, taken).is_some();
                let removed = hash_del_count(db, listed, lease);
                let given_back = if removed == 1 { reserved } else { 0 };
                let net_delta = charge_amount - if existed { given_back } else { 0 };
                if net_delta != 0 || existed {
                    let _ = incrby_string_value(db, taken, net_delta);
                    clamp_string_at_zero(db, taken);
                }
                expire_string_value(db, taken, taken_ttl);
            }
            1 => {
                let _ = incrby_string_value(db, charge_key, charge_amount);
                expire_string_value(db, charge_key, charge_ttl);
                release_settle_hold(db, listed, taken, lease, reserved);
            }
            0 => release_settle_hold(db, listed, taken, lease, reserved),
            _ => {}
        }
    }
}

/// The clamped-decrement script, natively: a missing key stays
/// missing, an existing key decrements and clamps at zero keeping
/// its expiry. `rest` is script, count, key, amount.
/// Pinned FNV-1a digest of crate::DECR_CLAMPED: repin only together with the handler below.
#[cfg(test)]
const DECR_CLAMPED_DIGEST: u64 = 0xd4f3_a1b7_f3aa_c29c;

fn handle_eval_decr_clamped(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(amount)) = (rest.get(2), rest.get(3)) else {
        return error("EVAL needs one key and one argument");
    };
    let Ok(amount) = amount.parse::<i64>() else {
        return error("EVAL arguments are not numbers");
    };
    integer(decr_clamped_string_value(db, key, amount))
}

/// The atomic hold-release script, natively: remove the lease's
/// listing in the holds hash and, only when that removal claimed it,
/// decrement the counter clamped at zero. `rest` is script, count,
/// counter key, holds key, amount, lease.
/// Pinned FNV-1a digest of crate::RELEASE_HOLD: repin only together with the handler below.
#[cfg(test)]
const RELEASE_HOLD_DIGEST: u64 = 0xaaa3_af69_ebd2_9338;

fn handle_eval_release_hold(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(counter), Some(holds), Some(amount), Some(lease)) =
        (rest.get(2), rest.get(3), rest.get(4), rest.get(5))
    else {
        return error("EVAL needs two keys and two arguments");
    };
    let Ok(amount) = amount.parse::<i64>() else {
        return error("EVAL arguments are not numbers");
    };
    if hash_del_count(db, holds, lease) != 1 || amount == 0 {
        return integer(0);
    }
    integer(decr_clamped_string_value(db, counter, amount))
}

/// The lease compare-and-set script, natively: store the new record
/// only when the stored one still equals the expected, keeping any
/// expiry. `rest` is script, count, key, expected, new value.
/// Pinned FNV-1a digest of crate::CAS_LEASE: repin only together with the handler below.
#[cfg(test)]
const CAS_LEASE_DIGEST: u64 = 0x82bf_d920_dc25_cb78;

fn handle_eval_cas_lease(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(expected), Some(value)) = (rest.get(2), rest.get(3), rest.get(4)) else {
        return error("EVAL needs one key and two arguments");
    };
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some((current, expiry)) = map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .cloned()
    else {
        return integer(0);
    };
    if current != *expected {
        return integer(0);
    }
    map.insert(key.clone(), (value.clone(), expiry));
    integer(1)
}

/// The clamped increment-with-expiry script, natively: a missing key
/// answers -1 and moves nothing; an existing key increments, clamps
/// at zero keeping its expiry, or refreshes its expiry for a
/// non-negative result. `rest` is script, count, key, delta, ttl.
/// Pinned FNV-1a digest of crate::INCR_CLAMPED_EXPIRE: repin only together with the handler below.
#[cfg(test)]
const INCR_CLAMPED_EXPIRE_DIGEST: u64 = 0x8b54_f6d1_cff8_a37e;

fn handle_eval_incr_clamped_expire(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(delta), Some(ttl)) = (rest.get(2), rest.get(3), rest.get(4)) else {
        return error("EVAL needs one key and two arguments");
    };
    let (Ok(delta), Ok(ttl)) = (delta.parse::<i64>(), ttl.parse::<u64>()) else {
        return error("EVAL arguments are not numbers");
    };
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some((value, expiry)) = map
        .get(key)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .cloned()
    else {
        return reply2(-1, 0);
    };
    let before = value.parse::<i64>().unwrap_or(0);
    let next = before.saturating_add(delta);
    if next < 0 {
        map.insert(key.clone(), ("0".to_owned(), expiry));
        return reply2(0, -before.max(0));
    }
    map.insert(
        key.clone(),
        (next.to_string(), Some(now_ms() + ttl.saturating_mul(1_000))),
    );
    reply2(next, delta)
}

/// The conditional expired-cooldown delete, natively: drop both keys
/// only when the stored reset is still at or before now. `rest` is
/// script, count, reset key, reason key, now unix-ms.
/// Pinned FNV-1a digest of crate::cooldowns::DELETE_EXPIRED_COOLDOWN: repin only together with the handler below.
#[cfg(test)]
const DELETE_EXPIRED_COOLDOWN_DIGEST: u64 = 0x2cf9_a404_ad2b_f8a3;

fn handle_eval_delete_expired_cooldown(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(why_key), Some(now)) = (rest.get(2), rest.get(3), rest.get(4)) else {
        return error("EVAL needs two keys and one argument");
    };
    let Ok(now) = now.parse::<i64>() else {
        return error("EVAL arguments are not numbers");
    };
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let expired = live(&map, key)
        .and_then(|value| value.parse::<i64>().ok())
        .is_some_and(|current| current <= now);
    if !expired {
        return integer(0);
    }
    map.remove(key);
    map.remove(why_key);
    integer(1)
}

/// FNV-1a (64-bit) over a script's bytes: the digest pinned beside
/// each mirror handler, so editing a Lua script without revisiting
/// its native handler fails the guard test below.
#[cfg(test)]
fn script_digest(script: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in script.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
/// The Redis TYPE name of a key in the mirror's keyspace.
fn key_type_name(db: &Arc<Db>, key: &str) -> String {
    if live_string_value(db, key).is_some() {
        return "string".to_owned();
    }
    {
        let map = db
            .hashes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if hash_live(&map, key) {
            return "hash".to_owned();
        }
    }
    {
        let sets = db
            .sets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if sets.get(key).is_some_and(|members| !members.is_empty()) {
            return "set".to_owned();
        }
    }
    {
        let zsets = db
            .zsets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if zsets.get(key).is_some_and(|members| !members.is_empty()) {
            return "zset".to_owned();
        }
    }
    {
        let streams = db
            .streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if streams.get(key).is_some_and(|entries| !entries.is_empty()) {
            return "stream".to_owned();
        }
    }
    "none".to_owned()
}

fn reply2(code: i64, a: i64) -> String {
    format!("*2\r\n{}{}", integer(code), integer(a))
}

fn reply4(code: i64, a: i64, b: i64, c: i64) -> String {
    format!(
        "*4\r\n{}{}{}{}",
        integer(code),
        integer(a),
        integer(b),
        integer(c)
    )
}

/// Whether hold `index` of a REKEY_WINDOWS call is a cost hold (its
/// spent counter key follows its taken and listing keys).
fn rekey_windows_is_cost(argv: &[String], index: usize) -> bool {
    arg_i64(
        argv,
        4usize
            .saturating_add(index.saturating_mul(5))
            .saturating_add(3),
    ) == 1
}

/// The type pre-check pass of the window re-price script: every taken
/// and spent counter must be a string (or absent), every listing a
/// hash (or absent). Answers the abort reply when a key has the wrong
/// type, or an error when the declared keys run out.
fn rekey_windows_type_reply(
    db: &Arc<Db>,
    keys: &[String],
    argv: &[String],
    num_holds: usize,
) -> Option<String> {
    let mut key_pos = 1_usize;
    for index in 0..num_holds {
        let (Some(taken), Some(listed)) = (keys.get(key_pos), keys.get(key_pos + 1)) else {
            return Some(error("EVAL needs its declared keys"));
        };
        if !matches!(key_type_name(db, taken).as_str(), "none" | "string") {
            return Some(reply4(
                -1,
                i64::try_from(key_pos + 1).unwrap_or(i64::MAX),
                0,
                0,
            ));
        }
        if !matches!(key_type_name(db, listed).as_str(), "none" | "hash") {
            return Some(reply4(
                -1,
                i64::try_from(key_pos + 2).unwrap_or(i64::MAX),
                0,
                0,
            ));
        }
        if rekey_windows_is_cost(argv, index) {
            let Some(spent_key) = keys.get(key_pos + 2) else {
                return Some(error("EVAL needs its declared keys"));
            };
            if !matches!(key_type_name(db, spent_key).as_str(), "none" | "string") {
                return Some(reply4(
                    -1,
                    i64::try_from(key_pos + 3).unwrap_or(i64::MAX),
                    0,
                    0,
                ));
            }
        }
        key_pos += if rekey_windows_is_cost(argv, index) {
            3
        } else {
            2
        };
    }
    None
}

/// The growth-validation pass of the window re-price script: every
/// growth is checked against its cap (spent plus clamped
/// held-minus-old plus new for cost, clamped held-minus-old plus new
/// otherwise) before any hold moves. Answers the refusal reply for
/// the first overflowing hold.
fn rekey_windows_validate_reply(
    db: &Arc<Db>,
    keys: &[String],
    argv: &[String],
    num_holds: usize,
) -> Option<String> {
    let mut key_pos = 1_usize;
    for index in 0..num_holds {
        let arg_base = 4usize.saturating_add(index.saturating_mul(5));
        let (old, new, max) = (
            arg_i64(argv, arg_base),
            arg_i64(argv, arg_base + 1),
            arg_i64(argv, arg_base + 2),
        );
        if new > old {
            let taken = keys.get(key_pos).map_or("", String::as_str);
            let held: i64 = live_string_value(db, taken)
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            let adjusted = (held - old).max(0);
            let mut spent: i64 = 0;
            let mut projected = adjusted.saturating_add(new);
            if rekey_windows_is_cost(argv, index) {
                let spent_key = keys.get(key_pos + 2).map_or("", String::as_str);
                spent = live_string_value(db, spent_key)
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                projected = projected.saturating_add(spent);
            }
            if projected > max {
                return Some(reply4(
                    2,
                    i64::try_from(index + 1).unwrap_or(i64::MAX),
                    spent,
                    adjusted,
                ));
            }
        }
        key_pos += if rekey_windows_is_cost(argv, index) {
            3
        } else {
            2
        };
    }
    None
}

/// The window re-price script, natively, mirroring the Lua exactly:
/// claim by record equality, type-check every written key before any
/// mutation, validate every growth before moving any hold, then HSET
/// each moved hold's new amount, adjust its counter clamped at zero
/// with its TTL, and store the new record keeping its expiry. `rest`
/// follows the script and its key count: lease key, then per hold the
/// taken counter, its held hash and, for a cost hold, the spent
/// counter; ARGV is expected record, new record, lease id, hold
/// count, then per hold old, new, max, is-cost and taken TTL.
/// Pinned FNV-1a digest of crate::REKEY_WINDOWS: repin only together with the handler below.
#[cfg(test)]
const REKEY_WINDOWS_DIGEST: u64 = 0x336b_4e20_08f9_4a17;

fn handle_eval_rekey_windows(db: &Arc<Db>, rest: &[String]) -> String {
    let Some(numkeys) = rest.get(1).and_then(|value| value.parse::<usize>().ok()) else {
        return error("EVAL arguments are not numbers");
    };
    let Some(keys) = rest.get(2..2usize.saturating_add(numkeys)) else {
        return error("EVAL needs its declared keys");
    };
    let argv = rest.get(2usize.saturating_add(numkeys)..).unwrap_or(&[]);
    let Some(lease_key) = keys.first() else {
        return error("EVAL needs the lease key");
    };
    let lease_type = key_type_name(db, lease_key);
    if lease_type != "none" && lease_type != "string" {
        return reply4(-1, 1, 0, 0);
    }
    if live_string_value(db, lease_key).as_deref() != argv.first().map(String::as_str) {
        return reply4(0, 0, 0, 0);
    }
    let num_holds = usize::try_from(arg_i64(argv, 3).max(0)).unwrap_or(0);
    if let Some(reply) = rekey_windows_type_reply(db, keys, argv, num_holds) {
        return reply;
    }
    if let Some(reply) = rekey_windows_validate_reply(db, keys, argv, num_holds) {
        return reply;
    }
    let lease_field = argv.get(2).map_or("", String::as_str).to_owned();
    let mut key_pos = 1_usize;
    for index in 0..num_holds {
        let arg_base = 4usize.saturating_add(index.saturating_mul(5));
        let (old, new) = (arg_i64(argv, arg_base), arg_i64(argv, arg_base + 1));
        if new != old {
            let (Some(taken), Some(listed)) = (keys.get(key_pos), keys.get(key_pos + 1)) else {
                return error("EVAL needs its declared keys");
            };
            let amount = argv.get(arg_base + 1).cloned().unwrap_or_default();
            {
                let mut map = db
                    .hashes
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if !hash_live(&map, listed) {
                    map.remove(listed);
                }
                let entry = map.entry(listed.clone()).or_default();
                match entry.0.iter_mut().find(|(name, _)| name == &lease_field) {
                    Some((_, stored)) => *stored = amount,
                    None => entry.0.push((lease_field.clone(), amount)),
                }
            }
            let _ = incrby_string_value(db, taken, new - old);
            clamp_string_at_zero(db, taken);
            expire_string_value(
                db,
                taken,
                u64::try_from(arg_i64(argv, arg_base + 4).max(0)).unwrap_or(0),
            );
        }
        key_pos += if rekey_windows_is_cost(argv, index) {
            3
        } else {
            2
        };
    }
    {
        let mut map = db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let expiry = map.get(lease_key).and_then(|(_, at)| *at);
        map.insert(
            lease_key.clone(),
            (argv.get(1).cloned().unwrap_or_default(), expiry),
        );
    }
    reply4(1, 0, 0, 0)
}

fn handle_eval(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(script), Some(numkeys)) = (rest.first(), rest.get(1)) else {
        return error("EVAL needs a script and the number of keys");
    };
    if script == crate::cooldowns::SET_IF_GREATER && numkeys == "2" {
        return handle_eval_set_if_greater(db, rest);
    }
    if script == crate::cooldowns::DELETE_EXPIRED_COOLDOWN && numkeys == "2" {
        return handle_eval_delete_expired_cooldown(db, rest);
    }
    if script == crate::INCR_AND_EXPIRE && numkeys == "1" {
        return handle_eval_incr_and_expire(db, rest);
    }
    if script == crate::ADMIT_BUDGET_WINDOW {
        return handle_eval_admit_budget_window(db, rest);
    }
    if script == crate::SETTLE_LEASE {
        return handle_eval_settle_lease(db, rest);
    }
    if script == crate::REKEY_WINDOWS {
        return handle_eval_rekey_windows(db, rest);
    }
    if script == crate::DECR_CLAMPED && numkeys == "1" {
        return handle_eval_decr_clamped(db, rest);
    }
    if script == crate::RELEASE_HOLD && numkeys == "2" {
        return handle_eval_release_hold(db, rest);
    }
    if script == crate::CAS_LEASE && numkeys == "1" {
        return handle_eval_cas_lease(db, rest);
    }
    if script == crate::INCR_CLAMPED_EXPIRE && numkeys == "1" {
        return handle_eval_incr_clamped_expire(db, rest);
    }
    error("this test server only runs the crate's own scripts")
}

/// The cooldown set-if-greater script, natively: unless an equal or
/// later reset is stored, store the reset and its reason with one
/// expiry. `rest` follows the script and its key count: reset key,
/// reason key, until, ttl seconds, reason.
/// Pinned FNV-1a digest of crate::cooldowns::SET_IF_GREATER: repin only together with the handler below.
#[cfg(test)]
const SET_IF_GREATER_DIGEST: u64 = 0x0f24_15e6_15bf_d511;

fn handle_eval_set_if_greater(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(why_key), Some(until), Some(ttl), Some(reason)) = (
        rest.get(2),
        rest.get(3),
        rest.get(4),
        rest.get(5),
        rest.get(6),
    ) else {
        return error("EVAL needs two keys and three arguments");
    };
    let (Ok(until), Ok(ttl)) = (until.parse::<i64>(), ttl.parse::<u64>()) else {
        return error("EVAL arguments are not numbers");
    };
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let stored = live(&map, key).and_then(|value| value.parse::<i64>().ok());
    if stored.is_some_and(|current| current >= until) {
        return integer(0);
    }
    // One expiry for both keys, so the reason goes with its reset.
    let expiry = Some(now_ms() + ttl.saturating_mul(1_000));
    map.insert(key.to_owned(), (until.to_string(), expiry));
    map.insert(why_key.to_owned(), (reason.to_owned(), expiry));
    integer(1)
}

/// The increment-with-expiry script, natively: `INCRBY` the key by the
/// amount and set its TTL, returning the new value. A missing or
/// expired key starts at zero, as `INCRBY` does.
/// Pinned FNV-1a digest of crate::INCR_AND_EXPIRE: repin only together with the handler below.
#[cfg(test)]
const INCR_AND_EXPIRE_DIGEST: u64 = 0x758f_968b_afb1_4da0;

fn handle_eval_incr_and_expire(db: &Arc<Db>, rest: &[String]) -> String {
    let (Some(key), Some(amount), Some(ttl)) = (rest.get(2), rest.get(3), rest.get(4)) else {
        return error("EVAL needs one key and two arguments");
    };
    let (Ok(amount), Ok(ttl)) = (amount.parse::<i64>(), ttl.parse::<u64>()) else {
        return error("EVAL arguments are not numbers");
    };
    let mut map = db
        .strings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let current = live(&map, key)
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    let next = current.saturating_add(amount);
    map.insert(
        key.to_owned(),
        (next.to_string(), Some(now_ms() + ttl.saturating_mul(1_000))),
    );
    integer(next)
}

fn hash_get_value(db: &Arc<Db>, holds: &str, field: &str) -> String {
    let map = db
        .hashes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    map.get(holds)
        .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
        .and_then(|(fields, _)| fields.iter().find(|(name, _)| name == field))
        .map_or_else(|| "0".to_owned(), |(_, value)| value.clone())
}

/// Reaps the dead candidate holds for the budget-window script,
/// natively: a candidate whose declared lease key does not exist is
/// dead, and its freshly read amount leaves the counter clamped at
/// zero only when this reap's HDEL claims the listing.
fn reap_dead_budget_holds(
    db: &Arc<Db>,
    counter: &str,
    holds: &str,
    candidates: &[(String, String)],
) {
    for (field, lease_key) in candidates {
        if live_string_value(db, lease_key).is_some() {
            continue;
        }
        let held: i64 = hash_get_value(db, holds, field).parse().unwrap_or(0);
        if hash_del_count(db, holds, field) == 1 && held != 0 {
            let _ = decr_clamped_string_value(db, counter, held);
        }
    }
}

/// The budget-window script, natively, mirroring the Lua exactly:
/// reap the candidate dead holds passed as declared lease keys (only
/// an existing counter is decremented, clamped at zero, and only when
/// the HDEL claims the listing), refuse without taking or listing
/// anything when the amount would take the counter past the cap (with
/// spent added for a cost window), else increment the counter, expire
/// it, list the hold and expire the listing. Answers the three
/// integers the Lua returns.
/// Pinned FNV-1a digest of crate::ADMIT_BUDGET_WINDOW: repin only together with the handler below.
#[cfg(test)]
const ADMIT_BUDGET_WINDOW_DIGEST: u64 = 0xa5cc_c3ec_fc33_77cd;

fn handle_eval_admit_budget_window(db: &Arc<Db>, rest: &[String]) -> String {
    let Some(numkeys) = rest.get(1).and_then(|value| value.parse::<usize>().ok()) else {
        return error("EVAL arguments are not numbers");
    };
    let Some(keys) = rest.get(2..2usize.saturating_add(numkeys)) else {
        return error("EVAL needs its declared keys");
    };
    let argv = rest.get(2usize.saturating_add(numkeys)..).unwrap_or(&[]);
    let (Some(counter), Some(holds), Some(spent_key)) = (keys.first(), keys.get(1), keys.get(2))
    else {
        return error("EVAL needs three keys");
    };
    let (Some(amount), Some(max), Some(window_ttl), Some(holds_ttl)) = (
        argv.first().and_then(|value| value.parse::<i64>().ok()),
        argv.get(1).and_then(|value| value.parse::<i64>().ok()),
        argv.get(2).and_then(|value| value.parse::<u64>().ok()),
        argv.get(3).and_then(|value| value.parse::<u64>().ok()),
    ) else {
        return error("EVAL arguments are not numbers");
    };
    let is_cost = arg_i64(argv, 5) == 1;
    let lease = argv.get(4).map(String::as_str).unwrap_or_default();
    let num_candidates = usize::try_from(arg_i64(argv, 6).max(0)).unwrap_or(0);
    let candidates: Vec<(String, String)> = (0..num_candidates)
        .filter_map(|index| {
            let field = argv.get(7usize.saturating_add(index))?;
            let lease_key = keys.get(3usize.saturating_add(index))?;
            Some((field.clone(), lease_key.clone()))
        })
        .collect();
    reap_dead_budget_holds(db, counter, holds, &candidates);
    let (current, spent) = {
        let map = db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = live(&map, counter)
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        let spent = if is_cost {
            live(&map, spent_key)
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0)
        } else {
            0
        };
        (current, spent)
    };
    let projected = current
        .saturating_add(amount)
        .saturating_add(if is_cost { spent } else { 0 });
    if projected > max {
        return format!("*3\r\n{}{}{}", integer(0), integer(current), integer(spent));
    }
    let held_now = current.saturating_add(amount);
    {
        let mut map = db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.insert(
            counter.to_owned(),
            (
                held_now.to_string(),
                Some(now_ms() + window_ttl.saturating_mul(1_000)),
            ),
        );
    }
    if amount != 0 {
        let mut map = db
            .hashes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !hash_live(&map, holds) {
            map.remove(holds);
        }
        let entry = map.entry(holds.to_owned()).or_default();
        match entry.0.iter_mut().find(|(name, _)| name == lease) {
            Some((_, stored)) => *stored = amount.to_string(),
            None => entry.0.push((lease.to_owned(), amount.to_string())),
        }
        entry.1 = Some(now_ms() + holds_ttl.saturating_mul(1_000));
    }
    format!(
        "*3\r\n{}{}{}",
        integer(1),
        integer(held_now),
        integer(spent)
    )
}

fn score_bound(raw: &str) -> Option<f64> {
    match raw.to_ascii_lowercase().as_str() {
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        other => other.parse().ok(),
    }
}

fn zadd(db: &Arc<Db>, rest: &[String]) -> String {
    // ZADD key score member
    let (Some(key), Some(score), Some(member)) = (rest.first(), rest.get(1), rest.get(2)) else {
        return error("ZADD needs a key, a score and a member");
    };
    let Ok(score) = score.parse::<f64>() else {
        return error("ZADD score is not a number");
    };
    let mut zsets = db
        .zsets
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let bucket = zsets.entry(key.clone()).or_default();
    let mut added = 0_i64;
    match bucket.iter_mut().find(|(_, existing)| existing == member) {
        Some(entry) => entry.0 = score,
        None => {
            bucket.push((score, member.clone()));
            added = 1;
        }
    }
    bucket.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    integer(added)
}

fn zrem(db: &Arc<Db>, rest: &[String]) -> String {
    // ZREM key member [member ...]
    let (Some(key), members) = (rest.first(), rest.get(1..).unwrap_or(&[])) else {
        return error("ZREM needs a key and a member");
    };
    if members.is_empty() {
        return error("ZREM needs a member");
    }
    let mut zsets = db
        .zsets
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let removed = match zsets.get_mut(key) {
        Some(bucket) => {
            let before = bucket.len();
            bucket.retain(|(_, member)| !members.contains(member));
            before - bucket.len()
        }
        None => 0,
    };
    integer(i64::try_from(removed).unwrap_or(0))
}

fn zrangebyscore(db: &Arc<Db>, rest: &[String]) -> String {
    // ZRANGEBYSCORE key min max [LIMIT offset count], inclusive bounds,
    // -inf/+inf accepted like plain numbers.
    let (Some(key), Some(min), Some(max)) = (rest.first(), rest.get(1), rest.get(2)) else {
        return error("ZRANGEBYSCORE needs a key and a score range");
    };
    let (Some(min), Some(max)) = (score_bound(min), score_bound(max)) else {
        return error("ZRANGEBYSCORE bound is not a number");
    };
    let mut offset = 0_usize;
    let mut count = usize::MAX;
    let mut index = 3;
    while let Some(option) = rest.get(index) {
        if option.eq_ignore_ascii_case("LIMIT") {
            offset = rest
                .get(index + 1)
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            count = rest
                .get(index + 2)
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            index += 3;
        } else {
            return error(&format!("unsupported ZRANGEBYSCORE option {option}"));
        }
    }
    let zsets = db
        .zsets
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let selected: Vec<&String> = zsets
        .get(key)
        .map(|bucket| {
            bucket
                .iter()
                .filter(|(score, _)| *score >= min && *score <= max)
                .map(|(_, member)| member)
                .skip(offset)
                .take(count)
                .collect()
        })
        .unwrap_or_default();
    let mut payload = format!("*{}\r\n", selected.len());
    for member in &selected {
        payload.push_str(&bulk(Some(member)));
    }
    payload
}

#[expect(
    clippy::too_many_lines,
    reason = "one match over the supported command set; each arm is a line or three"
)]
fn handle(args: &[String], db: &Arc<Db>) -> String {
    let Some(command) = args.first().map(|c| c.to_ascii_uppercase()) else {
        return error("empty command");
    };
    let rest = args.get(1..).unwrap_or(&[]);
    let reply = match command.as_str() {
        "PING" => simple("PONG"),
        // As on a real Redis 7: CLUSTER INFO carries no
        // cluster_enabled line and errors when cluster mode is off;
        // the cluster_enabled flag lives in INFO's cluster section.
        "CLUSTER" => match rest.first().map(String::as_str) {
            Some("INFO") => {
                let enabled = *db
                    .cluster_enabled
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if enabled {
                    bulk(Some(
                        "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\n",
                    ))
                } else {
                    error("This instance has cluster support disabled")
                }
            }
            _ => error("unknown CLUSTER subcommand"),
        },
        "INFO" => {
            let enabled = *db
                .cluster_enabled
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let section = rest
                .first()
                .map_or("", |name| name.as_str())
                .to_ascii_lowercase();
            let mode = if enabled { "cluster" } else { "standalone" };
            let payload = match section.as_str() {
                "" | "all" | "cluster" | "server" => {
                    let mut text = String::new();
                    if section != "cluster" {
                        text.push_str(&format!("# Server\r\nredis_mode:{mode}\r\n"));
                    }
                    if section != "server" {
                        text.push_str(&format!(
                            "# Cluster\r\ncluster_enabled:{}\r\n",
                            u8::from(enabled)
                        ));
                    }
                    text
                }
                _ => String::new(),
            };
            bulk(Some(&payload))
        }
        "TYPE" => {
            let key = rest.first().map(String::as_str).unwrap_or_default();
            simple(&key_type_name(db, key))
        }
        "AUTH" | "SELECT" | "CLIENT" | "COMMAND" => simple("OK"),
        "HELLO" => error("unknown command 'HELLO'"),
        "GET" => handle_get(db, rest),
        "SET" => handle_set(db, rest),
        "HSET" => handle_hash_set(db, rest),
        "HDEL" => handle_hash_del(db, rest),
        "HGETALL" => handle_hash_get_all(db, rest),
        "EVAL" => handle_eval(db, rest),
        "DEL" => {
            let mut removed = 0_i64;
            {
                let mut map = db
                    .strings
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for key in rest {
                    if map.remove(key).is_some() {
                        removed += 1;
                    }
                }
            }
            let mut map = db
                .hashes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for key in rest {
                if hash_live(&map, key) {
                    map.remove(key);
                    removed += 1;
                }
            }
            integer(removed)
        }
        "EXISTS" => {
            let strings = db
                .strings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let hashes = db
                .hashes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let existing = rest
                .iter()
                .filter(|key| live(&strings, key).is_some() || hash_live(&hashes, key))
                .count();
            integer(i64::try_from(existing).unwrap_or(i64::MAX))
        }
        "EXPIRE" => {
            let (Some(key), Some(secs)) = (rest.first(), rest.get(1)) else {
                return error("EXPIRE needs a key and seconds");
            };
            let secs: u64 = secs.parse().unwrap_or(0);
            let until = Some(now_ms() + secs * 1000);
            let mut map = db
                .strings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some((_, at)) = map
                .get_mut(key)
                .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
            {
                *at = until;
                return integer(1);
            }
            drop(map);
            let mut map = db
                .hashes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match map
                .get_mut(key)
                .filter(|(_, expiry)| expiry.is_none_or(|at| now_ms() < at))
            {
                Some((_, at)) => {
                    *at = until;
                    integer(1)
                }
                None => integer(0),
            }
        }
        "SETEX" => {
            // SETEX key seconds value
            let (Some(key), Some(secs), Some(value)) = (rest.first(), rest.get(1), rest.get(2))
            else {
                return error("SETEX needs a key, seconds and value");
            };
            let secs: u64 = secs.parse().unwrap_or(0);
            let mut map = db
                .strings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.insert(key.clone(), (value.clone(), Some(now_ms() + secs * 1000)));
            simple("OK")
        }
        "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
            let key = rest.first().map(String::as_str).unwrap_or_default();
            let delta: i64 = match command.as_str() {
                "INCR" => 1,
                "DECR" => -1,
                "INCRBY" | "DECRBY" => {
                    rest.get(1).and_then(|v| v.parse().ok()).unwrap_or(0)
                        * if command == "DECRBY" { -1 } else { 1 }
                }
                _ => 0,
            };
            let mut map = db
                .strings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if live(&map, key).is_none() {
                map.insert(key.to_owned(), ("0".to_owned(), None));
            }
            let Some(entry) = map.get_mut(key) else {
                return error("key vanished");
            };
            let current: i64 = entry.0.parse().unwrap_or(0);
            let next = current.saturating_add(delta);
            entry.0 = next.to_string();
            integer(next)
        }
        "SADD" => {
            let Some(key) = rest.first() else {
                return error("SADD needs a key");
            };
            let members = rest.get(1..).unwrap_or(&[]);
            let mut sets = db
                .sets
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let bucket = sets.entry(key.clone()).or_default();
            let mut added = 0_i64;
            for member in members {
                if !bucket.contains(member) {
                    bucket.push(member.clone());
                    added += 1;
                }
            }
            integer(added)
        }
        "SMEMBERS" => {
            let key = rest.first().map(String::as_str).unwrap_or_default();
            let sets = db
                .sets
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let members = sets.get(key).cloned().unwrap_or_default();
            let mut payload = format!("*{}\r\n", members.len());
            for member in members {
                payload.push_str(&bulk(Some(&member)));
            }
            payload
        }
        "ZADD" => zadd(db, rest),
        "ZREM" => zrem(db, rest),
        "ZRANGEBYSCORE" => zrangebyscore(db, rest),
        "XADD" => {
            // XADD key [MAXLEN ~|= count] id field value [...] — the
            // store sends `*` for the id; any id is accepted. A MAXLEN
            // clause trims the stream to its newest count entries
            // (exactly here; a real server trims approximately).
            let Some(key) = rest.first() else {
                return error("XADD needs a key");
            };
            let mut rest_index = 1_usize;
            let mut maxlen: Option<usize> = None;
            if rest
                .get(rest_index)
                .is_some_and(|arg| arg.eq_ignore_ascii_case("MAXLEN"))
            {
                maxlen = rest
                    .get(rest_index + 2)
                    .and_then(|count| count.parse::<usize>().ok());
                rest_index += 3;
            }
            let fields = rest.get(rest_index + 1..).unwrap_or(&[]);
            *db.last_xadd_args
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = rest.to_vec();
            let mut streams = db
                .streams
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let payload = fields.join("\u{1f}");
            let entries = streams.entry(key.clone()).or_default();
            entries.push(payload);
            if let Some(cap) = maxlen
                && entries.len() > cap
            {
                let excess = entries.len() - cap;
                entries.drain(..excess);
            }
            let mut seq = db
                .stream_seq
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *seq += 1;
            simple(&format!("0-{seq}"))
        }
        other => error(&format!("unknown command '{other}'")),
    };
    if is_traced_mutation(&command) && !reply.starts_with('-') {
        trace_snapshot(db);
    }
    reply
}

/// The mutating commands whose application is recorded by `start_trace`.
fn is_traced_mutation(command: &str) -> bool {
    matches!(
        command,
        "SET"
            | "SETEX"
            | "DEL"
            | "EXPIRE"
            | "INCR"
            | "DECR"
            | "INCRBY"
            | "DECRBY"
            | "EVAL"
            | "ZADD"
            | "ZREM"
    )
}

/// Records one snapshot of the live string keyspace, when tracing is on.
///
/// The trace lock is held across capture and push: a snapshot built while
/// a newer snapshot was already pushed would record an older keyspace
/// after a newer one, and the trace would show a monotonic value going
/// backwards that the store never actually stored.
fn trace_snapshot(db: &Arc<Db>) {
    let mut trace = db
        .trace
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(trace) = trace.as_mut() else {
        return;
    };
    let snapshot: KeySnapshot = {
        let strings = db
            .strings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        strings
            .iter()
            .filter(|(_, (_, expiry))| expiry.is_none_or(|at| now_ms() < at))
            .map(|(key, (value, _))| (key.clone(), value.clone()))
            .collect()
    };
    trace.push(snapshot);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| (*arg).to_owned()).collect()
    }

    /// A transaction answers its commands at `EXEC`, every one of them, and
    /// they are in place for the next command.
    /// R9 guard: every Lua script the mirror emulates is pinned by
    /// digest beside its handler. Editing a script constant without
    /// revisiting the handler (and repinning) fails here.
    #[test]
    fn every_script_digest_still_matches_its_mirror_handler() {
        for (name, digest, pinned) in [
            (
                "INCR_AND_EXPIRE",
                script_digest(crate::INCR_AND_EXPIRE),
                INCR_AND_EXPIRE_DIGEST,
            ),
            (
                "DECR_CLAMPED",
                script_digest(crate::DECR_CLAMPED),
                DECR_CLAMPED_DIGEST,
            ),
            (
                "RELEASE_HOLD",
                script_digest(crate::RELEASE_HOLD),
                RELEASE_HOLD_DIGEST,
            ),
            (
                "CAS_LEASE",
                script_digest(crate::CAS_LEASE),
                CAS_LEASE_DIGEST,
            ),
            (
                "INCR_CLAMPED_EXPIRE",
                script_digest(crate::INCR_CLAMPED_EXPIRE),
                INCR_CLAMPED_EXPIRE_DIGEST,
            ),
            (
                "ADMIT_BUDGET_WINDOW",
                script_digest(crate::ADMIT_BUDGET_WINDOW),
                ADMIT_BUDGET_WINDOW_DIGEST,
            ),
            (
                "SETTLE_LEASE",
                script_digest(crate::SETTLE_LEASE),
                SETTLE_LEASE_DIGEST,
            ),
            (
                "SET_IF_GREATER",
                script_digest(crate::cooldowns::SET_IF_GREATER),
                SET_IF_GREATER_DIGEST,
            ),
            (
                "DELETE_EXPIRED_COOLDOWN",
                script_digest(crate::cooldowns::DELETE_EXPIRED_COOLDOWN),
                DELETE_EXPIRED_COOLDOWN_DIGEST,
            ),
            (
                "REKEY_WINDOWS",
                script_digest(crate::REKEY_WINDOWS),
                REKEY_WINDOWS_DIGEST,
            ),
        ] {
            assert_eq!(
                digest, pinned,
                "{name} changed: revisit its mirror handler in test_server.rs and repin its digest"
            );
        }
    }
    #[test]
    fn a_multi_exec_transaction_runs_its_queue_whole() {
        let db = Arc::new(Db::default());
        let mut queued = None;
        assert_eq!(
            step(&mut queued, &command(&["EXEC"]), &db),
            "-ERR EXEC without MULTI\r\n"
        );
        assert_eq!(step(&mut queued, &command(&["MULTI"]), &db), "+OK\r\n");
        assert_eq!(
            step(&mut queued, &command(&["MULTI"]), &db),
            "-ERR MULTI calls can not be nested\r\n"
        );
        assert_eq!(
            step(&mut queued, &command(&["SETEX", "reset", "9", "42"]), &db),
            "+QUEUED\r\n"
        );
        assert_eq!(
            step(
                &mut queued,
                &command(&["SETEX", "why", "9", "rate_limited"]),
                &db
            ),
            "+QUEUED\r\n"
        );
        assert_eq!(
            step(&mut queued, &command(&["EXEC"]), &db),
            "*2\r\n+OK\r\n+OK\r\n"
        );
        assert!(queued.is_none(), "EXEC closes the transaction");
        assert_eq!(
            step(&mut queued, &command(&["GET", "reset"]), &db),
            "$2\r\n42\r\n"
        );
        assert_eq!(
            step(&mut queued, &command(&["GET", "why"]), &db),
            "$12\r\nrate_limited\r\n"
        );
    }
}
