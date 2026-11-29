//! A minimal in-process Redis server for tests: the command subset the
//! store actually issues (strings, hashes, sets, streams and `MULTI`/`EXEC`
//! transactions), executed with real Redis command semantics (one command
//! or one transaction at a time, integer counters, lazy key expiry) over a
//! real TCP socket on loopback, speaking RESP2.
//!
//! This exists so the store's client code runs against the real wire
//! protocol, not a mock of the client library, in environments that have
//! no Redis server binary. It is exposed behind the `test-server`
//! feature — never enabled in production builds — for this crate's own
//! tests and for downstream integration tests (the app's replica-arm
//! runtime tests).

use std::collections::HashMap;
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    streams: Mutex<HashMap<String, Vec<String>>>,
    stream_seq: Mutex<u64>,
    /// Held while one command, or one transaction's queued commands, run.
    gate: Mutex<()>,
    /// The faults a test armed, in the order they fire.
    drops: Mutex<Vec<Dropped>>,
}

/// Close the connection instead of answering a `command` whose key ends
/// with `key_suffix`.
struct Dropped {
    command: String,
    key_suffix: String,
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
    /// key ends with `key_suffix`: what a dropped connection looks like to
    /// the client, with every command before it already applied, unless it
    /// sat in a transaction that never reached `EXEC`. Armed faults fire
    /// one at a time, each on the next command that matches.
    pub fn drop_next(&self, command: &str, key_suffix: &str) {
        self.db
            .drops
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Dropped {
                command: command.to_ascii_uppercase(),
                key_suffix: key_suffix.to_owned(),
            });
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

/// Whether an armed fault is for this command; that fault then fires.
fn drops(db: &Arc<Db>, args: &[String]) -> bool {
    let mut armed = db
        .drops
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fired = armed.iter().position(
        |Dropped {
             command,
             key_suffix,
         }| {
            args.first()
                .is_some_and(|name| name.eq_ignore_ascii_case(command))
                && args.get(1).is_some_and(|key| key.ends_with(key_suffix))
        },
    );
    if let Some(at) = fired {
        armed.swap_remove(at);
    }
    fired.is_some()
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
        if byte[0] == b'\n' {
            if buffer.last() == Some(&b'\r') {
                buffer.pop();
            }
            return Some(());
        }
        buffer.push(byte[0]);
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

#[expect(
    clippy::too_many_lines,
    reason = "one match over the supported command set; each arm is a line or three"
)]
fn handle(args: &[String], db: &Arc<Db>) -> String {
    let Some(command) = args.first().map(|c| c.to_ascii_uppercase()) else {
        return error("empty command");
    };
    let rest = args.get(1..).unwrap_or(&[]);
    match command.as_str() {
        "PING" => simple("PONG"),
        "AUTH" | "SELECT" | "CLIENT" | "COMMAND" => simple("OK"),
        "HELLO" => error("unknown command 'HELLO'"),
        "GET" => handle_get(db, rest),
        "SET" => handle_set(db, rest),
        "HSET" => handle_hash_set(db, rest),
        "HDEL" => handle_hash_del(db, rest),
        "HGETALL" => handle_hash_get_all(db, rest),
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
        "XADD" => {
            // XADD key id field value [field value ...] — the store sends
            // `*` for the id; any id is accepted.
            let Some(key) = rest.first() else {
                return error("XADD needs a key");
            };
            let fields = rest.get(2..).unwrap_or(&[]);
            let mut streams = db
                .streams
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let payload = fields.join("\u{1f}");
            streams.entry(key.clone()).or_default().push(payload);
            let mut seq = db
                .stream_seq
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *seq += 1;
            simple(&format!("0-{seq}"))
        }
        other => error(&format!("unknown command '{other}'")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| (*arg).to_owned()).collect()
    }

    /// A transaction answers its commands at `EXEC`, every one of them, and
    /// they are in place for the next command.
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
