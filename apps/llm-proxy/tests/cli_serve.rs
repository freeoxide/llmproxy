//! Integration tests for the `serve` command: pre-flight config validation
//! (the full extension matrix lives in `src/config_validation.rs`) and the
//! shutdown deadline, driven against the real binary.

#[cfg(test)]
mod tests {

    use llm_proxy_app::config_validation::validate_toml_extension;

    #[test]
    fn serve_rejects_non_toml_config_with_unsupported_message() {
        let result = validate_toml_extension(std::path::Path::new("config.json"));
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("unsupported"),
            "expected 'unsupported' in error: {msg}"
        );
    }
}

#[cfg(test)]
#[cfg(unix)]
mod shutdown_deadline {
    use std::io::{ErrorKind, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::path::Path;
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::time::{Duration, Instant};

    const WAIT_LIMIT: Duration = Duration::from_secs(15);

    struct RunningServer {
        child: Child,
        addr: SocketAddr,
        _dir: tempfile::TempDir,
    }

    fn write_config(dir: &Path, addr: SocketAddr, upstream: SocketAddr) -> std::path::PathBuf {
        let providers = dir.join("providers");
        std::fs::create_dir(&providers).unwrap();
        std::fs::write(
            providers.join("upstream.toml"),
            format!(
                r#"[provider]
name = "upstream"
api_key = "test-upstream-key-not-real"
auth_style = "bearer"
[provider.adapters.chat]
protocol = "openai_chat_completions"
endpoint = "http://{upstream}/chat/completions"
[provider.routes]
chat_completions = "chat"
"#
            ),
        )
        .unwrap();
        let config = dir.join("config.toml");
        std::fs::write(
            &config,
            format!(
                r#"[server]
bind = "{addr}"
request_timeout = "60s"
shutdown_timeout = "1s"
log_level = "warn"
hot_reload = false
rate_limit_rpm = 0
trust_forwarded_headers = false
server_name = "llm-proxy"
[auth]
mode = "none"
[storage]
path = "{storage}"
"#,
                storage = dir.join("usage.db").display(),
            ),
        )
        .unwrap();
        config
    }

    impl RunningServer {
        /// Starts the binary with a one-second drain deadline and returns once
        /// it answers `/health` with its own 200.
        fn start(upstream: SocketAddr) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let addr = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap();
            let config = write_config(dir.path(), addr, upstream);

            let child = Command::new(env!("CARGO_BIN_EXE_llm-proxy"))
                .args(["serve", "--config"])
                .arg(&config)
                .env("HOME", dir.path())
                .env("NO_PROXY", "127.0.0.1")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut server = Self {
                child,
                addr,
                _dir: dir,
            };
            server.wait_until_listening();
            server
        }

        fn wait_until_listening(&mut self) {
            let started = Instant::now();
            loop {
                // The port above was reserved by binding and dropping a
                // listener, so until this server binds it, the kernel can
                // hand the address to another concurrent socket, and a bare
                // TCP connect would greet that squatter. Only a served 200
                // from /health — which only this server can answer — counts
                // as "listening".
                if self.serves_health() {
                    return;
                }
                let exited = self.child.try_wait().unwrap();
                assert!(exited.is_none(), "server exited during startup: {exited:?}");
                assert!(started.elapsed() < WAIT_LIMIT, "server never started");
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        /// One `/health` attempt against the bound address: true only when
        /// the peer answers this server's own `HTTP/1.1 200`. Anything else —
        /// refused connect, reset, silence, or a squatter's response — is
        /// "not ready yet".
        fn serves_health(&self) -> bool {
            let Ok(mut stream) = TcpStream::connect(self.addr) else {
                return false;
            };
            if stream
                .set_read_timeout(Some(Duration::from_millis(500)))
                .is_err()
            {
                return false;
            }
            // The host guard under anonymous auth refuses a Host that does
            // not name this listener, so the readiness probe spells the
            // bound address (see the drain test below).
            let request = format!(
                "GET /health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n",
                addr = self.addr
            );
            if stream.write_all(request.as_bytes()).is_err() {
                return false;
            }
            let mut reply = String::new();
            stream.read_to_string(&mut reply).is_ok() && reply.starts_with("HTTP/1.1 200")
        }

        fn send_sigterm(&self) {
            let status = Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success());
        }

        fn wait_for_exit(&mut self) -> ExitStatus {
            let started = Instant::now();
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                assert!(started.elapsed() < WAIT_LIMIT, "server never exited");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    impl Drop for RunningServer {
        fn drop(&mut self) {
            if let Err(error) = self.child.kill().and_then(|()| self.child.wait().map(drop)) {
                eprintln!("failed to stop the test server: {error}");
            }
        }
    }

    fn silent_upstream() -> TcpListener {
        TcpListener::bind("127.0.0.1:0").unwrap()
    }

    /// Returns the upstream side of the proxied request, which never gets a reply.
    fn accept_within_limit(upstream: &TcpListener) -> TcpStream {
        let started = Instant::now();
        loop {
            match upstream.accept() {
                Ok((stream, _)) => return stream,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    assert!(
                        started.elapsed() < WAIT_LIMIT,
                        "request never reached upstream"
                    );
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("upstream accept failed: {error}"),
            }
        }
    }

    #[test]
    fn server_outlives_its_deadline_until_signalled_then_exits_cleanly() {
        let upstream = silent_upstream();
        let mut server = RunningServer::start(upstream.local_addr().unwrap());

        std::thread::sleep(Duration::from_secs(2));

        let exited = server.child.try_wait().unwrap();
        assert!(exited.is_none(), "server exited on its own: {exited:?}");
        let mut health = TcpStream::connect(server.addr).unwrap();
        // The host guard refuses a foreign Host under anonymous auth; spell
        // the bound address (see `serves_health`).
        write!(
            health,
            "GET /health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n",
            addr = server.addr
        )
        .unwrap();
        let mut reply = String::new();
        health.read_to_string(&mut reply).unwrap();
        assert!(reply.starts_with("HTTP/1.1 200"), "health reply: {reply}");

        server.send_sigterm();
        assert!(server.wait_for_exit().success());
    }

    #[test]
    fn deadline_ends_a_drain_that_a_stuck_request_would_hold_open() {
        let upstream = silent_upstream();
        upstream.set_nonblocking(true).unwrap();
        let mut server = RunningServer::start(upstream.local_addr().unwrap());

        let body = r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#;
        let mut client = TcpStream::connect(server.addr).unwrap();
        // The host guard under anonymous auth refuses a Host that does not
        // name this listener, so the request must spell its address.
        write!(
            client,
            "POST /providers/upstream/v1/chat/completions HTTP/1.1\r\nHost: {addr}\r\n\
             Content-Type: application/json\r\nContent-Length: {length}\r\n\r\n{body}",
            addr = server.addr,
            length = body.len(),
        )
        .unwrap();
        let _held_open = accept_within_limit(&upstream);

        server.send_sigterm();
        assert_eq!(server.wait_for_exit().code(), Some(1));
    }
}

#[cfg(test)]
#[cfg(unix)]
mod log_format_startup {
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::process::{Command, Stdio};
    use std::sync::Mutex;
    use std::time::Duration;

    use llm_proxy_app::commands::resolve_parent_log_format;
    use llm_proxy_core::LogFormat;

    static RUST_LOG_FORMAT_LOCK: Mutex<()> = Mutex::new(());

    /// RAII guard over `RUST_LOG_FORMAT`, mirroring `cli_init.rs`'s
    /// `HomeGuard`.
    struct RustLogFormatGuard {
        prior: Option<String>,
    }

    impl RustLogFormatGuard {
        fn set(value: &str) -> Self {
            let prior =
                std::env::var_os("RUST_LOG_FORMAT").map(|v| v.to_string_lossy().into_owned());
            #[expect(
                unsafe_code,
                reason = "std::env::set_var is unsafe since edition 2024; RUST_LOG_FORMAT_LOCK is held by the caller, see the SAFETY note below"
            )]
            // SAFETY: `set_var` is sound only when no other thread reads or
            // writes the environment concurrently. Every constructor call
            // site holds `RUST_LOG_FORMAT_LOCK` for the whole lifetime of the
            // returned guard, so this thread has exclusive access to the
            // environment here.
            unsafe {
                std::env::set_var("RUST_LOG_FORMAT", value)
            };
            Self { prior }
        }

        fn remove() -> Self {
            let prior =
                std::env::var_os("RUST_LOG_FORMAT").map(|v| v.to_string_lossy().into_owned());
            #[expect(
                unsafe_code,
                reason = "std::env::remove_var is unsafe since edition 2024; RUST_LOG_FORMAT_LOCK is held by the caller, see the SAFETY note below"
            )]
            // SAFETY: same invariant as `set` — the caller holds
            // `RUST_LOG_FORMAT_LOCK`, so no other thread touches the
            // environment during the call.
            unsafe {
                std::env::remove_var("RUST_LOG_FORMAT")
            };
            Self { prior }
        }
    }

    impl Drop for RustLogFormatGuard {
        #[expect(
            unsafe_code,
            reason = "restores RUST_LOG_FORMAT via unsafe set_var/remove_var while RUST_LOG_FORMAT_LOCK is still held, see the SAFETY note below"
        )]
        fn drop(&mut self) {
            match self.prior.as_ref() {
                // SAFETY: the guard is dropped before the `RUST_LOG_FORMAT_LOCK`
                // guard it shares a scope with (reverse drop order), so the
                // lock is still held and no other thread can touch the
                // environment while the value is restored.
                Some(v) => unsafe { std::env::set_var("RUST_LOG_FORMAT", v) },
                // SAFETY: same invariant as the `Some` arm — the lock is
                // still held, giving this thread exclusive access.
                None => unsafe { std::env::remove_var("RUST_LOG_FORMAT") },
            }
        }
    }

    /// The `--background` parent logs spawn failures itself, so it must
    /// resolve `server.log_format` the way the daemon child does (BUG-25,
    /// fix-brief 07-15): the configured format is honoured and
    /// `RUST_LOG_FORMAT` still wins.
    ///
    /// Pinned through `resolve_parent_log_format` because the parent has no
    /// tracing-visible spawn failure that fires deterministically: the
    /// earliest failure (opening the daemon log) never reaches the
    /// subscriber, and the later branches need a read-only config dir,
    /// which a root CI ignores.
    #[test]
    fn resolve_parent_log_format_honours_the_configured_format() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_log_format_config(dir.path(), "json");
        {
            let _lock = RUST_LOG_FORMAT_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _guard = RustLogFormatGuard::remove();
            assert_eq!(
                resolve_parent_log_format(&path),
                LogFormat::Json,
                "the parent must honour server.log_format like the daemon child"
            );
        }
        {
            let _lock = RUST_LOG_FORMAT_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _guard = RustLogFormatGuard::set("plain");
            assert_eq!(
                resolve_parent_log_format(&path),
                LogFormat::Plain,
                "RUST_LOG_FORMAT must still win over server.log_format"
            );
        }
    }

    /// A config the parent cannot load must not silently change the parent's
    /// format: `resolve_parent_log_format` falls back to
    /// `LogFormat::from_env()`, and the daemon child reports the real load
    /// error.
    #[test]
    fn unreadable_config_falls_back_to_the_environment_format() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        {
            let _lock = RUST_LOG_FORMAT_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _guard = RustLogFormatGuard::set("json");
            assert_eq!(
                resolve_parent_log_format(&missing),
                LogFormat::Json,
                "an unloadable config must fall back to RUST_LOG_FORMAT"
            );
        }
        {
            let _lock = RUST_LOG_FORMAT_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _guard = RustLogFormatGuard::remove();
            assert_eq!(
                resolve_parent_log_format(&missing),
                LogFormat::Plain,
                "an unloadable config with RUST_LOG_FORMAT unset stays plain"
            );
        }
    }

    fn write_log_format_config(
        dir: &std::path::Path,
        log_format_setting: &str,
    ) -> std::path::PathBuf {
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            format!(
                r#"[server]
bind = "127.0.0.1:0"
request_timeout = "60s"
shutdown_timeout = "1s"
log_level = "info"
log_format = "{log_format_setting}"
hot_reload = false
server_name = "log-format-test"
"#
            ),
        )
        .unwrap();
        path
    }

    /// BUG-25 regression, at the binary: `server.log_format = "json"` in the
    /// config must shape the daemon's own startup logs, and `RUST_LOG_FORMAT`
    /// must still win over it.
    fn first_log_line(log_format_setting: &str, env_format: Option<&str>) -> String {
        let dir = tempfile::tempdir().unwrap();
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            format!(
                r#"[server]
bind = "{addr}"
request_timeout = "60s"
shutdown_timeout = "1s"
log_level = "info"
log_format = "{log_format_setting}"
hot_reload = false
server_name = "log-format-test"
"#
            ),
        )
        .unwrap();

        let mut command = Command::new(env!("CARGO_BIN_EXE_llm-proxy"));
        command
            .args(["serve", "--config"])
            .arg(dir.path().join("config.toml"))
            .env("HOME", dir.path())
            .env_remove("RUST_LOG_FORMAT")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(value) = env_format {
            command.env("RUST_LOG_FORMAT", value);
        }
        let mut child = command.spawn().unwrap();

        // The first subscriber line appears once the server is up.
        let started = std::time::Instant::now();
        let line = loop {
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "server never logged anything"
            );
            if let Some(status) = child.try_wait().unwrap() {
                panic!("server exited early: {status:?}");
            }
            if tcp_stream_probe(addr) {
                break read_first_line(&mut child);
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        if let Err(error) = child.kill() {
            eprintln!("failed to stop the log-format test server: {error}");
        }
        if let Err(error) = child.wait() {
            eprintln!("failed to reap the log-format test server: {error}");
        }
        line
    }

    fn tcp_stream_probe(addr: std::net::SocketAddr) -> bool {
        std::net::TcpStream::connect(addr).is_ok()
    }

    fn read_first_line(child: &mut std::process::Child) -> String {
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("a log line arrives");
        line
    }

    fn looks_like_json(line: &str) -> bool {
        let trimmed = line.trim();
        trimmed.starts_with('{') && trimmed.ends_with('}')
    }

    #[test]
    fn config_json_format_shapes_the_startup_logs() {
        let line = first_log_line("json", None);
        assert!(
            looks_like_json(&line),
            "server.log_format = \"json\" must produce JSON logs, got: {line}"
        );
    }

    #[test]
    fn rust_log_format_wins_over_the_configured_format() {
        let line = first_log_line("json", Some("plain"));
        assert!(
            !looks_like_json(&line),
            "RUST_LOG_FORMAT=plain must override server.log_format = \"json\", got: {line}"
        );
    }

    #[test]
    fn the_default_remains_plain() {
        let line = first_log_line("plain", None);
        assert!(
            !looks_like_json(&line),
            "plain must stay plain, got: {line}"
        );
    }
}

#[cfg(test)]
#[cfg(unix)]
mod hot_reload_signal {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    /// Plan 07 step 11, end to end against the real binary: SIGHUP re-reads
    /// the provider files, and a request after the signal reaches the
    /// provider's new upstream.
    #[tokio::test(flavor = "multi_thread")]
    async fn sighup_swaps_a_changed_providers_upstream() {
        // The blocking HTTP posts below run on this thread; the fake
        // upstreams need the runtime's other workers to answer, hence the
        // multi-thread flavor.
        let before_addr = spawn_upstream("before-reload").await;
        let after_addr = spawn_upstream("after-reload").await;
        let marker = "after-reload";

        let daemon = start_daemon(&before_addr);
        let bind = daemon.addr;

        let post = |body: &str| -> String {
            let mut stream = TcpStream::connect(bind).expect("connect");
            stream
                .set_read_timeout(Some(Duration::from_secs(20)))
                .expect("read timeout");
            let request = format!(
                "POST /providers/live/v1/messages HTTP/1.1\r\nHost: {bind}\r\n\
                 Content-Type: application/json\r\nContent-Length: {length}\r\n\
                 Connection: close\r\n\r\n{body}",
                length = body.len(),
            );
            stream.write_all(request.as_bytes()).expect("write");
            let mut reply = String::new();
            stream.read_to_string(&mut reply).expect("read");
            reply
        };
        let body = r#"{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":8}"#;

        // The startup helper above waited for the listening line; check the
        // pre-reload upstream.
        let reply = post(body);
        assert!(reply.contains("200"), "pre-reload request: {reply:.200}");
        assert!(
            reply.contains("before-reload"),
            "pre-reload marker: {reply:.200}"
        );

        // Point the provider at the other upstream and signal SIGHUP.
        write_live_provider(daemon.dir_path(), &after_addr.to_string());
        let status = Command::new("kill")
            .args(["-HUP", &daemon.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "SIGHUP sent");

        // The swap lands shortly; the next requests see the new upstream.
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let reply = post(body);
            if reply.contains(marker) {
                assert!(
                    reply.contains("200"),
                    "post-reload request served by the new upstream: {reply:.200}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the reloaded provider never answered from its new upstream"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        // `daemon` drops here, stopping the server even if an assertion
        // above panicked.
    }

    /// Why a daemon is not serving.
    enum NotServing {
        /// Another test's daemon bound a port of this one first.
        PortTaken,
        /// What the daemon logged before it exited, or before the wait ran out.
        Failed(String),
    }

    fn stop_child(child: &mut std::process::Child) {
        if let Err(error) = child.kill().and_then(|()| child.wait().map(drop)) {
            eprintln!("failed to stop the reload-e2e server: {error}");
        }
    }

    /// A running daemon for the SIGHUP reload test. Dropping it always
    /// stops a still-running child, so a failed assertion afterwards
    /// cannot leak an orphaned `llm-proxy serve` process.
    struct ReloadDaemon {
        child: std::process::Child,
        _dir: tempfile::TempDir,
        addr: std::net::SocketAddr,
        log: std::path::PathBuf,
    }

    impl ReloadDaemon {
        fn dir_path(&self) -> &std::path::Path {
            self._dir.path()
        }

        /// Waits until the daemon logs that it listens, as tls_listener does.
        fn wait_until_listening(&mut self) -> Result<(), NotServing> {
            let started = Instant::now();
            loop {
                let written = std::fs::read_to_string(&self.log).unwrap_or_default();
                if written.contains("llm-proxy listening") {
                    return Ok(());
                }
                match self.child.try_wait() {
                    Err(error) => {
                        stop_child(&mut self.child);
                        let written = std::fs::read_to_string(&self.log).unwrap_or_default();
                        return Err(NotServing::Failed(format!(
                            "the daemon state cannot be read: {error}; daemon output: {written}"
                        )));
                    }
                    Ok(Some(_)) if written.contains("Address already in use") => {
                        return Err(NotServing::PortTaken);
                    }
                    Ok(Some(status)) => {
                        return Err(NotServing::Failed(format!(
                            "server exited during startup ({status}): {written}"
                        )));
                    }
                    Ok(None) => {}
                }
                if started.elapsed() >= Duration::from_secs(15) {
                    stop_child(&mut self.child);
                    let written = std::fs::read_to_string(&self.log).unwrap_or_default();
                    return Err(NotServing::Failed(format!(
                        "server never logged that it listens: {written}"
                    )));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    impl Drop for ReloadDaemon {
        fn drop(&mut self) {
            // A daemon that already exited, on a port it could not bind,
            // has nothing to stop.
            match self.child.try_wait() {
                Ok(Some(_)) => {}
                Ok(None) => stop_child(&mut self.child),
                Err(error) => {
                    eprintln!(
                        "failed to read the reload-e2e server state while stopping it: {error}"
                    );
                    stop_child(&mut self.child);
                }
            }
        }
    }

    /// Starts the daemon the way tls_listener::start does: the probe port
    /// can be taken by another test's daemon between the probe bind and the
    /// daemon's own bind, so both streams go to a file, an "Address already
    /// in use" exit is retried on a freshly picked port (up to five times),
    /// and any other startup failure panics with the captured daemon output.
    fn start_daemon(before: &std::net::SocketAddr) -> ReloadDaemon {
        const BIND_ATTEMPTS: usize = 5;
        for attempt in 0..BIND_ATTEMPTS {
            let dir = tempfile::tempdir().expect("tempdir");
            let bind = std::net::TcpListener::bind("127.0.0.1:0")
                .expect("probe bind")
                .local_addr()
                .expect("probe addr");
            write_live_provider(dir.path(), &before.to_string());
            write_e2e_config(dir.path(), bind);
            let log = dir.path().join("daemon.log");
            let output = std::fs::File::create(&log).expect("log file");
            let child = Command::new(env!("CARGO_BIN_EXE_llm-proxy"))
                .args(["serve", "--config"])
                .arg(dir.path().join("config.toml"))
                .env("HOME", dir.path())
                .env("NO_PROXY", "127.0.0.1")
                .env("RUST_LOG", "info")
                .env_remove("RUST_LOG_FORMAT")
                .stdout(Stdio::from(output.try_clone().expect("log handle")))
                .stderr(Stdio::from(output))
                .spawn()
                .expect("server starts");
            let mut daemon = ReloadDaemon {
                child,
                _dir: dir,
                addr: bind,
                log,
            };
            let outcome = daemon.wait_until_listening();
            let last = attempt + 1 == BIND_ATTEMPTS;
            match outcome {
                Ok(()) => return daemon,
                Err(NotServing::PortTaken) if !last => {}
                Err(NotServing::PortTaken) => {
                    let output = std::fs::read_to_string(&daemon.log).unwrap_or_default();
                    panic!(
                        "{BIND_ATTEMPTS} ports in a row were taken before the daemon could bind them; daemon output: {output}"
                    )
                }
                Err(NotServing::Failed(message)) => panic!("{message}"),
            }
        }
        panic!("no attempt was made");
    }

    fn write_live_provider(dir: &std::path::Path, endpoint: &str) {
        std::fs::create_dir_all(dir.join("providers")).expect("providers dir");
        std::fs::write(
            dir.join("providers/live.toml"),
            format!(
                r#"[provider]
name = "live"
api_key = "k"
auth_style = "x-api-key"
[provider.adapters.messages]
protocol = "anthropic_messages"
endpoint = "http://{endpoint}/v1/messages"
[provider.routes]
messages = "messages"
"#
            ),
        )
        .expect("provider file");
    }

    fn write_e2e_config(dir: &std::path::Path, bind: std::net::SocketAddr) {
        std::fs::write(
            dir.join("config.toml"),
            format!(
                r#"[server]
bind = "{bind}"
request_timeout = "60s"
shutdown_timeout = "1s"
log_level = "warn"
hot_reload = true
server_name = "reload-e2e"
[auth]
mode = "none"
"#
            ),
        )
        .expect("config");
    }

    async fn spawn_upstream(marker: &'static str) -> std::net::SocketAddr {
        use axum::routing::post;
        let app = axum::Router::new().route(
            "/{*path}",
            post(move || async move {
                let body = format!(
                    r#"{{"id":"msg_1","type":"message","role":"assistant","content":[{{"type":"text","text":"{marker}"}}],"model":"m","stop_reason":"end_turn","stop_sequence":null,"usage":{{"input_tokens":2,"output_tokens":1}}}}"#
                );
                (
                    axum::http::StatusCode::OK,
                    [("content-type", "application/json")],
                    body,
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                eprintln!("reload-e2e upstream stopped: {error}");
            }
        });
        addr
    }
}

/// `[server.tls]` against the real binary: the socket the daemon binds
/// answers TLS with the configured certificate and never plaintext.
#[cfg(test)]
#[cfg(all(unix, feature = "tls"))]
mod tls_listener {
    use std::cell::Cell;
    use std::io;
    use std::net::{SocketAddr, TcpListener};
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::ClientConfig;
    use tokio_rustls::rustls::RootCertStore;
    use tokio_rustls::rustls::crypto::ring::default_provider;
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};

    const WAIT_LIMIT: Duration = Duration::from_secs(15);
    /// How many ports the daemon may find taken by another test's daemon
    /// before the test gives up.
    const BIND_ATTEMPTS: usize = 5;
    const ADMIN_TOKEN: &str = "tls-test-admin-token";

    /// A running daemon with `[server.tls]`, its main address and the
    /// certificate a client may trust for it.
    struct TlsDaemon {
        child: Child,
        addr: SocketAddr,
        cert: CertificateDer<'static>,
        _dir: tempfile::TempDir,
    }

    /// Why a daemon is not serving.
    enum NotServing {
        /// Another test's daemon bound a port of this one first.
        PortTaken,
        /// What the daemon logged before it exited, or before the wait ran
        /// out.
        Failed(String),
    }

    impl TlsDaemon {
        /// Waits until the daemon logs that it listens, and returns that
        /// line.
        fn listening_line(&mut self, log: &Path) -> Result<String, NotServing> {
            let started = Instant::now();
            loop {
                let written = std::fs::read_to_string(log).unwrap_or_default();
                let line = written
                    .lines()
                    .find(|line| line.contains("llm-proxy listening"));
                if let Some(line) = line {
                    return Ok(line.to_owned());
                }
                match self.child.try_wait() {
                    Err(error) => {
                        return Err(NotServing::Failed(format!(
                            "the daemon's state cannot be read: {error}"
                        )));
                    }
                    Ok(Some(_)) if written.contains("Address already in use") => {
                        return Err(NotServing::PortTaken);
                    }
                    Ok(Some(status)) => {
                        return Err(NotServing::Failed(format!(
                            "server exited during startup ({status}): {written}"
                        )));
                    }
                    Ok(None) => {}
                }
                if started.elapsed() >= WAIT_LIMIT {
                    return Err(NotServing::Failed(format!(
                        "server never logged that it listens: {written}"
                    )));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    impl Drop for TlsDaemon {
        fn drop(&mut self) {
            // A daemon that already exited, on a port it could not bind,
            // has nothing to stop.
            if self.child.try_wait().expect("child state").is_some() {
                return;
            }
            if let Err(error) = self.child.kill().and_then(|()| self.child.wait().map(drop)) {
                eprintln!("failed to stop the TLS test server: {error}");
            }
        }
    }

    /// Starts the daemon with `[server.tls]` over a self-signed certificate
    /// and `extra` after it in the config, on the port `port` names, and
    /// returns once it logs that it listens. A port another test's daemon
    /// bound first is retried on a new one.
    fn start(port: impl Fn() -> SocketAddr, extra: &str) -> TlsDaemon {
        for attempt in 0..BIND_ATTEMPTS {
            let bind = port();
            let dir = tempfile::tempdir().expect("tempdir");
            let key = rcgen::KeyPair::generate().expect("key pair");
            let cert =
                rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                    .expect("certificate parameters")
                    .self_signed(&key)
                    .expect("certificate");
            let cert_path = dir.path().join("cert.pem");
            let key_path = dir.path().join("key.pem");
            std::fs::write(&cert_path, cert.pem()).expect("certificate file");
            std::fs::write(&key_path, key.serialize_pem()).expect("key file");
            let config = dir.path().join("config.toml");
            std::fs::write(
                &config,
                format!(
                    r#"[server]
bind = "{bind}"
request_timeout = "60s"
shutdown_timeout = "1s"
log_level = "warn"
hot_reload = false
server_name = "tls-test"

[server.tls]
cert = "{}"
key = "{}"

{extra}"#,
                    cert_path.display(),
                    key_path.display(),
                ),
            )
            .expect("config file");

            // Both streams go to one file: the listening line is the
            // readiness signal, and the rest says why a daemon that never
            // listens exited.
            let log = dir.path().join("daemon.log");
            let output = std::fs::File::create(&log).expect("log file");
            let child = Command::new(env!("CARGO_BIN_EXE_llm-proxy"))
                .args(["serve", "--config"])
                .arg(&config)
                .env("HOME", dir.path())
                .env("NO_PROXY", "127.0.0.1")
                .env("RUST_LOG", "info")
                .env_remove("RUST_LOG_FORMAT")
                .stdout(Stdio::from(output.try_clone().expect("log handle")))
                .stderr(Stdio::from(output))
                .spawn()
                .expect("server starts");
            let mut daemon = TlsDaemon {
                child,
                addr: bind,
                cert: cert.der().clone(),
                _dir: dir,
            };
            let last = attempt + 1 == BIND_ATTEMPTS;
            match daemon.listening_line(&log) {
                Ok(line) => {
                    assert!(
                        line.contains("tls=true"),
                        "the listening line names TLS: {line}"
                    );
                    return daemon;
                }
                Err(NotServing::PortTaken) if !last => {}
                Err(NotServing::PortTaken) => panic!(
                    "{BIND_ATTEMPTS} ports in a row were taken before the daemon could bind them"
                ),
                Err(NotServing::Failed(log)) => panic!("{log}"),
            }
        }
        panic!("no attempt was made");
    }

    /// A free loopback port for `bind`.
    fn any_port() -> SocketAddr {
        let probe = TcpListener::bind("127.0.0.1:0").expect("probe bind");
        probe.local_addr().expect("probe address")
    }

    /// Two consecutive free loopback ports, for `bind` and the admin
    /// listener the daemon derives from it.
    fn consecutive_ports() -> (SocketAddr, SocketAddr) {
        for _ in 0..64 {
            let main = TcpListener::bind("127.0.0.1:0").expect("probe bind");
            let port = main.local_addr().expect("probe address").port();
            if let Some(next) = port.checked_add(1) {
                if let Ok(admin) = TcpListener::bind(("127.0.0.1", next)) {
                    let admin = admin.local_addr().expect("probe address");
                    return (main.local_addr().expect("probe address"), admin);
                }
            }
        }
        panic!("no two consecutive loopback ports were free");
    }

    /// A TLS client configuration that trusts `roots` and nothing else.
    fn trusting(roots: Vec<CertificateDer<'static>>) -> Arc<ClientConfig> {
        let mut store = RootCertStore::empty();
        for der in roots {
            store.add(der).expect("trust anchor");
        }
        Arc::new(
            ClientConfig::builder_with_provider(Arc::new(default_provider()))
                .with_safe_default_protocol_versions()
                .expect("protocol versions")
                .with_root_certificates(store)
                .with_no_client_auth(),
        )
    }

    /// `GET target` over TLS on a fresh connection to `addr`, with the
    /// bearer `token` when there is one. `Err` when the handshake fails.
    async fn https_get(
        addr: SocketAddr,
        client: &Arc<ClientConfig>,
        target: &str,
        token: Option<&str>,
    ) -> io::Result<String> {
        let tcp = TcpStream::connect(addr).await?;
        let server = ServerName::try_from("localhost").expect("a server name");
        let mut tls = TlsConnector::from(Arc::clone(client))
            .connect(server, tcp)
            .await?;
        let authorization = token.map_or(String::new(), |token| {
            format!("Authorization: Bearer {token}\r\n")
        });
        let request = format!(
            "GET {target} HTTP/1.1\r\nHost: {addr}\r\n{authorization}Connection: close\r\n\r\n"
        );
        tls.write_all(request.as_bytes()).await?;
        let mut reply = String::new();
        match tls.read_to_string(&mut reply).await {
            // The daemon closes the connection after its answer without a
            // close_notify alert.
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
            other => {
                other?;
            }
        }
        Ok(reply)
    }

    #[tokio::test]
    async fn health_answers_a_client_trusting_the_certificate_and_no_other() {
        let daemon = start(any_port, "");

        let client = trusting(vec![daemon.cert.clone()]);
        let reply = https_get(daemon.addr, &client, "/health", None)
            .await
            .expect("a client trusting the certificate completes the handshake");
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        assert!(reply.contains(r#""status":"ok""#), "{reply}");

        let refused = https_get(daemon.addr, &trusting(Vec::new()), "/health", None).await;
        assert!(
            refused.is_err(),
            "a client trusting nothing must not complete the handshake: {refused:?}"
        );
    }

    #[tokio::test]
    async fn a_plaintext_request_on_the_tls_listener_gets_no_http_answer() {
        let daemon = start(any_port, "");

        let mut plain = TcpStream::connect(daemon.addr).await.expect("TCP connect");
        plain
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("plaintext request");
        let mut bytes = Vec::new();
        tokio::time::timeout(WAIT_LIMIT, plain.read_to_end(&mut bytes))
            .await
            .expect("the daemon closes a connection that sends no ClientHello")
            .expect("read to end");
        assert!(
            !bytes.windows(5).any(|window| window == b"HTTP/"),
            "a plaintext request is refused, never answered: {}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn the_dedicated_admin_listener_answers_usage_over_tls_behind_the_token() {
        let ledger = tempfile::tempdir().expect("tempdir");
        let extra = format!(
            "[auth.admin]\ntoken = \"{ADMIN_TOKEN}\"\n\n[storage]\npath = \"{}\"\n",
            ledger.path().join("usage.db").display()
        );
        let admin_port = Cell::new(None);
        let daemon = start(
            || {
                let (main, admin) = consecutive_ports();
                admin_port.set(Some(admin));
                main
            },
            &extra,
        );
        let admin = admin_port.get().expect("the admin listener's address");

        let client = trusting(vec![daemon.cert.clone()]);
        let refused = https_get(admin, &client, "/usage/keys", None)
            .await
            .expect("the admin listener answers TLS");
        assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");
        let allowed = https_get(admin, &client, "/usage/keys", Some(ADMIN_TOKEN))
            .await
            .expect("the admin listener answers TLS");
        assert!(allowed.starts_with("HTTP/1.1 200"), "{allowed}");
    }
}

/// `[server.tls]` that this binary cannot serve stops the daemon before it
/// claims a PID file or binds anything.
#[cfg(test)]
#[cfg(unix)]
mod tls_startup {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const WAIT_LIMIT: Duration = Duration::from_secs(15);

    #[test]
    fn a_tls_section_the_daemon_cannot_serve_stops_startup_naming_the_cause() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cert = dir.path().join("absent-cert.pem");
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            format!(
                "[server]\nbind = \"127.0.0.1:3456\"\nrequest_timeout = \"60s\"\n\
                 log_level = \"warn\"\nhot_reload = false\nserver_name = \"tls-refusal\"\n\n\
                 [server.tls]\ncert = \"{}\"\nkey = \"{}\"\n",
                cert.display(),
                dir.path().join("absent-key.pem").display()
            ),
        )
        .expect("config file");
        let mut child = Command::new(env!("CARGO_BIN_EXE_llm-proxy"))
            .args(["serve", "--config"])
            .arg(&config)
            .env("HOME", dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the daemon starts");
        let started = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().expect("child state") {
                break status;
            }
            if started.elapsed() >= WAIT_LIMIT {
                if let Err(error) = child.kill().and_then(|()| child.wait().map(drop)) {
                    eprintln!("failed to stop the daemon that should not have started: {error}");
                }
                panic!("the daemon kept running with a [server.tls] it cannot serve");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(
            !status.success(),
            "a daemon that cannot serve [server.tls] must not start"
        );
        let stderr = String::from_utf8_lossy(
            &child
                .wait_with_output()
                .expect("the daemon's output")
                .stderr,
        )
        .into_owned();
        // Without the feature the section is refused by name, with it the
        // certificate that is not there is.
        #[cfg(not(feature = "tls"))]
        assert!(
            stderr.contains("[server.tls]") && stderr.contains("--features tls"),
            "the refusal names the section and the feature: {stderr}"
        );
        #[cfg(feature = "tls")]
        assert!(
            stderr.contains(&cert.display().to_string()),
            "the refusal names the certificate file: {stderr}"
        );
        assert!(
            !dir.path().join(".config/llm-proxy/llm-proxy.pid").exists(),
            "no PID file is claimed before [server.tls] is checked: {stderr}"
        );
    }
}
