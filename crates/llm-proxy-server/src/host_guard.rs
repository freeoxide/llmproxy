//! Host and Origin validation under anonymous auth (backlog 11, CWE-346).
//!
//! `mode = "none"` is only permitted on a loopback bind, which stops remote
//! callers and nothing else. A web page reaches a loopback port two ways: by
//! rebinding a hostname it controls to a loopback address, or by a
//! cross-origin request that never meets a CORS preflight (a "simple" POST
//! with a `text/plain` body is enough to make the proxy spend upstream
//! tokens).
//!
//! Three signals, one gate:
//!
//! - **`Host` must name this listener** (a loopback spelling or `localhost`)
//!   — from the `Host` header and from the URI authority when both are
//!   present (either foreign, or the two disagreeing on the parsed host or
//!   effective port, fails), or, under HTTP/2 where there is no `Host`
//!   header, from the `:authority` the URI carries. A value that is not
//!   valid UTF-8 and a malformed authority fail closed, as does a missing
//!   host on HTTP/2 and HTTP/3 requests and on browser requests carrying
//!   `Sec-Fetch-Site`. The one exception: a plain HTTP/1.1 request with
//!   no `Host`, no authority and no `Sec-Fetch-Site` is not refused here
//!   (in-process embedding and captured SDK traffic build such origin-form
//!   requests; see `missing_host_must_be_refused`). This is what refuses a rebound
//!   name: after rebind, the page's own origin *is* the attacker's
//!   hostname, so `Sec-Fetch-Site` reads `same-origin` and
//!   nothing but the host betrays it.
//! - **`Origin` must name this proxy or an operator-listed origin** — but
//!   only on requests that carry Fetch Metadata (`Sec-Fetch-*`). Browsers
//!   attach Fetch Metadata to every scripted request; some non-browser
//!   clients (captured Claude Code traffic among them) attach an `Origin`
//!   header with no browser markers at all, and refusing those would break
//!   real clients. The browser is the threat, so the browser is what the
//!   check discriminates on.
//! - **`Sec-Fetch-Site` must be `same-origin` or `none`** on a request that
//!   carries no `Origin` at all: `same-site` (another loopback port's dev
//!   server) and `cross-site` are another site's script. When an `Origin` is
//!   present it decides alone — a fetch from an operator-listed origin is
//!   legitimately `cross-site`.
//!
//! The gate is installed only under [`llm_proxy_core::AuthMode::None`]: with
//! client keys enforced, a browser page has no credential to present, so
//! rebinding buys it a 401.

use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, Version, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::state::AppState;
use llm_proxy_core::AuthMode;

/// The port this listener serves on is part of every derived origin, so a
/// page served from a *different* loopback port (a dev server on
/// `localhost:3000`) is still foreign: same-site is not same-origin.
#[derive(Debug, Clone)]
pub(crate) struct HostOriginPolicy {
    port: u16,
    allowed_origins: Vec<String>,
    /// `[server.tls]` is configured: this listener's own origin is the
    /// `https://` spelling, never the plain-HTTP one.
    tls: bool,
}

impl HostOriginPolicy {
    /// Derive the policy from the app config: the listener port plus the
    /// operator's CORS origin list, normalized once.
    #[must_use]
    pub(crate) fn from_config(config: &llm_proxy_core::AppConfig) -> Self {
        let allowed_origins = config
            .server
            .allowed_origins
            .iter()
            .flatten()
            .filter_map(|origin| normalize_origin(origin))
            .collect();
        Self {
            port: config.server.bind.port(),
            allowed_origins,
            tls: config.server.tls.is_some(),
        }
    }
}

/// Normalizes an origin string to `scheme://host:port` with the scheme's
/// default port made explicit and IPv6 hosts bracketed. `None` when the value
/// is not an absolute `http(s)://host[:port]` origin.
fn normalize_origin(raw: &str) -> Option<String> {
    let lowered = raw.trim().trim_end_matches('/').to_ascii_lowercase();
    let (scheme, rest) = lowered.split_once("://")?;
    if !matches!(scheme, "http" | "https") {
        return None;
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let authority = authority.rsplit_once('@').map_or(authority, |(_, a)| a);
    if authority.is_empty() {
        return None;
    }
    let (host, port) = split_host_port(authority)?;
    let default_port = if scheme == "https" { 443u16 } else { 80u16 };
    let port = port.unwrap_or(default_port);
    let bracketed = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    Some(format!("{scheme}://{bracketed}:{port}"))
}

/// Splits `host[:port]` with IPv6 bracket handling. A bare bracketed IPv6
/// literal has no port (an unbracketed port would be ambiguous). Anything
/// after `]` other than `:<valid port>`, userinfo, an empty host, and a
/// malformed or out-of-range port are all refused (`None`) rather than
/// read as the literal before them: `[::1].evil.com` is not `::1`.
fn split_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    if let Some(inner) = authority.strip_prefix('[') {
        let (host, rest) = inner.split_once(']')?;
        if host.is_empty() || host.contains('[') || host.contains(']') {
            return None;
        }
        if rest.is_empty() {
            return Some((host, None));
        }
        let port = parse_port(rest.strip_prefix(':')?)?;
        return Some((host, Some(port)));
    }
    if authority.contains('[') || authority.contains(']') {
        return None;
    }
    match authority.rsplit_once(':') {
        Some((host, port)) => {
            if host.is_empty() || host.contains(':') {
                return None;
            }
            Some((host, Some(parse_port(port)?)))
        }
        None => Some((authority, None)),
    }
}

/// A port is decimal digits parsing as a `u16`; nothing else (a trailing
/// `.evil.com`, a second `:9090`, an empty value) is a port.
fn parse_port(raw: &str) -> Option<u16> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u16>().ok()
}

/// A `Host` value names this proxy when its bare host is a loopback address
/// or `localhost`. DNS rebinding needs a hostname to rebind, so admitting
/// loopback spellings costs nothing the gate was built to stop; a client
/// reaching the proxy through an SSH tunnel should use its address, not a
/// tunnel hostname. Parses such a value to its normalized host (`localhost`
/// lowercased, a loopback IP in canonical form) and explicit port; `None`
/// when the value is malformed or foreign.
fn parse_allowed_host(value: &str) -> Option<(String, Option<u16>)> {
    let (host, port) = split_host_port(value.trim())?;
    if host.eq_ignore_ascii_case("localhost") {
        return Some(("localhost".to_owned(), port));
    }
    let ip: std::net::IpAddr = host.parse().ok()?;
    if ip.is_loopback() {
        return Some((ip.to_string(), port));
    }
    None
}

/// Parses an allowed host value to its normalized host and effective port:
/// the explicit port, or `default_port` when the value carries none (a bare
/// `Host: localhost` has the listener scheme's default port, so it agrees
/// with `:authority: localhost:80` on a plain-HTTP listener).
fn parse_allowed_host_with_effective_port(value: &str, default_port: u16) -> Option<(String, u16)> {
    let (host, port) = parse_allowed_host(value)?;
    Some((host, port.unwrap_or(default_port)))
}

/// The default port a bare host value is read with: the URI scheme's when
/// the request carries one, otherwise this listener's (TLS, or plain HTTP).
fn scheme_default_port(req: &Request, policy: &HostOriginPolicy) -> u16 {
    match req.uri().scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("https") => 443,
        Some(scheme) if scheme.eq_ignore_ascii_case("http") => 80,
        _ if policy.tls => 443,
        _ => 80,
    }
}

/// Whether a browser-supplied `Origin` names this proxy or an operator-listed
/// origin.
fn origin_is_allowed(origin: &str, policy: &HostOriginPolicy) -> bool {
    let Some(candidate) = normalize_origin(origin) else {
        return false;
    };
    if policy.allowed_origins.contains(&candidate) {
        return true;
    }
    let scheme = if policy.tls { "https" } else { "http" };
    for host in ["127.0.0.1", "localhost", "[::1]", "::1"] {
        if candidate == format!("{scheme}://{host}:{}", policy.port) {
            return true;
        }
    }
    false
}

/// `Sec-Fetch-Site` values a browser may send here: `same-origin` is this
/// proxy's own page, `none` is a user-initiated navigation. Everything else
/// (`same-site`, `cross-site`) is another site's script.
fn sec_fetch_site_is_allowed(site: &str) -> bool {
    matches!(site, "same-origin" | "none")
}

/// Whether the request carries Fetch Metadata, which every scripted browser
/// request does and no captured non-browser client does. `Origin` is judged
/// only when this is true: a CLI may send an `Origin` header of its own with
/// no browser markers, and refusing it would break real clients.
fn request_carries_fetch_metadata(headers: &axum::http::HeaderMap) -> bool {
    ["sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest"]
        .iter()
        .any(|name| headers.contains_key(*name))
}
/// A header value rendered for a refusal message and the log line. A
/// non-UTF-8 value is shown lossily; it is never trusted as text.
fn header_lossy(value: &HeaderValue) -> String {
    String::from_utf8_lossy(value.as_bytes()).into_owned()
}

/// Whether a request with no host information at all must fail closed:
/// an HTTP/2 (or HTTP/3) request, whose authority has nowhere else to
/// live, and a request carrying `Sec-Fetch-Site`, which browsers attach
/// to scripted requests (a browser always sends its host there, so its
/// absence beside Fetch Metadata means it was stripped). A plain
/// HTTP/1.1 request with neither is left to the transport and to
/// in-process embedding; refusing it here would refuse every caller
/// that builds origin-form requests, captured SDK traffic included
/// (which sends `sec-fetch-mode` alone and must reach the engine).
fn missing_host_must_be_refused(req: &Request) -> bool {
    matches!(req.version(), Version::HTTP_2 | Version::HTTP_3)
        || req.headers().contains_key("sec-fetch-site")
}

/// The host check: the `Host` header and the URI authority (HTTP/2
/// carries its authority only there) are each judged, and when both are
/// present they must also agree on the parsed host and effective port.
/// Returns the refused header name and value on refusal: a foreign or
/// malformed value, a non-UTF-8 `Host`, a disagreeing pair, and a missing
/// host where `missing_host_must_be_refused` says so all fail closed.
fn host_and_authority_refusal(
    req: &Request,
    policy: &HostOriginPolicy,
) -> Option<(&'static str, String)> {
    let default_port = scheme_default_port(req, policy);
    let mut parsed_host: Option<(String, u16)> = None;
    let mut host_raw: Option<&str> = None;
    if let Some(host) = req.headers().get(header::HOST) {
        match host.to_str() {
            Ok(value) => match parse_allowed_host_with_effective_port(value, default_port) {
                Some(parsed) => {
                    parsed_host = Some(parsed);
                    host_raw = Some(value);
                }
                None => return Some(("Host", value.to_owned())),
            },
            Err(_) => return Some(("Host", header_lossy(host))),
        }
    }
    let mut parsed_authority: Option<(String, u16)> = None;
    let mut authority_raw: Option<&str> = None;
    match req.uri().authority() {
        Some(authority) => {
            match parse_allowed_host_with_effective_port(authority.as_str(), default_port) {
                Some(parsed) => {
                    parsed_authority = Some(parsed);
                    authority_raw = Some(authority.as_str());
                }
                None => return Some(("Host", authority.as_str().to_owned())),
            }
        }
        None if parsed_host.is_none() && missing_host_must_be_refused(req) => {
            return Some(("Host", "<missing>".to_owned()));
        }
        None => {}
    }
    if let (Some(host_parsed), Some(authority_parsed), Some(host), Some(authority)) =
        (parsed_host, parsed_authority, host_raw, authority_raw)
        && host_parsed != authority_parsed
    {
        return Some(("Host", format!("{host} with :authority {authority}")));
    }
    None
}

/// The middleware. Installs nothing under client-keys auth; see the module
/// docs. A request whose only foreign marker is an `Origin` header with no
/// Fetch Metadata is admitted on purpose (captured CLI traffic sends one);
/// `a_non_browser_request_with_an_origin_header_passes` pins that admission.
pub(crate) async fn enforce_host_origin(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let config = state.app_config();
    if config.auth.mode != AuthMode::None {
        return next.run(req).await;
    }
    let policy = HostOriginPolicy::from_config(config);

    let refusal = |which: &str, value: &str, fix: &str| {
        tracing::warn!(
            header = which,
            %value,
            "refusing request from a foreign source under anonymous auth (DNS-rebinding defense)"
        );
        (
            StatusCode::FORBIDDEN,
            axum::Json(json!({
                "error": {
                    "type": "forbidden_request_source",
                    "message": format!(
                        "refused: the {which} header does not name this proxy ({value}). {fix}"
                    ),
                }
            })),
        )
            .into_response()
    };

    const HOST_FIX: &str = "Anonymous auth serves loopback callers only; use a loopback \
         address or \"localhost\" as the host, not a rebound or tunneled hostname.";
    if let Some((which, value)) = host_and_authority_refusal(&req, &policy) {
        return refusal(which, &value, HOST_FIX);
    }
    // A browser request: an allowed Origin is admitted whatever Fetch
    // Metadata says (a fetch from an operator-listed origin is legitimately
    // `cross-site`), a foreign one is refused. With no Origin at all, Fetch
    // Metadata must describe this proxy's own page or a user navigation. A
    // request with no Fetch Metadata at all may still carry an Origin (some
    // CLI clients do); the Host check above already pinned it to this
    // listener's address.
    if request_carries_fetch_metadata(req.headers()) {
        // An Origin that is present but not valid UTF-8 is present but not
        // allowed, never absent: it must not fall through to the
        // Sec-Fetch-Site check below as if no Origin had been sent.
        match req.headers().get(header::ORIGIN) {
            Some(origin) => {
                let allowed = origin
                    .to_str()
                    .is_ok_and(|value| origin_is_allowed(value, &policy));
                if !allowed {
                    return refusal(
                        "Origin",
                        &header_lossy(origin),
                        "Cross-origin browser requests are not permitted; list the origin in \
                         server.allowed_origins if it is yours.",
                    );
                }
            }
            None => {
                if let Some(site) = req.headers().get("sec-fetch-site") {
                    let allowed = site.to_str().is_ok_and(sec_fetch_site_is_allowed);
                    if !allowed {
                        return refusal(
                            "Sec-Fetch-Site",
                            &header_lossy(site),
                            "Requests scripted by another site are not permitted; call the proxy \
                             from a non-browser client or its own origin.",
                        );
                    }
                }
            }
        }
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host_is_allowed(host_header: &str) -> bool {
        parse_allowed_host(host_header).is_some()
    }

    fn policy(port: u16, allowed: &[&str]) -> HostOriginPolicy {
        HostOriginPolicy {
            port,
            allowed_origins: allowed
                .iter()
                .filter_map(|origin| normalize_origin(origin))
                .collect(),
            tls: false,
        }
    }

    #[test]
    fn loopback_hosts_are_allowed_including_all_spellings() {
        for host in [
            "127.0.0.1:8787",
            "127.0.0.5:8787",
            "localhost:8787",
            "LOCALHOST:8787",
            "[::1]:8787",
            "127.0.0.1",
        ] {
            assert!(host_is_allowed(host), "Host {host:?} must be allowed");
        }
    }

    #[test]
    fn rebound_and_foreign_hosts_are_refused() {
        for host in [
            "rebind.attacker.example:8787",
            "attacker.example",
            "10.0.0.5:8787",
            "192.168.1.9:8787",
            "[fd00::1]:8787",
            "",
        ] {
            assert!(
                !host_is_allowed(host),
                "Host {host:?} must be refused (a rebound name reaches here as the attacker's hostname)"
            );
        }
    }

    #[test]
    fn malformed_bracketed_userinfo_and_trailing_dot_hosts_are_refused() {
        // Anything after `]` other than `:<valid port>`, userinfo in a Host
        // value, a trailing-dot spelling, and a malformed or missing port
        // must not collapse to the loopback literal before it.
        for host in [
            "[::1].evil.com",
            "[::1]:8080.evil.com",
            "[::1]:",
            "[::1]:abc",
            "[::1]:99999",
            "[::1]evil",
            "[::1]:8080:9090",
            "localhost@evil.com",
            "user@localhost:8787",
            "localhost.",
            "127.0.0.1.",
            "localhost:",
            "localhost:abc",
            "localhost:99999",
            "localhost:8080:9090",
            ":8787",
            "::1",
        ] {
            assert!(
                !host_is_allowed(host),
                "Host {host:?} is malformed or foreign and must be refused"
            );
        }
        // The well-formed spellings beside the malformed ones still pass.
        for host in ["[::1]", "[::1]:8787", "localhost", "127.0.0.1"] {
            assert!(host_is_allowed(host), "Host {host:?} must be allowed");
        }
    }

    #[test]
    fn origins_naming_this_listener_are_allowed() {
        let policy = policy(8787, &[]);
        for origin in [
            "http://127.0.0.1:8787",
            "http://localhost:8787",
            "http://[::1]:8787",
            "HTTP://LOCALHOST:8787/",
            "http://localhost:8787/some/path",
        ] {
            assert!(
                origin_is_allowed(origin, &policy),
                "Origin {origin:?} names this listener and must be allowed"
            );
        }
    }

    #[test]
    fn foreign_origins_are_refused_even_on_other_loopback_ports() {
        let policy = policy(8787, &[]);
        for origin in [
            "http://localhost:3000",
            "https://app.attacker.example",
            "http://rebind.attacker.example:8787",
            "http://[::1].evil.com:8787",
            "null",
            "",
        ] {
            assert!(
                !origin_is_allowed(origin, &policy),
                "Origin {origin:?} must be refused: a page on another origin must not drive the proxy"
            );
        }
    }

    #[test]
    fn operator_listed_origins_are_allowed_including_non_loopback() {
        let policy = policy(8787, &["https://app.mycompany.example"]);
        assert!(origin_is_allowed("https://app.mycompany.example", &policy));
        // Default ports normalize, so a browser omitting :443 still matches.
        assert!(origin_is_allowed(
            "https://app.mycompany.example:443",
            &policy
        ));
        assert!(!origin_is_allowed("https://other.example", &policy));
    }

    #[test]
    fn https_same_origin_requires_tls_and_http_requires_its_absence() {
        let plain = policy(8787, &[]);
        assert!(origin_is_allowed("http://localhost:8787", &plain));
        assert!(
            !origin_is_allowed("https://localhost:8787", &plain),
            "an https origin is foreign to a plain-HTTP listener"
        );
        let mut tls = policy(8787, &[]);
        tls.tls = true;
        assert!(origin_is_allowed("https://localhost:8787", &tls));
        assert!(origin_is_allowed("https://127.0.0.1:8787", &tls));
        assert!(
            !origin_is_allowed("http://localhost:8787", &tls),
            "a TLS listener's own origin is the https spelling"
        );
    }

    #[test]
    fn fetch_metadata_allows_only_same_origin_and_user_navigation() {
        assert!(sec_fetch_site_is_allowed("same-origin"));
        assert!(sec_fetch_site_is_allowed("none"));
        assert!(!sec_fetch_site_is_allowed("same-site"));
        assert!(!sec_fetch_site_is_allowed("cross-site"));
    }

    #[test]
    fn origin_normalization_rules() {
        assert_eq!(
            normalize_origin("https://Example.COM"),
            Some("https://example.com:443".to_owned())
        );
        assert_eq!(
            normalize_origin("http://127.0.0.1:80"),
            Some("http://127.0.0.1:80".to_owned())
        );
        assert_eq!(
            normalize_origin("http://user:pass@localhost:9000/x"),
            Some("http://localhost:9000".to_owned())
        );
        assert_eq!(normalize_origin("ftp://localhost:9000"), None);
        assert_eq!(normalize_origin("localhost:9000"), None);
        assert_eq!(normalize_origin("http://"), None);
    }
}
