//! Protocol-neutral HTTP transport: sends prepared bytes to a prepared URL
//! with prepared auth headers, knowing nothing about providers or protocols.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use futures::TryStreamExt;
use llm_proxy_adapters::{AuthHeaders, ProviderError, ProxyRequest};
use llm_proxy_core::AuthStyle;
use secrecy::ExposeSecret;
use tokio::time::Sleep;

pub(crate) const MAX_UPSTREAM_ERROR_BODY_BYTES: usize = 2048;

/// Default per-chunk idle read timeout for streaming responses; a stream
/// silent for longer than this is a dead or wedged upstream.
pub const DEFAULT_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Default TCP/TLS connect deadline for upstream requests.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default cap on a non-streaming upstream response body (`send` and
/// `send_raw` success paths), in bytes: 64 MiB. A body that crosses the cap
/// fails without being buffered whole.
pub const DEFAULT_MAX_RESPONSE_BODY_BYTES: usize = llm_proxy_core::DEFAULT_MAX_RESPONSE_BODY_BYTES;

/// Protocol-neutral HTTP client for upstream LLM providers, owning a
/// connection-pooled [`reqwest::Client`].
#[derive(Clone)]
#[must_use = "ProxyClient does nothing until send/send_stream is called"]
pub struct ProxyClient {
    http: reqwest::Client,
    stream_idle_timeout: Duration,
    upstream_headers_timeout: Duration,
    connect_timeout: Duration,
    max_response_body_bytes: usize,
}

impl fmt::Debug for ProxyClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyClient")
            .field("http", &"<reqwest::Client>")
            .field("stream_idle_timeout", &self.stream_idle_timeout)
            .field("upstream_headers_timeout", &self.upstream_headers_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("max_response_body_bytes", &self.max_response_body_bytes)
            .finish()
    }
}

impl ProxyClient {
    /// Creates a transport client with the default phases
    /// ([`llm_proxy_core::UpstreamTimeoutsConfig::default()`]: connect 10s,
    /// first-byte 60s, idle 60s), returning an error if the HTTP client
    /// cannot be built (custom TLS backends, proxy environment validation).
    pub fn try_new() -> Result<Self, ProviderError> {
        Self::try_with_timeouts(&llm_proxy_core::UpstreamTimeoutsConfig::default())
    }

    /// Creates a client routed through a forward proxy with the same pool and
    /// timeouts as [`Self::try_new`]; `proxy_url` must be socks5h/socks5/http(s) with a host.
    pub fn try_with_egress_proxy(proxy_url: &str) -> Result<Self, ProviderError> {
        Self::try_with_egress_proxy_and_timeouts(
            proxy_url,
            &llm_proxy_core::UpstreamTimeoutsConfig::default(),
        )
    }

    /// Creates a client routed through a forward proxy with phase-shaped
    /// timeouts (backlog 8, BUG-14).
    pub fn try_with_egress_proxy_and_timeouts(
        proxy_url: &str,
        timeouts: &llm_proxy_core::UpstreamTimeoutsConfig,
    ) -> Result<Self, ProviderError> {
        validate_egress_proxy_url(proxy_url)?;
        let proxy = reqwest::Proxy::all(proxy_url).map_err(provider_error_from_reqwest)?;
        let http = pooled_http_builder(timeouts.connect)
            .proxy(proxy)
            .build()
            .map_err(provider_error_from_reqwest)?;

        Ok(Self {
            http,
            stream_idle_timeout: timeouts.idle,
            upstream_headers_timeout: timeouts.first_byte,
            connect_timeout: timeouts.connect,
            max_response_body_bytes: DEFAULT_MAX_RESPONSE_BODY_BYTES,
        })
    }

    /// Override the per-chunk idle read timeout; the default is
    /// [`DEFAULT_STREAM_IDLE_TIMEOUT`]. It bounds the gap between chunks
    /// of a streaming response, the gap between chunks of a non-streaming
    /// success body (`send` / `send_raw`), and, as the shorter of the
    /// idle/headers pair, each chunk wait of an error-body read. It does
    /// not bound a whole body: the response-body cap bounds its size and
    /// the headers deadline bounds the whole error-body read.
    pub fn with_stream_idle_timeout(mut self, idle: Duration) -> Self {
        self.stream_idle_timeout = idle;
        self
    }

    /// Override the time-to-first-byte deadline for upstream requests; the
    /// default is the `first_byte` phase of
    /// [`llm_proxy_core::UpstreamTimeoutsConfig::default()`]. It bounds
    /// waiting for response headers, the whole read of an error body
    /// however many chunks it arrives in, and, as the shorter of the
    /// idle/headers pair, each error-body chunk wait. It does not cap a
    /// success body by size (see `with_max_response_body_bytes`) or bound
    /// a streaming body in total.
    pub fn with_upstream_headers_timeout(mut self, deadline: Duration) -> Self {
        self.upstream_headers_timeout = deadline;
        self
    }

    /// Override the TCP/TLS connect deadline for upstream requests; the
    /// default is [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn with_connect_timeout(mut self, connect: Duration) -> Self {
        self.connect_timeout = connect;
        self
    }

    /// Override the cap on a non-streaming upstream response body
    /// ([`Self::send`] and [`Self::send_raw`] success paths); the default is
    /// [`DEFAULT_MAX_RESPONSE_BODY_BYTES`] (64 MiB). The body is read
    /// incrementally and the read stops the moment the cap is crossed.
    /// `0` means unlimited. Streaming responses ([`Self::send_stream`]) are
    /// not capped by this option.
    pub fn with_max_response_body_bytes(mut self, max: usize) -> Self {
        self.max_response_body_bytes = max;
        self
    }

    /// How long one chunk of an error body may take to arrive: the shorter
    /// of the idle and headers deadlines. The whole read is bounded
    /// separately by error_body_total_timeout, so an upstream trickling
    /// chunks just inside this per-chunk budget still cannot stall
    /// failover past the headers deadline however many chunks it sends
    /// (up to the byte cap).
    fn error_body_chunk_timeout(&self) -> Duration {
        self.stream_idle_timeout.min(self.upstream_headers_timeout)
    }

    /// Total deadline for reading a whole error body, however many chunks
    /// it arrives in: the upstream headers (first-byte) deadline. Hitting
    /// it returns the partial prefix read so far.
    fn error_body_total_timeout(&self) -> Duration {
        self.upstream_headers_timeout
    }

    /// Build a client with phase-shaped timeouts (backlog 8, BUG-14): the
    /// connect deadline goes to the pool builder (reqwest freezes it at
    /// client construction), first-byte and idle are per-request deadlines.
    ///
    /// # Errors
    ///
    /// [`ProviderError`] when the HTTP client cannot be constructed.
    pub fn try_with_timeouts(
        timeouts: &llm_proxy_core::UpstreamTimeoutsConfig,
    ) -> Result<Self, ProviderError> {
        let http = pooled_http_builder(timeouts.connect)
            .build()
            .map_err(provider_error_from_reqwest)?;
        Ok(Self {
            http,
            stream_idle_timeout: timeouts.idle,
            upstream_headers_timeout: timeouts.first_byte,
            connect_timeout: timeouts.connect,
            max_response_body_bytes: DEFAULT_MAX_RESPONSE_BODY_BYTES,
        })
    }

    fn build_request(
        &self,
        method: reqwest::Method,
        req: &ProxyRequest,
        accept_event_stream: bool,
        default_json_content_type: bool,
    ) -> reqwest::RequestBuilder {
        // The JSON default applies only when the caller did not pick a
        // content type: family handlers (plan 09 step 7) forward audio
        // and file bodies with the client's own multipart or binary type.
        // Header maps here are plain `HashMap`s keyed by whatever case the
        // config or client used, and HTTP field names are case-insensitive,
        // so the lookup must not be an exact-case `get`.
        let caller_content_type = header_value_case_insensitive(&req.extra_headers, "content-type")
            .or_else(|| header_value_case_insensitive(&req.forwarded_headers, "content-type"));
        let builder = self.http.request(method, &req.url);
        // Self-loop marker (backlog 32): any llm-proxy that receives a
        // request already carrying it is forwarding to itself and
        // answers 508 instead of looping.
        let builder = builder.header(llm_proxy_core::HOP_HEADER, llm_proxy_core::HOP_HEADER_VALUE);
        let builder = match caller_content_type {
            Some(content_type) => builder.header("Content-Type", content_type),
            None if default_json_content_type => builder.header("Content-Type", "application/json"),
            None => builder,
        };
        let mut builder = builder;
        if accept_event_stream {
            builder = builder.header("Accept", "text/event-stream");
        }
        builder = apply_auth(builder, &req.auth);
        // Content-Type is a singleton field and was set once above; the
        // builder appends, so copying it again here would send it twice.
        for (name, value) in req.forwarded_headers.iter().chain(&req.extra_headers) {
            if !name.eq_ignore_ascii_case("content-type") {
                builder = builder.header(name.as_str(), value.as_str());
            }
        }
        builder
    }

    /// Sends a non-streaming request and returns the response body bytes.
    /// Sets `Content-Type: application/json` but not `Accept: text/event-stream`.
    /// The body is read incrementally under the
    /// [`Self::with_max_response_body_bytes`] cap and the stream idle
    /// timeout, so an oversized or stalled body fails instead of being
    /// buffered without bound.
    pub async fn send(&self, req: ProxyRequest) -> Result<Vec<u8>, ProviderError> {
        let builder = self.build_request(reqwest::Method::POST, &req, false, true);

        let resp =
            tokio::time::timeout(self.upstream_headers_timeout, builder.body(req.body).send())
                .await
                .map_err(|elapsed| ProviderError::Http {
                    message: format!(
                        "upstream request timed out waiting for response headers within \
                 {}s (upstream headers timeout): {elapsed}; aborting to avoid an \
                 open-ended stall (audit transport-no-upstream-timeout)",
                        self.upstream_headers_timeout.as_secs()
                    ),
                    timeout: true,
                    redirect: false,
                })
                .and_then(|result| result.map_err(provider_error_from_reqwest))?;

        check_status(
            resp,
            self.max_response_body_bytes,
            self.stream_idle_timeout,
            self.error_body_chunk_timeout(),
            self.error_body_total_timeout(),
        )
        .await
    }

    /// Sends a streaming request; returns [`ProviderError::Api`] for status >= 400
    /// before any bytes are exposed. Dropping the returned stream aborts the request.
    pub async fn send_stream(
        &self,
        req: ProxyRequest,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send + 'static>>,
        ProviderError,
    > {
        let builder = self.build_request(reqwest::Method::POST, &req, true, true);

        let resp =
            tokio::time::timeout(self.upstream_headers_timeout, builder.body(req.body).send())
                .await
                .map_err(|elapsed| ProviderError::Http {
                    message: format!(
                        "upstream stream request timed out waiting for response headers \
                 within {}s (upstream headers timeout): {elapsed}; aborting to avoid \
                 an open-ended stall (audit transport-no-upstream-timeout)",
                        self.upstream_headers_timeout.as_secs()
                    ),
                    timeout: true,
                    redirect: false,
                })
                .and_then(|result| result.map_err(provider_error_from_reqwest))?;

        if resp.status().as_u16() >= 400 {
            let status = resp.status().as_u16();
            let headers = error_headers(&resp);
            let body_text = read_error_body_bounded_with_timeouts(
                resp,
                MAX_UPSTREAM_ERROR_BODY_BYTES,
                self.error_body_chunk_timeout(),
                self.error_body_total_timeout(),
            )
            .await;
            return Err(ProviderError::api_with_headers(status, body_text, headers));
        }

        let stream = resp.bytes_stream();
        let mapped = stream.map_err(provider_error_from_reqwest);
        let inner: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>> =
            Box::pin(mapped);
        Ok(Box::pin(IdleTimeoutStream::new(
            inner,
            self.stream_idle_timeout,
        )))
    }

    /// Sends a non-streaming request with the caller's method and returns
    /// the upstream's whole answer: its success status, the headers that
    /// describe the body, and the body. For pass-through handlers (the
    /// non-chat endpoint families, plan 09 step 7) whose clients read the
    /// provider's own format: a `GET` file download or an audio body must
    /// keep its status and content type.
    ///
    /// A bodiless request sends no body and no `Content-Type`; any other
    /// request without a caller content type is sent as JSON. Status >= 400
    /// is a [`ProviderError::Api`], exactly as for [`Self::send`]. The
    /// success body is read incrementally under the
    /// [`Self::with_max_response_body_bytes`] cap and the stream idle
    /// timeout.
    ///
    /// # Errors
    ///
    /// [`ProviderError`] for transport failures, the headers deadline, a
    /// body that crosses the response-body cap or stalls past the idle
    /// timeout, and upstream error statuses.
    pub async fn send_raw(
        &self,
        method: reqwest::Method,
        req: ProxyRequest,
    ) -> Result<UpstreamResponse, ProviderError> {
        self.send_raw_with_cap(method, req, self.max_response_body_bytes)
            .await
    }

    /// Like [`Self::send_raw`], but the success body is capped at
    /// `max_response_body_bytes` for this call instead of the client's
    /// configured cap: `0` means unlimited for this call. Endpoint
    /// families pass their per-family limit here
    /// (`family_max_response_body_bytes` in the config), so a
    /// file/audio/image answer can exceed the client default without
    /// raising it for every other caller.
    pub async fn send_raw_with_cap(
        &self,
        method: reqwest::Method,
        req: ProxyRequest,
        max_response_body_bytes: usize,
    ) -> Result<UpstreamResponse, ProviderError> {
        let bodiless = req.body.is_empty()
            && matches!(
                method,
                reqwest::Method::GET | reqwest::Method::HEAD | reqwest::Method::DELETE
            );
        let builder = self.build_request(method, &req, false, !req.body.is_empty());
        let builder = if bodiless {
            builder
        } else {
            builder.body(req.body)
        };

        let resp = tokio::time::timeout(self.upstream_headers_timeout, builder.send())
            .await
            .map_err(|elapsed| ProviderError::Http {
                message: format!(
                    "upstream request timed out waiting for response headers within \
                 {}s (upstream headers timeout): {elapsed}; aborting to avoid an \
                 open-ended stall (audit transport-no-upstream-timeout)",
                    self.upstream_headers_timeout.as_secs()
                ),
                timeout: true,
                redirect: false,
            })
            .and_then(|result| result.map_err(provider_error_from_reqwest))?;

        if resp.status().as_u16() >= 400 {
            let status = resp.status().as_u16();
            let headers = error_headers(&resp);
            let body_text = read_error_body_bounded_with_timeouts(
                resp,
                MAX_UPSTREAM_ERROR_BODY_BYTES,
                self.error_body_chunk_timeout(),
                self.error_body_total_timeout(),
            )
            .await;
            return Err(ProviderError::api_with_headers(status, body_text, headers));
        }
        let header = |name: reqwest::header::HeaderName| {
            resp.headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let status = resp.status().as_u16();
        let content_type = header(reqwest::header::CONTENT_TYPE);
        let content_disposition = header(reqwest::header::CONTENT_DISPOSITION);
        let body =
            read_success_body_bounded(resp, max_response_body_bytes, self.stream_idle_timeout)
                .await?;
        Ok(UpstreamResponse {
            status,
            content_type,
            content_disposition,
            body,
        })
    }
}

/// A complete upstream answer from [`ProxyClient::send_raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UpstreamResponse {
    /// The upstream's success status (below 400).
    pub status: u16,
    /// The upstream's `Content-Type`, when it sent one.
    pub content_type: Option<String>,
    /// The upstream's `Content-Disposition` (file downloads), when sent.
    pub content_disposition: Option<String>,
    /// The complete response body.
    pub body: Vec<u8>,
}

/// Fused idle-timeout wrapper: once it yields `None` or an error (idle
/// timeout or an inner error), every later poll returns `None`, so a
/// consumer that polls again cannot observe a second outcome.
struct IdleTimeoutStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>>,
    sleep: Pin<Box<Sleep>>,
    idle: Duration,
    terminated: bool,
}

impl IdleTimeoutStream {
    fn new(
        inner: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>>,
        idle: Duration,
    ) -> Self {
        Self {
            inner,
            sleep: Box::pin(tokio::time::sleep(idle)),
            idle,
            terminated: false,
        }
    }
}

impl Stream for IdleTimeoutStream {
    type Item = Result<Bytes, ProviderError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.terminated {
            return Poll::Ready(None);
        }

        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                this.sleep
                    .as_mut()
                    .reset(tokio::time::Instant::now() + this.idle);
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.terminated = true;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.terminated = true;
                Poll::Ready(None)
            }
            Poll::Pending => match this.sleep.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    this.terminated = true;
                    Poll::Ready(Some(Err(ProviderError::Http {
                        message: format!(
                            "upstream stream stalled: no data within {}s \
                             (stream idle timeout); aborting to avoid an \
                             open-ended stall (audit GAP-MED-2)",
                            this.idle.as_secs()
                        ),
                        timeout: true,
                        redirect: false,
                    })))
                }
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

impl futures::stream::FusedStream for IdleTimeoutStream {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

const MAX_UPSTREAM_REDIRECTS: usize = 5;

/// Follows a redirect only within the request's own origin. A hop to any other
/// scheme, host or port fails, because reqwest strips `Authorization` on such a
/// hop but still resends `x-api-key` and the request body.
pub(crate) fn same_origin_redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() >= MAX_UPSTREAM_REDIRECTS {
            return attempt.error("too many upstream redirects");
        }
        let next = attempt.url();
        if !matches!(next.scheme(), "http" | "https") {
            return attempt.stop();
        }
        if let Some(origin) = attempt.previous().first() {
            let cross_origin = next.host_str() != origin.host_str()
                || next.port_or_known_default() != origin.port_or_known_default()
                || next.scheme() != origin.scheme();
            if cross_origin {
                return attempt.error("upstream redirect leaves the origin host");
            }
        }
        attempt.follow()
    })
}

fn pooled_http_builder(connect_timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .pool_max_idle_per_host(20)
        .pool_idle_timeout(Duration::from_secs(90))
        .connect_timeout(connect_timeout)
        .redirect(same_origin_redirect_policy())
}

const EGRESS_PROXY_SCHEMES: [&str; 4] = ["socks5h", "socks5", "http", "https"];

pub(crate) fn validate_egress_proxy_url(proxy_url: &str) -> Result<(), ProviderError> {
    let url = proxy_url.trim();
    let (scheme, rest) = url.split_once("://").ok_or_else(|| {
        ProviderError::InvalidConfig(format!(
            "egress proxy URL has no scheme (expected socks5h://, socks5://, http://, or https://): {url:?}"
        ))
    })?;
    if !EGRESS_PROXY_SCHEMES
        .iter()
        .any(|accepted| scheme.eq_ignore_ascii_case(accepted))
    {
        return Err(ProviderError::InvalidConfig(format!(
            "egress proxy scheme must be socks5h://, socks5://, http://, or https://, got {scheme}://"
        )));
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if host.is_empty() {
        return Err(ProviderError::InvalidConfig(format!(
            "egress proxy URL has no host: {url:?}"
        )));
    }
    Ok(())
}

/// Finds a header value by case-insensitive name; an exact-case map lookup
/// would miss a `Content-Type` configured in a provider's `[provider.headers]`.
fn header_value_case_insensitive<'a>(
    headers: &'a HashMap<String, String>,
    name: &str,
) -> Option<&'a str> {
    headers
        .iter()
        .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then_some(value.as_str()))
}

fn apply_auth(mut builder: reqwest::RequestBuilder, auth: &AuthHeaders) -> reqwest::RequestBuilder {
    let api_key: &str = auth.api_key.expose_secret();
    match auth.style {
        AuthStyle::Bearer => {
            builder = builder.header("Authorization", format!("Bearer {}", api_key));
        }
        AuthStyle::XApiKey => {
            builder = builder.header("x-api-key", api_key);
        }
        AuthStyle::XGoogleApiKey => {
            builder = builder.header("x-goog-api-key", api_key);
        }
        AuthStyle::Both => {
            builder = builder.header("Authorization", format!("Bearer {}", api_key));
            builder = builder.header("x-api-key", api_key);
        }
    }
    builder
}

/// Whether the failover classification reads this (lowercased) header name:
/// `retry-after`, or a rate-limit reset header (the name contains both
/// `ratelimit` and `reset`, matching the engine's reset parsing).
fn is_retry_advice_header(name: &str) -> bool {
    name == "retry-after" || (name.contains("ratelimit") && name.contains("reset"))
}

/// Collects an error response's headers (lowercased names), capped at 32
/// entries so a hostile upstream cannot balloon memory. Retry/rate-limit
/// reset headers ([`is_retry_advice_header`]) are always kept first, then
/// the remaining slots fill with other headers in wire order, so a
/// header-heavy CDN response cannot crowd the reset advice out of the cap.
fn error_headers(resp: &reqwest::Response) -> Vec<(String, String)> {
    const MAX_ERROR_HEADERS: usize = 32;
    let mut prioritized: Vec<(String, String)> = Vec::new();
    let mut others: Vec<(String, String)> = Vec::new();
    for (name, value) in resp.headers().iter() {
        let Ok(text) = value.to_str() else {
            continue;
        };
        let entry = (name.to_string().to_ascii_lowercase(), text.to_owned());
        if is_retry_advice_header(&entry.0) {
            if prioritized.len() < MAX_ERROR_HEADERS {
                prioritized.push(entry);
            }
        } else if others.len() < MAX_ERROR_HEADERS {
            others.push(entry);
        }
    }
    let remaining_slots = MAX_ERROR_HEADERS.saturating_sub(prioritized.len());
    prioritized.extend(others.into_iter().take(remaining_slots));
    prioritized
}

async fn check_status(
    resp: reqwest::Response,
    max_response_body_bytes: usize,
    idle: Duration,
    error_body_chunk_timeout: Duration,
    error_body_total_timeout: Duration,
) -> Result<Vec<u8>, ProviderError> {
    if resp.status().as_u16() >= 400 {
        let status = resp.status().as_u16();
        let headers = error_headers(&resp);
        let body_text = read_error_body_bounded_with_timeouts(
            resp,
            MAX_UPSTREAM_ERROR_BODY_BYTES,
            error_body_chunk_timeout,
            error_body_total_timeout,
        )
        .await;
        return Err(ProviderError::api_with_headers(status, body_text, headers));
    }
    read_success_body_bounded(resp, max_response_body_bytes, idle).await
}

/// Reads a success body incrementally under a byte cap and an idle timeout.
///
/// `cap == 0` means unlimited. The moment a chunk would cross a non-zero
/// cap this returns an error naming the cap and drops the stream, so the
/// rest of the body is never read and the connection is not returned to
/// the pool. A chunk arriving after `idle` of silence fails through
/// [`IdleTimeoutStream`], exactly as a stalled stream does.
async fn read_success_body_bounded(
    resp: reqwest::Response,
    cap: usize,
    idle: Duration,
) -> Result<Vec<u8>, ProviderError> {
    let mapped = resp.bytes_stream().map_err(provider_error_from_reqwest);
    let inner: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>> = Box::pin(mapped);
    let mut stream = IdleTimeoutStream::new(inner, idle);
    let mut body: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.try_next().await? {
        if cap != 0 {
            let exceeds = body
                .len()
                .checked_add(chunk.len())
                .is_none_or(|total| total > cap);
            if exceeds {
                return Err(ProviderError::Http {
                    message: format!(
                        "upstream response body exceeded max_response_body_bytes \
                         ({cap} bytes); aborting without reading the rest of the body"
                    ),
                    timeout: false,
                    redirect: false,
                });
            }
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Converts a reqwest failure into a [`ProviderError::Http`], dropping the
/// request URL so query credentials cannot leak into logs.
pub(crate) fn provider_error_from_reqwest(error: reqwest::Error) -> ProviderError {
    let timeout = error.is_timeout();
    let redirect = error.is_redirect();
    ProviderError::Http {
        message: error.without_url().to_string(),
        timeout,
        redirect,
    }
}

/// Reads an upstream error body, capped at `cap` bytes and bounded in time
/// by [`DEFAULT_STREAM_IDLE_TIMEOUT`] per chunk and in total. Callers with
/// their own deadlines use [`read_error_body_bounded_with_timeouts`]
/// instead.
pub(crate) async fn read_error_body_bounded(resp: reqwest::Response, cap: usize) -> String {
    read_error_body_bounded_with_timeouts(
        resp,
        cap,
        DEFAULT_STREAM_IDLE_TIMEOUT,
        DEFAULT_STREAM_IDLE_TIMEOUT,
    )
    .await
}

/// Reads an upstream error body, capped at `cap` bytes, where each chunk
/// must arrive within `chunk_timeout` of the previous one and the whole
/// read must finish within `total_timeout`. A per-chunk stall or a read
/// failure stops the read and yields a placeholder string instead of the
/// (partial) body, so the caller can still report the upstream status and
/// headers to the failover classification. Hitting the total deadline
/// while chunks are arriving returns the partial prefix read so far (a
/// placeholder when nothing arrived), so a trickling upstream cannot
/// stretch the read to cap x chunk_timeout.
pub(crate) async fn read_error_body_bounded_with_timeouts(
    resp: reqwest::Response,
    cap: usize,
    chunk_timeout: Duration,
    total_timeout: Duration,
) -> String {
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::with_capacity(cap.min(2048));
    let deadline = tokio::time::Instant::now() + total_timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return error_body_at_total_deadline(&buf, total_timeout);
        }
        // The total deadline binds this wait when it is sooner than the
        // per-chunk budget; a timeout then is the total deadline firing,
        // not a stalled chunk.
        let total_is_binding = remaining <= chunk_timeout;
        let wait = chunk_timeout.min(remaining);
        match tokio::time::timeout(wait, stream.try_next()).await {
            Ok(Ok(Some(bytes))) => {
                let remaining_cap = cap.saturating_sub(buf.len());
                if remaining_cap == 0 {
                    break;
                }
                let take = bytes.len().min(remaining_cap);
                // `take` never exceeds the chunk's length; the checked form
                // just keeps the cap honest without a panicking slice.
                if let Some(chunk) = bytes.get(..take) {
                    buf.extend_from_slice(chunk);
                }
                if buf.len() >= cap {
                    break;
                }
            }
            Ok(Ok(None)) => break,
            Ok(Err(error)) => return format_error_body_read_failure(error),
            Err(_elapsed) if total_is_binding => {
                return error_body_at_total_deadline(&buf, total_timeout);
            }
            Err(_elapsed) => {
                return format!("<failed to read error body: timed out after {chunk_timeout:?}>");
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

/// The body returned when the total error-body deadline hits: the prefix
/// already read, or a timed-out placeholder when nothing arrived yet.
fn error_body_at_total_deadline(buf: &[u8], total_timeout: Duration) -> String {
    if buf.is_empty() {
        format!("<failed to read error body: timed out after {total_timeout:?}>")
    } else {
        String::from_utf8_lossy(buf).into_owned()
    }
}

/// Renders a failed error-body read without the request URL, so a query
/// credential (e.g. a `?key=...` parameter) can never leak into the
/// placeholder body that surfaces in logs and client responses.
fn format_error_body_read_failure(error: reqwest::Error) -> String {
    format!("<failed to read error body: {}>", error.without_url())
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::SecretString;

    #[test]
    fn auth_headers_debug_redacts_api_key() {
        let auth = AuthHeaders {
            style: AuthStyle::Bearer,
            api_key: SecretString::from("sk-super-secret-key-12345"),
        };
        let debug_output = format!("{:?}", auth);
        assert!(
            !debug_output.contains("sk-super-secret-key-12345"),
            "Debug output must not contain the api_key: {}",
            debug_output
        );
        assert!(
            debug_output.contains("[REDACTED]"),
            "Debug output must contain redacted marker: {}",
            debug_output
        );
    }

    #[test]
    fn proxy_request_debug_redacts_api_key() {
        let req = ProxyRequest {
            url: "https://api.example.com/v1/chat/completions?key=query-secret".to_owned(),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("sk-super-secret-key-12345"),
            },
            body: br#"{"model":"gpt-5"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };
        let debug_output = format!("{:?}", req);
        assert!(
            !debug_output.contains("sk-super-secret-key-12345"),
            "Debug output must not contain the api_key: {}",
            debug_output
        );
        assert!(
            debug_output.contains("[REDACTED]"),
            "Debug output must contain redacted marker: {}",
            debug_output
        );
        assert!(!debug_output.contains("query-secret"));
    }

    use axum::Router;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::post;
    use futures::StreamExt;
    use tokio::net::TcpListener;

    async fn echo_handler(headers: HeaderMap, body: bytes::Bytes) -> impl IntoResponse {
        let mut response_parts = Vec::new();

        for (name, value) in &headers {
            response_parts.push(format!(
                "{}: {}",
                name.as_str(),
                value.to_str().unwrap_or("?")
            ));
        }

        let body_str = String::from_utf8_lossy(&body);
        response_parts.push(format!("body: {}", body_str));

        (StatusCode::OK, response_parts.join("\n"))
    }

    async fn echo_stream_handler(headers: HeaderMap, body: bytes::Bytes) -> impl IntoResponse {
        let mut events = Vec::new();

        if let Some(ct) = headers.get("content-type") {
            events.push(format!(
                "data: {{\"content-type\": \"{}\"}}\n\n",
                ct.to_str().unwrap_or("?")
            ));
        }

        if let Some(auth) = headers.get("authorization") {
            events.push(format!(
                "data: {{\"authorization\": \"{}\"}}\n\n",
                auth.to_str().unwrap_or("?")
            ));
        }

        if let Some(key) = headers.get("x-api-key") {
            events.push(format!(
                "data: {{\"x-api-key\": \"{}\"}}\n\n",
                key.to_str().unwrap_or("?")
            ));
        }

        if let Some(accept) = headers.get("accept") {
            events.push(format!(
                "data: {{\"accept\": \"{}\"}}\n\n",
                accept.to_str().unwrap_or("?")
            ));
        }

        let body_str = String::from_utf8_lossy(&body);
        events.push(format!("data: {{\"body\": \"{}\"}}\n\n", body_str));

        events.push("data: [DONE]\n\n".to_owned());

        let stream = futures::stream::iter(events);
        let body_stream = stream.map(|s| Ok::<_, std::convert::Infallible>(bytes::Bytes::from(s)));

        (
            StatusCode::OK,
            [("Content-Type", "text/event-stream")],
            Body::from_stream(body_stream),
        )
    }

    async fn error_handler(State(code): State<u16>) -> impl IntoResponse {
        let body = format!(r#"{{"error": "upstream error", "status": {}}}"#, code);
        (
            StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST),
            body,
        )
    }

    async fn wait_for_ready(addr: std::net::SocketAddr) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("test server at {addr} did not become ready within 5 s");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn start_test_server(routes: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{}", addr);

        tokio::spawn(async move {
            axum::serve(listener, routes).await.unwrap();
        });

        wait_for_ready(addr).await;

        base
    }

    #[tokio::test]
    async fn every_upstream_request_carries_the_hop_marker() {
        // Backlog 32: the egress hop header is what lets a chained
        // llm-proxy refuse a forwarding loop with 508 instead of looping.
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("x-llm-proxy-hop: 1"),
            "the upstream must see the hop marker, got: {text}"
        );
    }

    #[tokio::test]
    async fn a_caller_content_type_is_sent_exactly_once() {
        // Content-Type is a singleton field: a family handler's multipart
        // type must reach the upstream once, not once per header source.
        async fn content_types(headers: HeaderMap) -> String {
            headers
                .get_all("content-type")
                .iter()
                .map(|value| value.to_str().unwrap_or("?").to_owned())
                .collect::<Vec<_>>()
                .join(" | ")
        }
        let base = start_test_server(Router::new().route("/test", post(content_types))).await;
        let mut extra_headers = std::collections::HashMap::new();
        extra_headers.insert(
            "content-type".to_owned(),
            "multipart/form-data; boundary=abc".to_owned(),
        );
        let req = ProxyRequest {
            url: format!("{base}/test"),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: b"--abc--\r\n".to_vec(),
            stream: false,
            extra_headers,
            forwarded_headers: std::collections::HashMap::new(),
        };
        let seen = ProxyClient::try_new()
            .expect("client")
            .send(req)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(seen).unwrap(),
            "multipart/form-data; boundary=abc"
        );
    }

    /// T3 regression: HTTP field names are case-insensitive, so a provider
    /// header configured as `Content-Type` (in extra or forwarded headers)
    /// must be honoured exactly once instead of falling back to the JSON
    /// default or being dropped.
    #[tokio::test]
    async fn mixed_case_content_type_is_honoured_exactly_once() {
        async fn content_types(headers: HeaderMap) -> String {
            headers
                .get_all("content-type")
                .iter()
                .map(|value| value.to_str().unwrap_or("?").to_owned())
                .collect::<Vec<_>>()
                .join(" | ")
        }
        let base = start_test_server(Router::new().route("/test", post(content_types))).await;
        let client = ProxyClient::try_new().expect("client");

        let mut extra_headers = std::collections::HashMap::new();
        extra_headers.insert(
            "Content-Type".to_owned(),
            "multipart/form-data; boundary=abc".to_owned(),
        );
        let req = ProxyRequest {
            url: format!("{base}/test"),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: b"--abc--\r\n".to_vec(),
            stream: false,
            extra_headers,
            forwarded_headers: std::collections::HashMap::new(),
        };
        let seen = client
            .send(req)
            .await
            .expect("mixed-case Content-Type in extra headers is sent");
        assert_eq!(
            String::from_utf8(seen).unwrap(),
            "multipart/form-data; boundary=abc",
            "a mixed-case Content-Type must replace the JSON default exactly once"
        );

        let mut forwarded_headers = std::collections::HashMap::new();
        forwarded_headers.insert(
            "CONTENT-TYPE".to_owned(),
            "text/plain; charset=utf-8".to_owned(),
        );
        let mut req = raw_request(format!("{base}/test"), b"hello");
        req.forwarded_headers = forwarded_headers;
        let seen = client
            .send(req)
            .await
            .expect("mixed-case Content-Type in forwarded headers is sent");
        assert_eq!(
            String::from_utf8(seen).unwrap(),
            "text/plain; charset=utf-8",
            "an upper-case CONTENT-TYPE must replace the JSON default exactly once"
        );
    }

    fn raw_request(url: String, body: &[u8]) -> ProxyRequest {
        ProxyRequest {
            url,
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: body.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        }
    }

    #[tokio::test]
    async fn send_raw_uses_the_callers_method_and_keeps_the_upstreams_content_headers() {
        // What the upstream saw, answered with a file-download shape.
        async fn describe(
            method: axum::http::Method,
            headers: HeaderMap,
            body: bytes::Bytes,
        ) -> impl IntoResponse {
            let seen = format!(
                "{method} content-types={} body={}",
                headers.get_all("content-type").iter().count(),
                body.len()
            );
            (
                StatusCode::CREATED,
                [
                    ("content-type", "audio/wav"),
                    ("content-disposition", "attachment; filename=\"a.wav\""),
                ],
                seen,
            )
        }
        let app = Router::new().route(
            "/res",
            axum::routing::get(describe).delete(describe).post(describe),
        );
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new().expect("client");

        let got = client
            .send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/res"), b""),
            )
            .await
            .unwrap();
        assert_eq!(got.status, 201, "the upstream's own success status");
        assert_eq!(got.content_type.as_deref(), Some("audio/wav"));
        assert_eq!(
            got.content_disposition.as_deref(),
            Some("attachment; filename=\"a.wav\"")
        );
        assert_eq!(
            String::from_utf8(got.body).unwrap(),
            "GET content-types=0 body=0",
            "a bodiless GET carries no body and no content type"
        );

        let deleted = client
            .send_raw(
                reqwest::Method::DELETE,
                raw_request(format!("{base}/res"), b""),
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(deleted.body).unwrap(),
            "DELETE content-types=0 body=0"
        );

        let posted = client
            .send_raw(
                reqwest::Method::POST,
                raw_request(format!("{base}/res"), br#"{"a":1}"#),
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(posted.body).unwrap(),
            "POST content-types=1 body=7",
            "a body without a caller type is sent once as JSON"
        );
    }

    #[tokio::test]
    async fn send_raw_reports_an_error_status_as_an_api_error() {
        let app = Router::new().route(
            "/gone",
            axum::routing::get(|| async { (StatusCode::NOT_FOUND, r#"{"error":"no such file"}"#) }),
        );
        let base = start_test_server(app).await;
        let error = ProxyClient::try_new()
            .expect("client")
            .send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/gone"), b""),
            )
            .await
            .unwrap_err();
        match error {
            ProviderError::Api { status, body, .. } => {
                assert_eq!(status, 404);
                assert!(body.contains("no such file"), "{body}");
            }
            other => panic!("expected an API error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn bearer_header_set() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("test-key-123"),
            },
            body: br#"{"hello":"world"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("authorization: Bearer test-key-123"),
            "Response must contain Bearer header: {}",
            text
        );
        assert!(
            !text.contains("x-api-key"),
            "Bearer auth style must NOT set x-api-key header: {}",
            text
        );
    }

    /// Counts the requests that reach a server, keeping the last body and headers.
    #[derive(Clone, Default)]
    struct RequestLog(std::sync::Arc<std::sync::Mutex<Vec<(HeaderMap, bytes::Bytes)>>>);

    async fn record_request(
        State(log): State<RequestLog>,
        headers: HeaderMap,
        body: bytes::Bytes,
    ) -> &'static str {
        log.0.lock().unwrap().push((headers, body));
        "reached"
    }

    fn redirect_to(location: String) -> Router {
        Router::new().route(
            "/start",
            post(move || {
                let location = location.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, location)],
                    )
                }
            }),
        )
    }

    fn secret_request(url: String, style: AuthStyle) -> ProxyRequest {
        ProxyRequest {
            url,
            auth: AuthHeaders {
                style,
                api_key: SecretString::from("secret-upstream-key"),
            },
            body: br#"{"prompt":"private"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::from([(
                "x-custom-secret".to_owned(),
                "secret-extra-header".to_owned(),
            )]),
            forwarded_headers: std::collections::HashMap::new(),
        }
    }

    #[tokio::test]
    async fn redirect_to_another_origin_sends_nothing_there() {
        let log = RequestLog::default();
        let other_origin = start_test_server(
            Router::new()
                .route("/capture", post(record_request))
                .with_state(log.clone()),
        )
        .await;
        let origin = start_test_server(redirect_to(format!("{other_origin}/capture"))).await;
        let client = ProxyClient::try_new().expect("client");

        for style in [
            AuthStyle::Bearer,
            AuthStyle::XApiKey,
            AuthStyle::XGoogleApiKey,
            AuthStyle::Both,
        ] {
            let error = client
                .send(secret_request(format!("{origin}/start"), style))
                .await
                .unwrap_err();
            assert!(
                matches!(error, ProviderError::Http { redirect: true, .. }),
                "unexpected error: {error:?}"
            );
        }
        assert!(
            client
                .send_stream(secret_request(
                    format!("{origin}/start"),
                    AuthStyle::XApiKey
                ))
                .await
                .is_err()
        );

        assert!(
            log.0.lock().unwrap().is_empty(),
            "the other origin must receive no request"
        );
    }

    #[tokio::test]
    async fn redirect_within_the_origin_keeps_credentials_and_body() {
        let log = RequestLog::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = redirect_to(format!("http://{addr}/capture")).merge(
            Router::new()
                .route("/capture", post(record_request))
                .with_state(log.clone()),
        );
        tokio::spawn(async move {
            axum::serve(listener, routes).await.unwrap();
        });
        wait_for_ready(addr).await;

        let reply = ProxyClient::try_new()
            .expect("client")
            .send(secret_request(
                format!("http://{addr}/start"),
                AuthStyle::XApiKey,
            ))
            .await
            .unwrap();

        assert_eq!(reply, b"reached");
        let requests = log.0.lock().unwrap();
        let (headers, body) = requests.first().unwrap();
        assert_eq!(headers["x-api-key"], "secret-upstream-key");
        assert_eq!(body.as_ref(), br#"{"prompt":"private"}"#);
    }

    #[tokio::test]
    async fn redirect_chain_that_never_ends_is_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = redirect_to(format!("http://{addr}/start"));
        tokio::spawn(async move {
            axum::serve(listener, routes).await.unwrap();
        });
        wait_for_ready(addr).await;

        let error = ProxyClient::try_new()
            .expect("client")
            .send(secret_request(
                format!("http://{addr}/start"),
                AuthStyle::Bearer,
            ))
            .await
            .unwrap_err();

        assert!(
            matches!(error, ProviderError::Http { redirect: true, .. }),
            "unexpected error: {error:?}"
        );
    }

    #[tokio::test]
    async fn x_api_key_header_set() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::XApiKey,
                api_key: SecretString::from("test-key-456"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("x-api-key: test-key-456"),
            "Response must contain x-api-key header: {}",
            text
        );
        assert!(
            !text.contains("authorization"),
            "XApiKey auth style must NOT set Authorization header: {}",
            text
        );
    }

    #[tokio::test]
    async fn both_headers_set() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Both,
                api_key: SecretString::from("test-key-789"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("authorization: Bearer test-key-789"),
            "Response must contain Bearer header: {}",
            text
        );
        assert!(
            text.contains("x-api-key: test-key-789"),
            "Response must contain x-api-key header: {}",
            text
        );
    }

    #[tokio::test]
    async fn x_google_api_key_sets_correct_header() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::XGoogleApiKey,
                api_key: SecretString::from("google-test-key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("x-goog-api-key: google-test-key"),
            "Response must contain x-goog-api-key header: {}",
            text
        );
        assert!(
            !text.contains("authorization:"),
            "XGoogleApiKey must not set Authorization header: {}",
            text
        );
        assert!(
            !text.contains("x-api-key:"),
            "XGoogleApiKey must not set x-api-key header: {}",
            text
        );
    }

    #[tokio::test]
    async fn extra_headers_are_sent_in_non_streaming_request() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let mut extra = std::collections::HashMap::new();
        extra.insert("anthropic-version".to_owned(), "2023-06-01".to_owned());
        extra.insert("x-custom".to_owned(), "custom-value".to_owned());

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: extra,
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("anthropic-version: 2023-06-01"),
            "Response must contain static adapter header: {}",
            text
        );
        assert!(
            text.contains("x-custom: custom-value"),
            "Response must contain static adapter header: {}",
            text
        );
    }

    #[tokio::test]
    async fn extra_headers_are_sent_in_streaming_request() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let mut extra = std::collections::HashMap::new();
        extra.insert("x-stream-header".to_owned(), "stream-value".to_owned());

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: br#"data: hello"#.to_vec(),
            stream: true,
            extra_headers: extra,
            forwarded_headers: std::collections::HashMap::new(),
        };

        let result = client.send_stream(req).await;
        assert!(
            result.is_ok(),
            "streaming request with extra headers should succeed"
        );
    }

    #[tokio::test]
    async fn content_type_always_set_to_application_json() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: br#"{"hello":"world"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("content-type: application/json"),
            "Content-Type must always be application/json: {}",
            text
        );
    }

    #[tokio::test]
    async fn non_json_body_sent_byte_for_byte() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let raw_body: Vec<u8> = vec![0x00, 0x01, 0x02, 0xFF, 0xFE];
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: raw_body.clone(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let resp_bytes = resp;
        let text = String::from_utf8_lossy(&resp_bytes);
        assert!(
            text.contains("body:"),
            "Response must echo body field: {}",
            text
        );
        let body_prefix = b"body: \x00\x01\x02";
        assert!(
            resp_bytes
                .windows(body_prefix.len())
                .any(|w| w == body_prefix),
            "Response must contain exact raw bytes: {:?}",
            resp_bytes
        );
    }

    #[tokio::test]
    async fn error_status_returns_provider_error_api() {
        let app = Router::new()
            .route("/test", post(error_handler))
            .with_state(429u16);
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let err = client.send(req).await.unwrap_err();
        match err {
            ProviderError::Api { status, body, .. } => {
                assert_eq!(status, 429);
                assert!(body.contains("upstream error"));
            }
            other => panic!("expected ProviderError::Api, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn streaming_error_status_returns_provider_error_api() {
        let app = Router::new()
            .route("/test", post(error_handler))
            .with_state(500u16);
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let result = client.send_stream(req).await;
        assert!(result.is_err(), "expected error for 500 status");
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("expected ProviderError::Api"),
        };
        match err {
            ProviderError::Api { status, body, .. } => {
                assert_eq!(status, 500);
                assert!(body.contains("upstream error"));
            }
            other => panic!("expected ProviderError::Api, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn stream_request_sets_accept_event_stream() {
        let app = Router::new().route("/test", post(echo_stream_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let mut stream = client.send_stream(req).await.unwrap();

        let mut found_accept = false;
        while let Some(item) = stream.next().await {
            let chunk = item.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("text/event-stream") {
                found_accept = true;
            }
        }
        assert!(
            found_accept,
            "Stream response must show Accept: text/event-stream was set"
        );
    }

    #[tokio::test]
    async fn non_stream_request_does_not_set_accept_event_stream() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            !text.contains("text/event-stream"),
            "Non-stream request must NOT set Accept: text/event-stream: {}",
            text
        );
    }

    #[tokio::test]
    async fn request_body_sent_byte_for_byte() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let original_body = br#"{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}"#;
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: original_body.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        let expected = std::str::from_utf8(original_body).unwrap();
        assert!(
            text.contains(expected),
            "Response must echo the exact request body: {}",
            text
        );
    }

    async fn slow_handler(
        axum::extract::State(counter): axum::extract::State<
            std::sync::Arc<std::sync::atomic::AtomicUsize>,
        >,
    ) -> axum::response::Response {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        let stream = futures::stream::unfold(0u32, move |i| {
            let counter = Arc::clone(&counter);
            async move {
                if i >= 100 {
                    return None;
                }
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(10)).await;
                let chunk = format!("data: chunk {i}\n\n");
                Some((
                    Ok::<_, std::convert::Infallible>(bytes::Bytes::from(chunk)),
                    i + 1,
                ))
            }
        });
        (
            StatusCode::OK,
            [("Content-Type", "text/event-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    }

    #[tokio::test]
    async fn dropping_stream_aborts_upstream() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = Arc::clone(&counter);

        let app = Router::new()
            .route("/test", post(slow_handler))
            .with_state(counter_clone);
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        {
            let mut stream = client.send_stream(req).await.unwrap();
            let _first = stream.next().await;
        }

        let mut count = counter.load(Ordering::SeqCst);
        let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let next = counter.load(Ordering::SeqCst);
            if next == count {
                break;
            }
            count = next;
            if tokio::time::Instant::now() >= poll_deadline {
                break;
            }
        }

        assert!(
            count < 100,
            "Dropping the stream should abort upstream before it runs to \
             completion; counter was {}",
            count
        );
    }

    async fn stalling_handler() -> axum::response::Response {
        let stream = futures::stream::unfold(false, |sent| async move {
            if !sent {
                Some((
                    Ok::<_, std::convert::Infallible>(bytes::Bytes::from("data: first\n\n")),
                    true,
                ))
            } else {
                tokio::time::sleep(Duration::from_secs(120)).await;
                None
            }
        });
        (
            StatusCode::OK,
            [("Content-Type", "text/event-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    }

    #[tokio::test]
    async fn stalled_upstream_triggers_idle_timeout() {
        let app = Router::new().route("/test", post(stalling_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new()
            .expect("client")
            .with_stream_idle_timeout(Duration::from_millis(100));
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let mut stream = client.send_stream(req).await.unwrap();

        let first = stream.next().await.expect("first chunk should arrive");
        assert!(first.is_ok(), "first chunk should be Ok: {:?}", first);

        let second = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        match second {
            Ok(Some(Err(e))) => {
                let msg = e.to_string();
                assert!(
                    msg.contains("stalled") || msg.contains("idle"),
                    "expected idle-timeout error, got: {msg}"
                );
            }
            Ok(Some(Ok(_))) => panic!("expected idle-timeout error, got another data chunk"),
            Ok(None) => panic!("expected idle-timeout error, stream ended cleanly instead"),
            Err(_) => panic!("idle timeout did not fire within 5s"),
        }
    }

    /// An unbounded upstream whose chunk production is counted, so a test
    /// can observe the client dropping the connection instead of draining it.
    async fn infinite_chunks_handler(
        axum::extract::State(counter): axum::extract::State<
            std::sync::Arc<std::sync::atomic::AtomicUsize>,
        >,
    ) -> axum::response::Response {
        use std::sync::atomic::Ordering;
        let stream = futures::stream::unfold(counter, |counter| async move {
            counter.fetch_add(1, Ordering::SeqCst);
            let chunk = bytes::Bytes::from(vec![b'x'; 1024 * 1024]);
            Some((Ok::<_, std::convert::Infallible>(chunk), counter))
        });
        (
            StatusCode::OK,
            [("Content-Type", "application/octet-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    }

    async fn fixed_body_handler() -> String {
        "x".repeat(4096)
    }

    async fn wait_for_counter_to_stabilize(
        counter: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut count = counter.load(Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let next = counter.load(Ordering::SeqCst);
            if next == count {
                return count;
            }
            count = next;
            if tokio::time::Instant::now() >= deadline {
                return count;
            }
        }
    }

    /// T1 regression: a non-streaming (and a raw) body larger than the
    /// configured cap fails naming the cap, and the connection is dropped
    /// after only a few upstream chunks rather than draining an unbounded
    /// body.
    #[tokio::test]
    async fn body_over_cap_fails_and_drops_the_connection() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        let counter = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/test",
                axum::routing::get(infinite_chunks_handler).post(infinite_chunks_handler),
            )
            .with_state(Arc::clone(&counter));
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new()
            .expect("client")
            .with_max_response_body_bytes(1024);

        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("the cap must fire instead of reading an unbounded body forever");
        let error = sent.expect_err("a body over the cap must fail");
        assert!(
            matches!(
                &error,
                ProviderError::Http {
                    timeout: false,
                    redirect: false,
                    ..
                }
            ),
            "the cap failure is a non-timeout transport error, got {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("max_response_body_bytes") && message.contains("1024"),
            "the cap error must name the cap, got: {message}"
        );
        let produced = wait_for_counter_to_stabilize(&counter).await;
        assert!(
            produced <= 16,
            "the upstream must be dropped after a few 1 MiB chunks, produced {produced}"
        );

        let raw = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
            ),
        )
        .await
        .expect("the raw cap must fire instead of draining the body");
        let raw_error = raw.expect_err("a raw body over the cap must fail");
        assert!(
            raw_error.to_string().contains("max_response_body_bytes"),
            "the raw cap error must name the cap, got {raw_error}"
        );
    }

    /// T1: a body under the cap (and any body under the unlimited `0` cap)
    /// is returned byte-for-byte, on both the `send` and `send_raw` paths.
    #[tokio::test]
    async fn body_under_cap_is_returned_intact() {
        let app = Router::new().route(
            "/test",
            axum::routing::get(fixed_body_handler).post(fixed_body_handler),
        );
        let base = start_test_server(app).await;
        let expected = vec![b'x'; 4096];

        let capped = ProxyClient::try_new()
            .expect("client")
            .with_max_response_body_bytes(8192);
        let body = capped
            .send(raw_request(format!("{base}/test"), b"{}"))
            .await
            .expect("a body under the cap succeeds");
        assert_eq!(body, expected);

        let raw = capped
            .send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
            )
            .await
            .expect("a raw body under the cap succeeds");
        assert_eq!(raw.body, expected);

        let unlimited = ProxyClient::try_new()
            .expect("client")
            .with_max_response_body_bytes(0);
        let body = unlimited
            .send(raw_request(format!("{base}/test"), b"{}"))
            .await
            .expect("a zero cap means unlimited");
        assert_eq!(body, expected);
    }

    /// Follow-up T2: a per-call cap on `send_raw_with_cap` overrides the
    /// client default for that call only, so an endpoint family whose
    /// file/audio/image answers legitimately exceed the default can
    /// raise (or lower) it, while other callers keep the client cap.
    #[tokio::test]
    async fn send_raw_with_cap_overrides_the_client_default_for_one_call() {
        let app = Router::new().route(
            "/test",
            axum::routing::get(fixed_body_handler).post(fixed_body_handler),
        );
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new()
            .expect("client")
            .with_max_response_body_bytes(1024);
        let expected = vec![b'x'; 4096];

        let capped = client
            .send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
            )
            .await
            .expect_err("the unchanged send_raw still applies the client default cap");
        assert!(
            capped.to_string().contains("max_response_body_bytes"),
            "the default-cap error names the cap, got {capped}"
        );

        let raised = client
            .send_raw_with_cap(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
                8192,
            )
            .await
            .expect("a per-call cap above the body returns it intact");
        assert_eq!(raised.body, expected);

        let unlimited = client
            .send_raw_with_cap(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
                0,
            )
            .await
            .expect("a per-call cap of 0 means unlimited for that call");
        assert_eq!(unlimited.body, expected);

        let lowered = client
            .send_raw_with_cap(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
                1024,
            )
            .await
            .expect_err("a per-call cap below the body still fails naming that cap");
        assert!(
            lowered.to_string().contains("1024"),
            "the per-call cap error names the per-call cap, got {lowered}"
        );

        assert_eq!(
            llm_proxy_core::DEFAULT_MAX_RESPONSE_BODY_BYTES,
            DEFAULT_MAX_RESPONSE_BODY_BYTES,
            "the core family default and the transport default cannot drift apart"
        );
    }

    /// T1 regression: headers arrive, one chunk arrives, then the upstream
    /// stalls forever. Both non-streaming reads must fail after the idle
    /// timeout even though no total deadline is configured.
    #[tokio::test]
    async fn stalled_non_streaming_body_fails_after_idle_timeout() {
        let app = Router::new().route(
            "/test",
            axum::routing::get(stalling_handler).post(stalling_handler),
        );
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new()
            .expect("client")
            .with_stream_idle_timeout(Duration::from_millis(100));

        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("a stalled non-streaming body must fail at the idle timeout, not hang");
        let error = sent.expect_err("a stalled body must fail");
        assert!(
            error.is_timeout(),
            "a stalled body is a timeout, got {error:?}"
        );
        assert!(
            error.to_string().contains("stalled"),
            "the error must name the stall, got {error}"
        );

        let raw = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_raw(
                reqwest::Method::GET,
                raw_request(format!("{base}/test"), b""),
            ),
        )
        .await
        .expect("a stalled raw body must fail at the idle timeout, not hang");
        let raw_error = raw.expect_err("a stalled raw body must fail");
        assert!(
            raw_error.is_timeout() && raw_error.to_string().contains("stalled"),
            "a stalled raw body is an idle timeout, got {raw_error:?}"
        );
    }

    /// A 500 whose error body trickles one byte every 10 ms, forever:
    /// every chunk arrives well inside the per-chunk budget, so only a
    /// deadline on the whole read can stop it before the byte cap.
    async fn trickling_error_handler() -> axum::response::Response {
        let stream = futures::stream::unfold(0_u32, |count| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Some((
                Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(b"x")),
                count + 1,
            ))
        });
        (StatusCode::INTERNAL_SERVER_ERROR, Body::from_stream(stream)).into_response()
    }

    /// T-followup 1 regression: an error body that trickles a byte every
    /// few milliseconds must not keep the read alive for cap x timeout.
    /// The whole read is bounded by the headers (first-byte) deadline, and
    /// hitting that total deadline returns the partial prefix read so far.
    #[tokio::test]
    async fn trickling_error_body_fails_at_the_total_deadline() {
        let app = Router::new().route("/test", post(trickling_error_handler));
        let base = start_test_server(app).await;
        // Per-chunk budget is the idle timeout (100 ms): a 10 ms trickle
        // never breaches it. The total budget is the headers deadline
        // (300 ms), which must stop the read regardless.
        let client = ProxyClient::try_new()
            .expect("client")
            .with_stream_idle_timeout(Duration::from_millis(100))
            .with_upstream_headers_timeout(Duration::from_millis(300));

        let started = std::time::Instant::now();
        let streamed = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_stream(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("a trickling error body must fail at the total deadline, not hang");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "the total deadline (300 ms) must bound the whole read, took {:?}",
            started.elapsed()
        );
        let error = match streamed {
            Err(error) => error,
            Ok(_) => panic!("a 500 with a trickling body is an API error"),
        };
        match error {
            ProviderError::Api { status, body, .. } => {
                assert_eq!(status, 500);
                assert!(
                    !body.is_empty() && body.bytes().all(|byte| byte == b'x'),
                    "the total-deadline stop returns the partial prefix, got: {body:?}"
                );
                assert!(
                    body.len() < MAX_UPSTREAM_ERROR_BODY_BYTES,
                    "the read stopped at the deadline, long before the byte cap, got {} bytes",
                    body.len()
                );
            }
            other => panic!("expected ProviderError::Api, got {other:?}"),
        }

        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("a trickling error body must fail at the total deadline on send too");
        let error = sent.expect_err("a 500 with a trickling body is an API error");
        assert!(
            matches!(error, ProviderError::Api { status: 500, .. }),
            "send keeps the 500 status, got {error:?}"
        );
    }

    /// A 500 whose error body starts, then stalls forever.
    async fn stalling_error_handler() -> axum::response::Response {
        let stream = futures::stream::unfold(false, |sent| async move {
            if !sent {
                Some((
                    Ok::<_, std::convert::Infallible>(bytes::Bytes::from("upstream error-so-far")),
                    true,
                ))
            } else {
                tokio::time::sleep(Duration::from_secs(120)).await;
                None
            }
        });
        (StatusCode::INTERNAL_SERVER_ERROR, Body::from_stream(stream)).into_response()
    }

    /// T2 regression: a wedged error body must not stall failover. The read
    /// is bounded by the configured timeout, and the resulting API error
    /// keeps its status with a placeholder body.
    #[tokio::test]
    async fn stalled_error_body_fails_within_the_timeout() {
        let app = Router::new().route(
            "/test",
            axum::routing::get(stalling_error_handler).post(stalling_error_handler),
        );
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new()
            .expect("client")
            .with_stream_idle_timeout(Duration::from_millis(100));

        let streamed = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_stream(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("a stalled error body must fail within the timeout, not hang");
        let error = match streamed {
            Err(error) => error,
            Ok(_) => panic!("a 500 with a stalled body is an API error"),
        };
        match error {
            ProviderError::Api { status, body, .. } => {
                assert_eq!(status, 500);
                assert!(
                    body.contains("failed to read error body") && body.contains("timed out"),
                    "the stalled error body is reported as a timed-out read, got: {body}"
                );
            }
            other => panic!("expected ProviderError::Api, got {other:?}"),
        }

        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send(raw_request(format!("{base}/test"), b"{}")),
        )
        .await
        .expect("a stalled error body must fail within the timeout on send too");
        let error = sent.expect_err("a 500 with a stalled body is an API error");
        assert!(
            matches!(error, ProviderError::Api { status: 500, .. }),
            "send keeps the 500 status, got {error:?}"
        );
    }

    /// T2 regression: when reading an error body fails mid-body, the
    /// placeholder rendered into the API error must not carry the request
    /// URL (Gemini-style `?key=...` query credentials).
    #[tokio::test]
    async fn failed_error_body_read_does_not_leak_the_query_secret() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("client connects");
            // A bodiless GET arrives as one head; draining it once is enough
            // before the truncated response goes back.
            let mut buf = [0u8; 4096];
            let _read = sock.read(&mut buf).await.expect("read request");
            // Announce 100 bytes, send five, then close: the body read fails.
            sock.write_all(
                b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 100\r\nretry-after: 7\r\nconnection: close\r\n\r\nshort",
            )
            .await
            .expect("write truncated response");
            sock.shutdown().await.expect("close truncated response");
        });
        let client = ProxyClient::try_new().expect("client");
        let req = raw_request(format!("http://{addr}/test?key=query-secret-value"), b"");
        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_raw(reqwest::Method::GET, req),
        )
        .await
        .expect("a truncated error body must complete promptly");
        let error = sent.expect_err("a 500 is an API error");
        match error {
            ProviderError::Api {
                status,
                body,
                headers,
            } => {
                assert_eq!(status, 500);
                assert!(
                    body.contains("failed to read error body"),
                    "the failed read is reported in the body, got: {body}"
                );
                assert!(
                    !body.contains("query-secret-value"),
                    "the request URL must never leak into the error body, got: {body}"
                );
                assert!(
                    headers
                        .iter()
                        .any(|(name, value)| name == "retry-after" && value == "7"),
                    "the error headers survive, got: {headers:?}"
                );
            }
            other => panic!("expected ProviderError::Api, got {other:?}"),
        }
    }

    /// T2: a reqwest error that carries a URL with a query secret renders
    /// without the URL through the error-body failure formatting.
    #[tokio::test]
    async fn a_url_carrying_reqwest_error_renders_without_the_url() {
        let error = reqwest::Client::new()
            .get("http://127.0.0.1:1/test?key=query-secret-value")
            .send()
            .await
            .expect_err("an unreachable port must fail");
        assert!(
            error.to_string().contains("query-secret-value"),
            "sanity: the raw reqwest error carries the URL, got: {error}"
        );
        let rendered = format_error_body_read_failure(error);
        assert!(
            rendered.contains("failed to read error body"),
            "the placeholder names the failure, got: {rendered}"
        );
        assert!(
            !rendered.contains("query-secret-value") && !rendered.contains("127.0.0.1:1"),
            "the rendered error must not carry the URL, got: {rendered}"
        );
    }

    /// A 429 carrying forty headers: thirty-nine fillers, then the
    /// retry/rate-limit headers classification actually reads.
    async fn many_headers_error_handler() -> impl IntoResponse {
        let mut headers = HeaderMap::new();
        for index in 0..39 {
            let name =
                axum::http::header::HeaderName::from_bytes(format!("x-filler-{index}").as_bytes())
                    .expect("x-filler-<n> is a valid header name");
            headers.insert(name, axum::http::HeaderValue::from_static("v"));
        }
        headers.insert("retry-after", axum::http::HeaderValue::from_static("7"));
        headers.insert(
            "anthropic-ratelimit-requests-reset",
            axum::http::HeaderValue::from_static("2026-01-01T00:01:30Z"),
        );
        (StatusCode::TOO_MANY_REQUESTS, headers, "upstream error")
    }

    /// T4 regression: on a header-heavy error response, the retry-after and
    /// rate-limit reset headers must survive the 32-header cap instead of
    /// being dropped because they arrive after thirty-nine filler headers.
    #[tokio::test]
    async fn retry_headers_survive_a_header_heavy_error_response() {
        let app = Router::new().route("/test", post(many_headers_error_handler));
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new().expect("client");
        let error = client
            .send(raw_request(format!("{base}/test"), b"{}"))
            .await
            .expect_err("a 429 is an API error");
        match error {
            ProviderError::Api {
                status, headers, ..
            } => {
                assert_eq!(status, 429);
                assert!(
                    headers.len() <= 32,
                    "the header cap still holds, got {} headers",
                    headers.len()
                );
                assert!(
                    headers
                        .iter()
                        .any(|(name, value)| name == "retry-after" && value == "7"),
                    "retry-after (the 40th header) must be kept, got: {headers:?}"
                );
                assert!(
                    headers
                        .iter()
                        .any(|(name, _)| name == "anthropic-ratelimit-requests-reset"),
                    "rate-limit reset headers must be kept, got: {headers:?}"
                );
                assert!(
                    headers
                        .iter()
                        .any(|(name, _)| name.starts_with("x-filler-")),
                    "remaining slots are filled with other headers, got: {headers:?}"
                );
            }
            other => panic!("expected ProviderError::Api, got {other:?}"),
        }
    }

    /// Every header name `rate_limit_reset_at` in
    /// `crates/llm-proxy-engine/src/classification.rs` reads: `retry-after`
    /// exactly, or any name containing both `ratelimit` and `reset` (the
    /// Anthropic `anthropic-ratelimit-*-reset` and OpenAI/OpenRouter
    /// `x-ratelimit-reset*` / `x-ratelimit-*-reset` forms).
    const CLASSIFICATION_HEADERS: [&str; 7] = [
        "retry-after",
        "anthropic-ratelimit-requests-reset",
        "anthropic-ratelimit-tokens-reset",
        "x-ratelimit-reset-requests",
        "x-ratelimit-requests-reset",
        "x-ratelimit-reset",
        "x-ratelimit-reset-tokens",
    ];

    /// A 429 carrying forty filler headers, then every header name the
    /// engine classification reads (see the test below).
    async fn classification_headers_error_handler() -> impl IntoResponse {
        let mut headers = HeaderMap::new();
        for index in 0..40 {
            let name =
                axum::http::header::HeaderName::from_bytes(format!("x-filler-{index}").as_bytes())
                    .expect("x-filler-<n> is a valid header name");
            headers.insert(name, axum::http::HeaderValue::from_static("v"));
        }
        for name in CLASSIFICATION_HEADERS {
            let parsed = axum::http::header::HeaderName::from_bytes(name.as_bytes())
                .expect("classification header names are valid");
            headers.insert(parsed, axum::http::HeaderValue::from_static("7"));
        }
        (StatusCode::TOO_MANY_REQUESTS, headers, "upstream error")
    }

    /// Follow-up 5: ties `error_headers` prioritisation to the engine.
    /// The hard-coded names are every header `rate_limit_reset_at` in
    /// `crates/llm-proxy-engine/src/classification.rs` reads: `retry-after`
    /// exactly, or any name containing both `ratelimit` and `reset` (the
    /// Anthropic `anthropic-ratelimit-*-reset` and OpenAI/OpenRouter
    /// `x-ratelimit-reset*` / `x-ratelimit-*-reset` forms). When that
    /// file's matching rule gains a name, add it here: this test then
    /// fails if the transport stops prioritising it.
    #[tokio::test]
    async fn every_classification_header_survives_a_header_heavy_error_response() {
        let app = Router::new().route("/test", post(classification_headers_error_handler));
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new().expect("client");
        let error = client
            .send(raw_request(format!("{base}/test"), b"{}"))
            .await
            .expect_err("a 429 is an API error");
        match error {
            ProviderError::Api {
                status, headers, ..
            } => {
                assert_eq!(status, 429);
                assert!(
                    headers.len() <= 32,
                    "the header cap still holds, got {} headers",
                    headers.len()
                );
                for expected in CLASSIFICATION_HEADERS {
                    assert!(
                        headers.iter().any(|(name, _)| name == expected),
                        "{expected} is read by the engine classification and must \
                         survive error_headers behind 40 filler headers, got: {headers:?}"
                    );
                    assert!(
                        is_retry_advice_header(expected),
                        "{expected} must be classified as retry advice by the transport"
                    );
                }
            }
            other => panic!("expected ProviderError::Api, got {other:?}"),
        }
    }

    /// T5 regression: after the idle timeout yields its error, the stream
    /// is terminal — polling again must return `None`, never a second
    /// error or a late data chunk.
    #[tokio::test]
    async fn idle_timeout_error_is_terminal_for_the_stream() {
        let app = Router::new().route("/test", post(stalling_handler));
        let base = start_test_server(app).await;
        let client = ProxyClient::try_new()
            .expect("client")
            .with_stream_idle_timeout(Duration::from_millis(100));
        let req = ProxyRequest {
            url: format!("{base}/test"),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };
        let mut stream = client.send_stream(req).await.expect("stream opens");
        let first = stream.next().await.expect("first chunk arrives");
        assert!(first.is_ok(), "first chunk should be Ok: {first:?}");

        let second = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("the idle timeout must fire");
        match second {
            Some(Err(error)) => assert!(
                error.to_string().contains("stalled"),
                "the idle error names the stall, got: {error}"
            ),
            other => panic!("expected the idle-timeout error, got {other:?}"),
        }

        let third = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("a fused stream answers `None` immediately after the error");
        assert!(
            third.is_none(),
            "after the timeout error the stream must be terminal, got {third:?}"
        );
        let fourth = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("a fused stream stays terminated");
        assert!(
            fourth.is_none(),
            "the stream stays terminal, got {fourth:?}"
        );
    }

    /// T5: `IdleTimeoutStream` reports itself terminated after the idle
    /// error, and an inner error is terminal too — a late chunk queued
    /// behind it is never observed.
    #[tokio::test]
    async fn idle_timeout_stream_is_fused_after_any_error() {
        use futures::stream::FusedStream;
        let pending: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>> =
            Box::pin(futures::stream::pending());
        let mut stream = IdleTimeoutStream::new(pending, Duration::from_millis(10));
        assert!(!stream.is_terminated(), "a fresh stream is not terminated");
        let first = stream.next().await.expect("the idle error is yielded once");
        assert!(
            first
                .as_ref()
                .is_err_and(|error| error.to_string().contains("stalled")),
            "the first outcome is the idle error, got {first:?}"
        );
        assert!(
            stream.is_terminated(),
            "the idle error terminates the stream"
        );
        assert!(
            stream.next().await.is_none(),
            "no second outcome is observable"
        );
        assert!(stream.next().await.is_none(), "the stream stays terminated");

        let inner_error = ProviderError::Http {
            message: "inner failure".to_owned(),
            timeout: false,
            redirect: false,
        };
        let after_error: Pin<Box<dyn Stream<Item = Result<Bytes, ProviderError>> + Send>> =
            Box::pin(futures::stream::iter(vec![
                Err(inner_error),
                Ok(Bytes::from_static(b"late")),
            ]));
        let mut stream = IdleTimeoutStream::new(after_error, Duration::from_secs(60));
        let first = stream
            .next()
            .await
            .expect("the inner error is yielded once");
        assert!(
            first
                .as_ref()
                .is_err_and(|error| error.to_string().contains("inner failure")),
            "the first outcome is the inner error, got {first:?}"
        );
        assert!(
            stream.is_terminated(),
            "an inner error terminates the stream"
        );
        assert!(
            stream.next().await.is_none(),
            "the chunk queued behind the error must never be observed"
        );
    }

    /// An upstream that accepts the request, then delays its response headers:
    /// separates a first-byte deadline that must fire from one that must not.
    async fn slow_headers_handler() -> axum::response::Response {
        tokio::time::sleep(Duration::from_millis(300)).await;
        (StatusCode::OK, "late").into_response()
    }

    fn timed_out_request(base: &str) -> ProxyRequest {
        ProxyRequest {
            url: format!("{base}/test"),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        }
    }

    /// BUG-14 / backlog 8 regression: the first-byte deadline comes from
    /// `[server.upstream_timeouts]` via `try_with_timeouts`, not the fixed
    /// 60-second constant — a client built with a sub-second first-byte
    /// budget must fail against an upstream that answers late, while one with
    /// a generous budget gets the same upstream's answer.
    #[tokio::test]
    async fn a_configured_first_byte_deadline_governs_the_send() {
        let app = Router::new().route("/test", post(slow_headers_handler));
        let base = start_test_server(app).await;

        let tight = llm_proxy_core::UpstreamTimeoutsConfig {
            connect: Duration::from_secs(5),
            first_byte: Duration::from_millis(80),
            idle: Duration::from_secs(5),
            total: None,
        };
        let client = ProxyClient::try_with_timeouts(&tight)
            .expect("client with a tight first-byte budget builds");
        let error = client
            .send(timed_out_request(&base))
            .await
            .expect_err("the configured first-byte deadline must fire");
        assert!(
            error.is_timeout(),
            "a late answer under a tight first-byte budget is a timeout, got {error:?}"
        );

        let generous = llm_proxy_core::UpstreamTimeoutsConfig {
            connect: Duration::from_secs(5),
            first_byte: Duration::from_secs(10),
            idle: Duration::from_secs(5),
            total: None,
        };
        let client = ProxyClient::try_with_timeouts(&generous)
            .expect("client with a generous first-byte budget builds");
        let body = client
            .send(timed_out_request(&base))
            .await
            .expect("the same late answer arrives under a generous budget");
        assert_eq!(body, bytes::Bytes::from_static(b"late"));
    }

    async fn partial_disconnect_handler() -> axum::response::Response {
        let stream = futures::stream::unfold(0u32, |i| async move {
            if i >= 2 {
                None
            } else {
                let chunk = format!("data: chunk {}\n\n", i);
                Some((
                    Ok::<_, std::convert::Infallible>(bytes::Bytes::from(chunk)),
                    i + 1,
                ))
            }
        });
        (
            StatusCode::OK,
            [("Content-Type", "text/event-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    }

    #[tokio::test]
    async fn upstream_disconnect_ends_stream_gracefully() {
        let app = Router::new().route("/test", post(partial_disconnect_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let mut stream = client.send_stream(req).await.unwrap();
        let mut chunks = Vec::new();
        while let Some(item) = stream.next().await {
            match item {
                Ok(bytes) => chunks.push(bytes),
                Err(e) => {
                    panic!("unexpected mid-stream error: {:?}", e);
                }
            }
        }
        assert!(
            !chunks.is_empty(),
            "Expected at least one chunk before upstream disconnect"
        );
        let combined = chunks.concat();
        let all_text = String::from_utf8_lossy(&combined);
        assert!(all_text.contains("chunk 0"), "Should have received chunk 0");
        assert!(all_text.contains("chunk 1"), "Should have received chunk 1");
    }

    async fn mid_stream_error_handler() -> axum::response::Response {
        let stream = futures::stream::iter(vec![
            Ok::<_, std::convert::Infallible>(bytes::Bytes::from("data: first\n\n")),
            Ok::<_, std::convert::Infallible>(bytes::Bytes::from("data: second\n\n")),
        ]);
        (
            StatusCode::OK,
            [("Content-Type", "text/event-stream")],
            Body::from_stream(stream),
        )
            .into_response()
    }

    #[tokio::test]
    async fn stream_collects_all_chunks_then_ends() {
        let app = Router::new().route("/test", post(mid_stream_error_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: true,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let mut stream = client.send_stream(req).await.unwrap();
        let mut all_data = Vec::new();
        while let Some(item) = stream.next().await {
            let bytes = item.expect("chunk should be Ok");
            all_data.push(bytes);
        }
        assert_eq!(all_data.len(), 2, "Expected exactly 2 chunks");
        assert!(String::from_utf8_lossy(&all_data[0]).contains("first"));
        assert!(String::from_utf8_lossy(&all_data[1]).contains("second"));
    }

    #[tokio::test]
    async fn empty_url_returns_http_error() {
        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: String::new(),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let err = client.send(req).await.unwrap_err();
        match err {
            ProviderError::Http { .. } => {}
            other => panic!(
                "expected ProviderError::Http for empty URL, got: {:?}",
                other
            ),
        }
    }

    #[tokio::test]
    async fn large_body_sent_successfully() {
        let app = axum::Router::new()
            .route("/test", post(echo_handler))
            .layer(axum::extract::DefaultBodyLimit::max(10 * 1024 * 1024));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let large_body = "x".repeat(5 * 1024 * 1024);
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: large_body.clone().into_bytes(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains(&large_body),
            "Response must echo the full large body back"
        );
    }

    fn prod_source() -> &'static str {
        let source = include_str!("client.rs");
        source
            .split_once("#[cfg(test)]")
            .map(|(prod, _)| prod)
            .unwrap_or(source)
    }

    #[test]
    fn transport_source_no_endpoint_classification() {
        let source = prod_source();
        assert!(
            !source.contains("EndpointType"),
            "client.rs must not mention EndpointType"
        );
        assert!(
            !source.contains("classify_endpoint"),
            "client.rs must not mention classify_endpoint"
        );
    }

    #[test]
    fn transport_source_no_provider_model() {
        let source = prod_source();
        assert!(
            !source.contains("OpenCodeClient"),
            "client.rs must not mention OpenCodeClient"
        );
        assert!(
            !source.contains("opencode_go"),
            "client.rs must not mention provider names"
        );
        assert!(
            !source.contains("opencode_zen"),
            "client.rs must not mention provider names"
        );
        assert!(
            !source.contains("is_anthropic_model"),
            "client.rs must not mention model classification"
        );
        assert!(
            !source.contains("is_gemini_model"),
            "client.rs must not mention model classification"
        );
        assert!(
            !source.contains("is_responses_model"),
            "client.rs must not mention model classification"
        );
    }

    #[test]
    fn transport_source_no_protocol_import() {
        let source = prod_source();
        assert!(
            !source.contains("llm_proxy_protocol"),
            "transport.rs must not import llm_proxy_protocol"
        );
    }

    #[test]
    fn egress_proxy_client_builds_for_each_supported_scheme() {
        for url in [
            "socks5h://tunnel.example.com:1080",
            "socks5://127.0.0.1:1080",
            "http://proxy.internal:3128",
            "https://proxy.internal:8443",
            "SOCKS5H://tunnel.example.com:1080",
            "http://user:pass@proxy.internal:3128",
            "socks5h://tunnel.example.com",
        ] {
            let client = ProxyClient::try_with_egress_proxy(url)
                .unwrap_or_else(|e| panic!("egress proxy {url} must build: {e}"));
            assert_eq!(
                client.stream_idle_timeout, DEFAULT_STREAM_IDLE_TIMEOUT,
                "egress client must keep the default stream idle timeout"
            );
            assert_eq!(
                client.upstream_headers_timeout,
                llm_proxy_core::UpstreamTimeoutsConfig::default().first_byte,
                "egress client must keep the default headers timeout"
            );
        }
    }

    #[test]
    fn egress_proxy_client_rejects_unsupported_or_malformed_urls() {
        for url in [
            "ftp://proxy:21",
            "socks4://127.0.0.1:1080",
            "127.0.0.1:1080",
            "socks5h://",
            "",
        ] {
            let err = ProxyClient::try_with_egress_proxy(url)
                .expect_err(&format!("egress proxy {url:?} must be rejected"));
            assert!(
                matches!(err, ProviderError::InvalidConfig(_)),
                "egress proxy {url:?} must be InvalidConfig, got {err:?}"
            );
        }
    }

    async fn absolute_target_echo_handler(uri: axum::http::Uri) -> String {
        uri.to_string()
    }

    #[test]
    fn egress_proxy_client_debug_does_not_print_the_proxy() {
        let client = ProxyClient::try_with_egress_proxy("socks5h://debug-secret-host.invalid:1080")
            .expect("builds");
        let debug = format!("{client:?}");
        assert!(
            !debug.contains("debug-secret-host.invalid"),
            "ProxyClient Debug must not print the egress proxy: {debug}"
        );
    }

    #[tokio::test]
    async fn egress_proxy_client_sends_requests_through_the_proxy() {
        let app = Router::new().route("/v1/test", post(absolute_target_echo_handler));
        let proxy_base = start_test_server(app).await;

        let client =
            ProxyClient::try_with_egress_proxy(&proxy_base).expect("http egress proxy builds");
        let req = ProxyRequest {
            url: "http://egress-upstream.invalid/v1/test".to_owned(),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: br#"{"hello":"world"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.expect("request via proxy succeeds");
        let text = String::from_utf8_lossy(&resp);
        assert!(
            text.contains("http://egress-upstream.invalid/v1/test"),
            "the proxy must receive the absolute-form upstream target, got: {text}"
        );
    }

    async fn read_exact(stream: &mut tokio::net::TcpStream, buf: &mut [u8]) -> std::io::Result<()> {
        use tokio::io::AsyncReadExt;
        let mut filled = 0;
        while filled < buf.len() {
            let n = stream.read(&mut buf[filled..]).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "socks test client closed early",
                ));
            }
            filled += n;
        }
        Ok(())
    }

    async fn serve_one_socks5_connect(
        listener: tokio::net::TcpListener,
        upstream: std::net::SocketAddr,
        destination_tx: tokio::sync::oneshot::Sender<String>,
    ) {
        use tokio::io::AsyncWriteExt;
        let (mut sock, _peer) = listener.accept().await.expect("socks client connects");

        let mut head = [0u8; 2];
        read_exact(&mut sock, &mut head).await.expect("greeting");
        let mut methods = vec![0u8; head[1] as usize];
        read_exact(&mut sock, &mut methods).await.expect("methods");
        sock.write_all(&[0x05, 0x00]).await.expect("auth reply");

        let mut req_head = [0u8; 4];
        read_exact(&mut sock, &mut req_head)
            .await
            .expect("request head");
        assert_eq!(req_head[1], 0x01, "expected CONNECT");
        let addr_len = match req_head[3] {
            0x01 => 4,
            0x04 => 16,
            0x03 => {
                let mut len = [0u8; 1];
                read_exact(&mut sock, &mut len)
                    .await
                    .expect("domain length");
                len[0] as usize
            }
            other => panic!("unknown SOCKS address type {other}"),
        };
        let mut addr_bytes = vec![0u8; addr_len];
        read_exact(&mut sock, &mut addr_bytes)
            .await
            .expect("address");
        let mut port = [0u8; 2];
        read_exact(&mut sock, &mut port).await.expect("port");
        let destination = if req_head[3] == 0x03 {
            String::from_utf8(addr_bytes).expect("domain is UTF-8")
        } else {
            format!("{}-byte address", addr_bytes.len())
        };

        let up_port = upstream.port().to_be_bytes();
        sock.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, up_port[0], up_port[1]])
            .await
            .expect("connect reply");

        destination_tx
            .send(destination)
            .expect("test holds the receiver");

        let up = tokio::net::TcpStream::connect(upstream)
            .await
            .expect("connect to upstream");
        let (mut client_read, mut client_write) = sock.into_split();
        let (mut up_read, mut up_write) = up.into_split();
        let a = tokio::spawn(async move { tokio::io::copy(&mut client_read, &mut up_write).await });
        let b = tokio::spawn(async move { tokio::io::copy(&mut up_read, &mut client_write).await });
        let (_, _) = tokio::join!(a, b);
    }

    #[tokio::test]
    async fn socks5h_egress_delivers_the_hostname_to_the_proxy_tunnel() {
        let app = Router::new().route("/socks-test", post(echo_handler));
        let upstream_base = start_test_server(app).await;
        let upstream_addr: std::net::SocketAddr = upstream_base
            .trim_start_matches("http://")
            .parse()
            .expect("upstream addr");

        let socks_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socks_addr = socks_listener.local_addr().unwrap();
        let (destination_tx, destination_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(serve_one_socks5_connect(
            socks_listener,
            upstream_addr,
            destination_tx,
        ));

        let client = ProxyClient::try_with_egress_proxy(&format!("socks5h://{socks_addr}"))
            .expect("socks5h egress proxy builds");
        let req = ProxyRequest {
            url: "http://egress-upstream.invalid/socks-test".to_owned(),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: br#"{"via":"socks"}"#.to_vec(),
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.expect("request via socks tunnel");
        let text = String::from_utf8_lossy(&resp);
        assert!(
            text.contains(r#""via":"socks""#),
            "the echo upstream must see the body through the tunnel, got: {text}"
        );

        let destination = destination_rx.await.expect("destination");
        assert_eq!(
            destination, "egress-upstream.invalid",
            "socks5h must deliver the unresolved hostname to the proxy"
        );
    }

    #[tokio::test]
    async fn empty_body_sent_successfully() {
        let app = Router::new().route("/test", post(echo_handler));
        let base = start_test_server(app).await;

        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: format!("{}/test", base),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let resp = client.send(req).await.unwrap();
        let text = String::from_utf8(resp).unwrap();
        assert!(
            text.contains("body: "),
            "Response must echo body field even when empty: {}",
            text
        );
    }

    #[tokio::test]
    async fn unreachable_url_returns_http_error() {
        let client = ProxyClient::try_new().expect("client");
        let req = ProxyRequest {
            url: "http://192.0.2.1:1/test".to_owned(),
            auth: AuthHeaders {
                style: AuthStyle::Bearer,
                api_key: SecretString::from("key"),
            },
            body: vec![],
            stream: false,
            extra_headers: std::collections::HashMap::new(),
            forwarded_headers: std::collections::HashMap::new(),
        };

        let result = tokio::time::timeout(Duration::from_secs(15), client.send(req)).await;
        let err = match result {
            Ok(Err(e)) => e,
            Ok(Ok(_)) => panic!("expected error for unreachable URL, got success"),
            Err(_) => panic!("test timed out waiting for connection failure"),
        };
        match err {
            ProviderError::Http { .. } => {}
            other => panic!(
                "expected ProviderError::Http for unreachable URL, got: {:?}",
                other
            ),
        }
    }
}
