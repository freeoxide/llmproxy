//! llm-proxy-transport: HTTP egress for the proxy — the pooled upstream
//! client, redirect and timeout policy, forward-proxy (egress) support, and
//! model discovery. It sends [`ProxyRequest`]s produced by the
//! `llm-proxy-adapters` codecs and knows nothing about protocol fields.

#![deny(missing_docs)]

/// Protocol-neutral HTTP client for upstream providers.
mod client;
/// Provider model discovery client and parsers.
mod discovery;

pub use client::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_STREAM_IDLE_TIMEOUT, ProxyClient, UpstreamResponse,
};
pub use discovery::DiscoveryClient;
