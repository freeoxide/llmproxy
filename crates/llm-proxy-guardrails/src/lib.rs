//! The optional guardrail set (plan 09 step 4, audit conflict 9): guards
//! that declare when they run and how they fail, instead of one hardcoded
//! hook.
//!
//! - Every [`Guardrail`] declares a [`GuardMode`] — [`PreCall`](GuardMode)
//!   (requests only, before egress), [`PostHoc`](GuardMode) (completed
//!   responses only) or [`Buffered`](GuardMode) (both, with masking) —
//!   and a [`FailPolicy`] for its own failures: [`Open`](FailPolicy)
//!   serves the request and logs, [`Closed`](FailPolicy) refuses it.
//! - Masking replaces rule matches with placeholders in request texts and
//!   response content, through the engine's
//!   [`Guard::transform_request`](llm_proxy_engine::Guard::transform_request)
//!   and
//!   [`Guard::transform_response`](llm_proxy_engine::Guard::transform_response).
//!   A placeholder is a fixed string or a digest of the matched bytes under
//!   a [`DigestKey`], so the same value always becomes the same text.
//! - A rule sees text blocks only: system prompts, message content, the
//!   content of tool results and response text. Thinking blocks, tool-call
//!   input, images, documents and opaque blocks are never read or changed.
//! - A match can straddle two stream chunks, and this crate does not yet
//!   carry per-request masking state, so **a masking guard rejects
//!   streaming requests instead of masking them unsafely** — the plan 09
//!   rule. Deny-only guards let streams through.
//!
//! The crate is opt-in. The engine never depends on it; the server takes it
//! behind its `guardrails` feature, which builds the guards that
//! `[server.guardrails]` configures, and the daemon and the SDK forward that
//! feature. An embedder can also add its own guards through
//! [`EngineBuilder::guard`](llm_proxy_engine::EngineBuilder::guard).

#![deny(missing_docs)]

mod digest;
mod pattern;
mod text;

pub use digest::{DigestError, DigestKey};
pub use pattern::{PatternRule, Placeholder, RuleAction, RuleScope};
pub use text::{mask_request_texts, mask_response_texts, request_texts, response_texts};

use std::sync::Arc;

use async_trait::async_trait;
use llm_proxy_engine::{EngineError, Guard, GuardDecision};
use llm_proxy_protocol::core::{CoreRequest, CoreResponse};

/// When a guard runs (audit conflict 9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GuardMode {
    /// Before egress: inspects (and may reject) the request only.
    PreCall,
    /// After completion: inspects (and may reject or mask) the response
    /// only. Streams skip the guard's verdict — a PostHoc rule that must
    /// see every output belongs in [`GuardMode::Buffered`].
    PostHoc,
    /// Both sides, with masking: the request is redacted before egress
    /// and the completed response before the client sees it. Streaming
    /// requests are rejected (see the module docs).
    #[default]
    Buffered,
}

/// What a guard does when its own machinery fails (a broken pattern, an
/// unreachable checker): serve the request anyway, or refuse it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailPolicy {
    /// Serve the request and log the guard failure: availability over
    /// safety.
    Open,
    /// Refuse the request: safety over availability.
    #[default]
    Closed,
}

/// A rule failure: the guard's machinery broke (as opposed to a verdict).
#[derive(Debug, thiserror::Error)]
#[error("guard rule failed: {0}")]
pub struct RuleError(pub String);

/// What a rule decided about one piece of text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardVerdict {
    /// The text may pass unchanged.
    Allow,
    /// The request or response is refused; the message reaches the client
    /// as the rejection reason.
    Reject(String),
    /// The text passes with matches replaced: the value is the redacted
    /// form of the whole input text.
    Mask(String),
}

/// The pluggable rule behind a [`Guardrail`]. Rules are pure functions of
/// text; modes, stream policies and failure handling are the wrapper's.
#[async_trait]
pub trait GuardRule: std::fmt::Debug + Send + Sync {
    /// Judge one request text (prompt, system, message contents).
    async fn check_request_text(&self, text: &str) -> Result<GuardVerdict, RuleError>;

    /// Judge one response text (content blocks).
    async fn check_response_text(&self, text: &str) -> Result<GuardVerdict, RuleError>;
}

/// One guardrail: a [`GuardRule`] plus its declared mode and fail policy,
/// implementing the engine's [`Guard`].
#[derive(Debug)]
pub struct Guardrail {
    rule: Arc<dyn GuardRule>,
    mode: GuardMode,
    fail_policy: FailPolicy,
}

impl Guardrail {
    /// A deny-only guard: it never rewrites text, so streams may pass.
    #[must_use]
    pub fn deny_only(rule: Arc<dyn GuardRule>, fail_policy: FailPolicy) -> Self {
        Self {
            rule,
            mode: GuardMode::PreCall,
            fail_policy,
        }
    }

    /// A masking guard ([`GuardMode::Buffered`]): both sides are checked
    /// and redacted, and streaming requests are rejected rather than
    /// masked unsafely across chunks.
    #[must_use]
    pub fn masking(rule: Arc<dyn GuardRule>, fail_policy: FailPolicy) -> Self {
        Self {
            rule,
            mode: GuardMode::Buffered,
            fail_policy,
        }
    }

    /// A post-hoc guard: completed responses only.
    #[must_use]
    pub fn post_hoc(rule: Arc<dyn GuardRule>, fail_policy: FailPolicy) -> Self {
        Self {
            rule,
            mode: GuardMode::PostHoc,
            fail_policy,
        }
    }

    /// The declared mode.
    #[must_use]
    pub fn mode(&self) -> GuardMode {
        self.mode
    }

    /// The declared fail policy.
    #[must_use]
    pub fn fail_policy(&self) -> FailPolicy {
        self.fail_policy
    }

    /// Applies the fail policy to a rule failure.
    fn rule_failure(&self, error: &RuleError) -> Result<GuardDecision, EngineError> {
        match self.fail_policy {
            FailPolicy::Open => {
                tracing::warn!(%error, "guard rule failed; failing open");
                Ok(GuardDecision::Allow)
            }
            FailPolicy::Closed => Err(EngineError::Internal(format!(
                "guard failed closed: {error}"
            ))),
        }
    }
}

#[async_trait]
impl Guard for Guardrail {
    async fn inspect_request(&self, request: &CoreRequest) -> Result<GuardDecision, EngineError> {
        if self.mode == GuardMode::PostHoc {
            return Ok(GuardDecision::Allow);
        }
        // The plan 09 rule: masking across stream chunks needs placeholder
        // handling this crate does not have, so a Buffered guard rejects
        // streaming requests instead of masking them unsafely. Deny-only
        // guards need no cross-chunk state and let streams through.
        if self.mode == GuardMode::Buffered && request.stream {
            return Ok(GuardDecision::Reject(
                "a masking guardrail is active and cannot redact streamed \
                 responses safely across chunk boundaries; retry with \
                 stream: false"
                    .to_owned(),
            ));
        }
        for text in request_texts(request) {
            let text_owned = text;
            match self.rule.check_request_text(&text_owned).await {
                Ok(GuardVerdict::Allow) => {}
                Ok(GuardVerdict::Reject(message)) => {
                    return Ok(GuardDecision::Reject(message));
                }
                Ok(GuardVerdict::Mask(_)) => {}
                Err(error) => return self.rule_failure(&error),
            }
        }
        Ok(GuardDecision::Allow)
    }

    fn may_transform_request(&self) -> bool {
        self.mode == GuardMode::Buffered
    }

    async fn transform_request(&self, request: &mut CoreRequest) -> Result<(), EngineError> {
        if self.mode != GuardMode::Buffered {
            return Ok(());
        }
        mask_request_texts(request, |text| async {
            let text_owned = text;
            match self.rule.check_request_text(&text_owned).await {
                Ok(GuardVerdict::Mask(redacted)) => Some(redacted),
                // inspect_request already vetted the request; a rule that
                // flips between the two passes leaves the text alone (the
                // inspect pass fails closed on rejections).
                Ok(_) => None,
                Err(error) => {
                    tracing::warn!(%error, "guard mask pass failed; failing open on text");
                    None
                }
            }
        })
        .await;
        Ok(())
    }

    async fn inspect_response(
        &self,
        response: &CoreResponse,
    ) -> Result<GuardDecision, EngineError> {
        if self.mode == GuardMode::PreCall {
            return Ok(GuardDecision::Allow);
        }
        for text in response_texts(response) {
            let text_owned = text;
            match self.rule.check_response_text(&text_owned).await {
                Ok(GuardVerdict::Allow) => {}
                Ok(GuardVerdict::Reject(message)) => {
                    return Ok(GuardDecision::Reject(message));
                }
                Ok(GuardVerdict::Mask(_)) => {}
                Err(error) => return self.rule_failure(&error),
            }
        }
        Ok(GuardDecision::Allow)
    }

    async fn transform_response(&self, response: &mut CoreResponse) -> Result<(), EngineError> {
        if self.mode != GuardMode::Buffered {
            return Ok(());
        }
        mask_response_texts(response, |text| async {
            let text_owned = text;
            match self.rule.check_response_text(&text_owned).await {
                Ok(GuardVerdict::Mask(redacted)) => Some(redacted),
                Ok(_) => None,
                Err(error) => {
                    tracing::warn!(%error, "guard mask pass failed; failing open on text");
                    None
                }
            }
        })
        .await;
        Ok(())
    }
}
