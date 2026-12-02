//! The built-in pattern rule: one regex, one action per scope.

use std::sync::Arc;

use async_trait::async_trait;
use regex::Regex;

use crate::{DigestKey, GuardRule, GuardVerdict, RuleError};

/// What a match becomes under [`RuleAction::Mask`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placeholder {
    /// The same text for every match, for example `[REDACTED]`.
    Fixed(String),
    /// A placeholder derived from the matched bytes under a key
    /// ([`DigestKey::placeholder`]): the same value always becomes the same
    /// text, and different values become different ones.
    Digest(Arc<DigestKey>),
}

/// What the rule does on a match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleAction {
    /// Refuse the request or response.
    Deny,
    /// Log that the rule matched, with the rule's label and the number of
    /// matches but never the matched text, and change nothing.
    Warn,
    /// Replace the match with a placeholder (masking guards).
    Mask {
        /// The placeholder a match becomes.
        placeholder: Placeholder,
    },
}

/// Which texts the rule sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleScope {
    /// Request texts only (prompts).
    Requests,
    /// Response texts only.
    Responses,
    /// Both sides.
    Both,
}

/// A regex rule: matches on request texts, response texts or both, and
/// denies, warns or masks. The last argument of every constructor is the
/// rejection a deny rule answers with and the label a warn rule logs under.
#[derive(Debug, Clone)]
pub struct PatternRule {
    pattern: Arc<Regex>,
    action: RuleAction,
    scope: RuleScope,
    reason: String,
}

impl PatternRule {
    /// A deny rule matching `pattern` on both sides, rejecting with
    /// `reason`.
    ///
    /// # Errors
    ///
    /// [`RuleError`] when the pattern does not compile.
    pub fn deny(pattern: &str, reason: &str) -> Result<Self, RuleError> {
        Self::new(pattern, RuleAction::Deny, RuleScope::Both, reason)
    }

    /// A mask rule replacing matches on both sides with the fixed
    /// `placeholder`, taken literally: a `$` in it is a dollar sign, not a
    /// capture group.
    ///
    /// # Errors
    ///
    /// [`RuleError`] when the pattern does not compile.
    pub fn mask(pattern: &str, placeholder: &str) -> Result<Self, RuleError> {
        Self::new(
            pattern,
            RuleAction::Mask {
                placeholder: Placeholder::Fixed(placeholder.to_owned()),
            },
            RuleScope::Both,
            "masked by pattern rule",
        )
    }

    /// A rule with every knob.
    ///
    /// # Errors
    ///
    /// [`RuleError`] when the pattern does not compile.
    pub fn new(
        pattern: &str,
        action: RuleAction,
        scope: RuleScope,
        reason: &str,
    ) -> Result<Self, RuleError> {
        Ok(Self {
            pattern: Arc::new(
                Regex::new(pattern)
                    .map_err(|error| RuleError(format!("pattern {pattern:?}: {error}")))?,
            ),
            action,
            scope,
            reason: reason.to_owned(),
        })
    }

    fn verdict(&self, text: &str) -> GuardVerdict {
        match &self.action {
            RuleAction::Deny => {
                if self.pattern.is_match(text) {
                    GuardVerdict::Reject(self.reason.clone())
                } else {
                    GuardVerdict::Allow
                }
            }
            RuleAction::Warn => {
                let hits = self.pattern.find_iter(text).count();
                if hits > 0 {
                    tracing::warn!(
                        rule = %self.reason,
                        hits,
                        "guardrail rule matched; the text passes unchanged"
                    );
                }
                GuardVerdict::Allow
            }
            RuleAction::Mask { placeholder } => {
                if !self.pattern.is_match(text) {
                    return GuardVerdict::Allow;
                }
                let masked = match placeholder {
                    Placeholder::Fixed(fixed) => self
                        .pattern
                        .replace_all(text, regex::NoExpand(fixed))
                        .into_owned(),
                    Placeholder::Digest(key) => self
                        .pattern
                        .replace_all(text, |captures: &regex::Captures<'_>| {
                            let matched = captures.get(0).map_or("", |m| m.as_str());
                            key.placeholder(matched.as_bytes())
                        })
                        .into_owned(),
                };
                GuardVerdict::Mask(masked)
            }
        }
    }
}

#[async_trait]
impl GuardRule for PatternRule {
    async fn check_request_text(&self, text: &str) -> Result<GuardVerdict, RuleError> {
        Ok(match self.scope {
            RuleScope::Responses => GuardVerdict::Allow,
            _ => self.verdict(text),
        })
    }

    async fn check_response_text(&self, text: &str) -> Result<GuardVerdict, RuleError> {
        Ok(match self.scope {
            RuleScope::Requests => GuardVerdict::Allow,
            _ => self.verdict(text),
        })
    }
}
