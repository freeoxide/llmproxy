//! Token counting utilities.
//!
//! Provides a [`Counter`](crate::Counter) that counts tokens with a real BPE
//! tokenizer (`tiktoken`) for known OpenAI model ids and falls back to a
//! character heuristic (~4 chars/token) for everything else. BPE ranks are
//! bundled at compile time, so counting is offline-safe.

// Crate-visible so the crate root can re-export their public items directly;
// nothing under `token` is public by path.
pub(crate) mod counter;
#[cfg(feature = "tiktoken")]
pub(crate) mod tiktoken;
pub(crate) mod tokenizer;
