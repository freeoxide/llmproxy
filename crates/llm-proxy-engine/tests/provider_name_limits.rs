//! The engine path validator's length boundary through the public API
//! (R-21): a 64-character provider name is accepted and a 65-character
//! one is rejected, matching the limit config load enforces.

#![cfg(test)]

#[test]
fn a_64_character_provider_name_is_accepted_and_65_is_rejected() {
    llm_proxy_engine::validate_provider_name(&"a".repeat(64))
        .expect("a 64-character provider name is accepted");
    let rejected = llm_proxy_engine::validate_provider_name(&"a".repeat(65))
        .expect_err("a 65-character provider name exceeds the 64-character limit");
    assert!(
        matches!(
            rejected,
            llm_proxy_engine::EngineError::InvalidProviderName(_)
        ),
        "expected InvalidProviderName for 65 characters, got {rejected:?}"
    );
}
