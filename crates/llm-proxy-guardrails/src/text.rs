//! Walking the text of core requests and responses, and masking it in
//! place. Text lives in `CoreContent::Text` blocks (system, message
//! content, the content nested in tool results, response content). Nothing
//! else is touched: thinking blocks are bound to a signature, tool-call
//! input is an argument object, and images, documents and opaque blocks are
//! provider JSON.

use llm_proxy_protocol::core::{CoreContent, CoreRequest, CoreResponse};

/// Every text block of a request, in order: system prompt texts, then each
/// message's content texts, those nested in tool results included.
pub fn request_texts(request: &CoreRequest) -> impl Iterator<Item = String> {
    request
        .system
        .iter()
        .chain(
            request
                .messages
                .iter()
                .flat_map(|message| message.content.iter()),
        )
        .flat_map(texts_of)
}

/// Every text block of a completed response.
pub fn response_texts(response: &CoreResponse) -> impl Iterator<Item = String> {
    response.content.iter().flat_map(texts_of)
}

fn texts_of(content: &CoreContent) -> Vec<String> {
    fn walk(content: &CoreContent, out: &mut Vec<String>) {
        match content {
            CoreContent::Text { text, .. } => out.push(text.clone()),
            CoreContent::ToolResult { content, .. } => {
                for nested in content {
                    walk(nested, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(content, &mut out);
    out
}

/// Rewrites every request text in place for which `mask` returns a
/// replacement: the texts [`request_texts`] lists, nothing else. `mask`
/// receives the text by value (rules may need to rebuild it) and its answer
/// replaces the block verbatim; a `None` answer leaves the block alone. The
/// walk stops at the first rule failure, surfacing the error so the caller's
/// fail policy decides what a broken rule means.
pub async fn mask_request_texts<F, Fut, E>(request: &mut CoreRequest, mut mask: F) -> Result<(), E>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, E>>,
{
    for text in request_text_slots(request) {
        rewrite(text, &mut mask).await?;
    }
    Ok(())
}

fn content_text_slots<'a>(contents: &'a mut [CoreContent], out: &mut Vec<&'a mut String>) {
    for content in contents {
        match content {
            CoreContent::Text { text, .. } => out.push(text),
            CoreContent::ToolResult { content, .. } => content_text_slots(content, out),
            _ => {}
        }
    }
}

fn request_text_slots(request: &mut CoreRequest) -> Vec<&mut String> {
    let mut out = Vec::new();
    content_text_slots(&mut request.system, &mut out);
    for message in &mut request.messages {
        content_text_slots(&mut message.content, &mut out);
    }
    out
}

/// Rewrites every response content text in place for which `mask`
/// returns a replacement, stopping at the first rule failure (see
/// [`mask_request_texts`]).
pub async fn mask_response_texts<F, Fut, E>(
    response: &mut CoreResponse,
    mut mask: F,
) -> Result<(), E>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, E>>,
{
    let mut slots = Vec::new();
    content_text_slots(&mut response.content, &mut slots);
    for text in slots {
        rewrite(text, &mut mask).await?;
    }
    Ok(())
}

async fn rewrite<F, Fut, E>(text: &mut String, mask: &mut F) -> Result<(), E>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, E>>,
{
    // The rule receives the text by value (it may rebuild it), but a `None`
    // answer means "leave this block alone" — the original must survive,
    // not be emptied by the hand-off.
    let offered = text.clone();
    if let Some(redacted) = mask(offered).await? {
        *text = redacted;
    }
    Ok(())
}
