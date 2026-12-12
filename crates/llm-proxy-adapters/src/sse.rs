//! Buffered SSE parser for upstream provider streams: reassembles frames split
//! across TCP chunks and handles comments, event/id fields, and multi-line data.

use std::str;

use crate::error::ProviderError;

/// A parsed SSE frame, emitted only after a blank line boundary or when
/// [`SseFramer::finish`] is called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseFrame {
    /// Optional `event:` field value.
    pub event: Option<String>,
    /// Optional `id:` field value.
    pub id: Option<String>,
    /// Collected `data:` field value(s), joined with `\n` for multi-line data.
    pub data: String,
}

/// Default ceiling on the framer's byte buffer and on a single frame's
/// accumulated `data:` payload; exceeding either yields [`ProviderError::SseFraming`].
pub const DEFAULT_MAX_BUFFER_BYTES: usize = 1024 * 1024;

/// Maximum `data:` lines one frame may accumulate before the blank-line
/// boundary: a frame is one provider event, and unbounded lines are the
/// memory-amplification shape an empty `data:` line exploits.
const MAX_DATA_LINES_PER_FRAME: usize = 8192;

/// Per-line accounting overhead: each stored line costs its payload plus
/// the `String` that holds it (and the `\n` that joined wire lines), so an
/// empty `data:` line is charged like the allocation it makes.
const LINE_OVERHEAD_BYTES: usize = std::mem::size_of::<String>() + 1;

/// Buffered SSE frame parser: feed raw bytes via [`SseFramer::push_chunk`] as
/// they arrive; call [`SseFramer::finish`] at stream end to flush a partial frame.
#[derive(Debug)]
pub struct SseFramer {
    buffer: Vec<u8>,
    max_buffer_bytes: usize,
    current_event: Option<String>,
    current_id: Option<String>,
    current_data_lines: Vec<String>,
    current_data_bytes: usize,
    bom_checked: bool,
}

impl SseFramer {
    /// Create a new empty framer with the default buffer cap
    /// ([`DEFAULT_MAX_BUFFER_BYTES`]).
    pub fn new() -> Self {
        Self::with_max_buffer_bytes(DEFAULT_MAX_BUFFER_BYTES)
    }

    /// Create a new empty framer with a custom cap bounding both a single
    /// unterminated line and the accumulated `data:` payload of a single frame.
    pub fn with_max_buffer_bytes(max_buffer_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_buffer_bytes,
            current_event: None,
            current_id: None,
            current_data_lines: Vec::new(),
            current_data_bytes: 0,
            bom_checked: false,
        }
    }

    /// Feed a raw byte chunk (possibly partial lines/UTF-8) and return the
    /// frames completed at a blank-line boundary together with any framing
    /// error the chunk hit. Frames decoded before the error are returned
    /// alongside it, so a caller can forward them before failing the
    /// stream; the error is `None` on a clean chunk.
    ///
    /// Complete lines are drained before the buffer cap is applied, and
    /// the cap bounds only the unterminated remainder: a chunk larger
    /// than the cap that consists of complete small frames is accepted.
    /// Lines split on LF, CRLF, or a lone CR.
    pub fn push_chunk(&mut self, chunk: &[u8]) -> (Vec<SseFrame>, Option<ProviderError>) {
        self.buffer.extend_from_slice(chunk);
        self.strip_bom();

        let (frames, error) = self.drain_buffer(false);
        if let Some(error) = error {
            return (frames, Some(error));
        }
        if self.buffer.len() > self.max_buffer_bytes {
            return (
                frames,
                Some(ProviderError::SseFraming(format!(
                    "SSE input exceeded the {}-byte line buffer without a newline \
                     (max_buffer_bytes); aborting to avoid unbounded growth",
                    self.max_buffer_bytes
                ))),
            );
        }
        (frames, None)
    }

    /// Strip one leading UTF-8 BOM, however the opening bytes were chunked.
    /// An empty buffer (or one still a proper BOM prefix) leaves the check
    /// pending, so an empty first chunk does not disable stripping.
    fn strip_bom(&mut self) {
        if self.bom_checked || self.buffer.is_empty() {
            return;
        }
        const BOM: &[u8; 3] = &[0xEF, 0xBB, 0xBF];
        if self.buffer.starts_with(BOM) {
            self.buffer.drain(..BOM.len());
            self.bom_checked = true;
        } else if !(self.buffer.len() < BOM.len() && BOM.starts_with(&self.buffer)) {
            self.bom_checked = true;
        }
    }

    /// Flush remaining buffered data as a final frame; call when the upstream
    /// stream ends, emitting any trailing partial frame. Like push_chunk,
    /// frames decoded before an error are returned alongside it.
    pub fn finish(&mut self) -> (Vec<SseFrame>, Option<ProviderError>) {
        self.strip_bom();
        let (mut frames, error) = self.drain_buffer(true);
        if error.is_some() {
            return (frames, error);
        }
        if !self.buffer.is_empty() {
            let buffered = std::mem::take(&mut self.buffer);
            let text = match str::from_utf8(&buffered) {
                Ok(text) => text,
                Err(error) => return (frames, Some(ProviderError::from(error))),
            };
            let line = text.strip_suffix('\r').unwrap_or(text);
            if let Err(error) = self.process_line(line) {
                self.discard_current_frame();
                return (frames, Some(error));
            }
        }
        if let Some(frame) = self.take_current_frame() {
            frames.push(frame);
        }
        (frames, None)
    }

    /// Drain every complete line in the buffer with a single read cursor,
    /// draining the consumed head once at the end (never per line).
    /// 'finishing' resolves a trailing CR run at the buffer end as a
    /// terminator; otherwise it is held, since the next chunk may open
    /// with the LF that completes a CRLF. On the first error, frames
    /// decoded so far are returned with it and the partial frame is
    /// discarded so its accumulators stay bounded.
    fn drain_buffer(&mut self, finishing: bool) -> (Vec<SseFrame>, Option<ProviderError>) {
        let mut frames = Vec::new();
        let mut cursor = 0usize;
        while let Some((line_end, next)) = self.next_line_end(cursor, finishing) {
            let Some(raw_line) = self.buffer.get(cursor..line_end) else {
                break;
            };
            let line_result = str::from_utf8(raw_line).map(str::to_owned);
            cursor = next;
            let line = match line_result {
                Ok(line) => line,
                Err(error) => {
                    self.buffer.drain(..cursor);
                    self.discard_current_frame();
                    return (frames, Some(ProviderError::from(error)));
                }
            };
            if line.is_empty() {
                if let Some(frame) = self.take_current_frame() {
                    frames.push(frame);
                }
            } else if let Err(error) = self.process_line(&line) {
                self.buffer.drain(..cursor);
                self.discard_current_frame();
                return (frames, Some(error));
            }
        }
        self.buffer.drain(..cursor);
        (frames, None)
    }

    /// The end (line content) and next (after the terminator) offsets of
    /// the first line ending at or after 'from'. A run of CRs followed by
    /// LF is one CRLF ending whose terminator CR is the run's last CR, so
    /// earlier CRs stay content; a CR run not followed by LF is lone-CR
    /// endings, and the first CR ends the line. None when no complete
    /// ending is buffered yet.
    fn next_line_end(&self, from: usize, finishing: bool) -> Option<(usize, usize)> {
        let mut index = from;
        while let Some(byte) = self.buffer.get(index).copied() {
            match byte {
                b'\n' => return Some((index, index + 1)),
                b'\r' => {
                    let mut run_end = index;
                    while matches!(self.buffer.get(run_end), Some(b'\r')) {
                        run_end += 1;
                    }
                    return match self.buffer.get(run_end).copied() {
                        Some(b'\n') => Some((run_end - 1, run_end + 1)),
                        Some(_) => Some((index, index + 1)),
                        None if finishing => Some((index, index + 1)),
                        None => None,
                    };
                }
                _ => index += 1,
            }
        }
        None
    }

    /// Drops the frame being accumulated (after an error), releasing its
    /// charged bytes so the framer's memory stays bounded by the cap.
    fn discard_current_frame(&mut self) {
        self.current_event = None;
        self.current_id = None;
        self.current_data_lines.clear();
        self.current_data_bytes = 0;
    }
    fn process_line(&mut self, line: &str) -> Result<(), ProviderError> {
        if line.starts_with(':') {
            return Ok(());
        }

        if let Some(colon_pos) = line.find(':') {
            // A found ':' is always a boundary; the checked forms keep the
            // slicing rule's letter.
            let field = line.get(..colon_pos).unwrap_or(line);
            let value = line.get(colon_pos + 1..).unwrap_or("");
            let value = value.strip_prefix(' ').unwrap_or(value);

            match field {
                "event" => {
                    Self::charge_field(
                        &mut self.current_data_bytes,
                        &mut self.current_event,
                        self.max_buffer_bytes,
                        value,
                    )?;
                }
                "id" => {
                    Self::charge_field(
                        &mut self.current_data_bytes,
                        &mut self.current_id,
                        self.max_buffer_bytes,
                        value,
                    )?;
                }
                "data" => {
                    self.push_data(value)?;
                }
                _ => {}
            }
        } else {
            match line {
                "event" => {
                    Self::charge_field(
                        &mut self.current_data_bytes,
                        &mut self.current_event,
                        self.max_buffer_bytes,
                        "",
                    )?;
                }
                "id" => {
                    Self::charge_field(
                        &mut self.current_data_bytes,
                        &mut self.current_id,
                        self.max_buffer_bytes,
                        "",
                    )?;
                }
                "data" => {
                    self.push_data("")?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Store one event/id value, charging the frame's byte counter for
    /// its payload plus its String overhead. Replacing a stored value
    /// uncharges the old one: memory follows the value kept, not the
    /// number of lines seen.
    fn charge_field(
        counter: &mut usize,
        slot: &mut Option<String>,
        max_buffer_bytes: usize,
        value: &str,
    ) -> Result<(), ProviderError> {
        let charge = value.len().saturating_add(LINE_OVERHEAD_BYTES);
        let previous = slot
            .as_ref()
            .map_or(0, |old| old.len().saturating_add(LINE_OVERHEAD_BYTES));
        let next = counter.saturating_sub(previous).saturating_add(charge);
        if next > max_buffer_bytes {
            return Err(ProviderError::SseFraming(format!(
                "SSE frame exceeded the {max_buffer_bytes}-byte frame field cap \
                 without a blank-line boundary (max_buffer_bytes); aborting \
                 to avoid unbounded growth"
            )));
        }
        *counter = next;
        *slot = Some(value.to_owned());
        Ok(())
    }

    fn push_data(&mut self, value: &str) -> Result<(), ProviderError> {
        if self.current_data_lines.len() >= MAX_DATA_LINES_PER_FRAME {
            return Err(ProviderError::SseFraming(format!(
                "SSE frame exceeded the {}-byte data payload cap without a \
                 blank-line boundary (max_buffer_bytes); too many data lines \
                 per frame; aborting to avoid unbounded growth",
                self.max_buffer_bytes
            )));
        }
        let charge = value.len().saturating_add(LINE_OVERHEAD_BYTES);
        let next = self.current_data_bytes.saturating_add(charge);
        if next > self.max_buffer_bytes {
            return Err(ProviderError::SseFraming(format!(
                "SSE frame exceeded the {}-byte data payload cap without a \
                 blank-line boundary (max_buffer_bytes); aborting to avoid \
                 unbounded growth",
                self.max_buffer_bytes
            )));
        }
        self.current_data_bytes = next;
        self.current_data_lines.push(value.to_owned());
        Ok(())
    }

    fn take_current_frame(&mut self) -> Option<SseFrame> {
        let data_lines = std::mem::take(&mut self.current_data_lines);
        self.current_data_bytes = 0;
        if data_lines.is_empty() && self.current_event.is_none() && self.current_id.is_none() {
            return None;
        }

        let data = data_lines.join("\n");
        Some(SseFrame {
            event: self.current_event.take(),
            id: self.current_id.take(),
            data,
        })
    }
}

impl Default for SseFramer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    trait UnwrapFrames {
        fn unwrap_frames(self) -> Vec<SseFrame>;
    }

    impl UnwrapFrames for (Vec<SseFrame>, Option<ProviderError>) {
        fn unwrap_frames(self) -> Vec<SseFrame> {
            let (frames, error) = self;
            assert!(error.is_none(), "framing error: {error:?}");
            frames
        }
    }

    #[test]
    fn sse_framer_handles_partial_frames_split_across_chunks() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: hel").unwrap_frames();
        assert!(frames.is_empty(), "No complete frame yet");

        let frames = framer.push_chunk(b"lo\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_handles_multi_line_data_fields() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"data: line1\ndata: line2\ndata: line3\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "line1\nline2\nline3");
    }

    #[test]
    fn sse_framer_handles_crlf() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: hello\r\n\r\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_ignores_comments() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b": this is a comment\ndata: hello\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_preserves_event_and_id() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"event: message_start\nid: 42\ndata: {\"type\":\"start\"}\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].event.as_deref(), Some("message_start"));
        assert_eq!(frames[0].id.as_deref(), Some("42"));
        assert_eq!(frames[0].data, "{\"type\":\"start\"}");
    }

    #[test]
    fn sse_framer_emits_trailing_frame_from_finish() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: partial").unwrap_frames();
        assert!(frames.is_empty());

        let frames = framer.finish().unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "partial");
    }

    #[test]
    fn sse_framer_respects_blank_line_frame_boundaries() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"data: first\n\ndata: second\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].data, "first");
        assert_eq!(frames[1].data, "second");
    }

    #[test]
    fn sse_framer_preserves_done() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"data: {\"content\":\"hi\"}\n\ndata: [DONE]\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].data, "{\"content\":\"hi\"}");
        assert_eq!(frames[1].data, "[DONE]");
    }

    #[test]
    fn sse_framer_rejects_invalid_utf8() {
        let mut framer = SseFramer::new();

        let (frames, error) = framer.push_chunk(&[0xFF, 0xFE]);
        assert!(
            frames.is_empty() && error.is_none(),
            "push_chunk should buffer raw bytes without error"
        );
        let (frames, error) = framer.finish();
        assert!(frames.is_empty(), "no frames before the invalid line");
        match error {
            Some(ProviderError::Utf8(_)) => {}
            other => panic!("Expected ProviderError::Utf8, got: {other:?}"),
        }
    }

    #[test]
    fn sse_framer_rejects_invalid_utf8_at_newline() {
        let mut framer = SseFramer::new();

        let (frames, error) = framer.push_chunk(&[0xFF, 0xFE, b'\n']);
        assert!(frames.is_empty(), "no frames before the invalid line");
        match error {
            Some(ProviderError::Utf8(_)) => {}
            other => panic!("Expected ProviderError::Utf8, got: {other:?}"),
        }
    }

    #[test]
    fn sse_framer_multiple_frames_across_many_chunks() {
        let mut framer = SseFramer::new();
        let mut all_frames = Vec::new();

        all_frames.extend(framer.push_chunk(b"data: a").unwrap_frames());
        all_frames.extend(framer.push_chunk(b"\n\nda").unwrap_frames());
        all_frames.extend(framer.push_chunk(b"ta: b\n\nda").unwrap_frames());
        all_frames.extend(framer.push_chunk(b"ta: c\n\n").unwrap_frames());

        assert_eq!(all_frames.len(), 3);
        assert_eq!(all_frames[0].data, "a");
        assert_eq!(all_frames[1].data, "b");
        assert_eq!(all_frames[2].data, "c");
    }

    #[test]
    fn sse_framer_event_without_data() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"event: ping\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].event.as_deref(), Some("ping"));
        assert_eq!(frames[0].data, "");
    }

    #[test]
    fn sse_framer_mixed_crlf_and_lf() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"data: first\r\n\r\ndata: second\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].data, "first");
        assert_eq!(frames[1].data, "second");
    }

    #[test]
    fn sse_framer_id_and_event_reset_per_frame() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"event: msg1\nid: 1\ndata: hello\n\ndata: world\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].event.as_deref(), Some("msg1"));
        assert_eq!(frames[0].id.as_deref(), Some("1"));
        assert_eq!(frames[0].data, "hello");
        assert!(frames[1].event.is_none());
        assert!(frames[1].id.is_none());
        assert_eq!(frames[1].data, "world");
    }

    #[test]
    fn sse_framer_empty_input_returns_no_frames() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"").unwrap_frames();
        assert!(frames.is_empty(), "Empty chunk should produce no frames");

        let frames = framer.finish().unwrap_frames();
        assert!(
            frames.is_empty(),
            "Finish on empty framer should produce no frames"
        );
    }

    #[test]
    fn sse_framer_only_comments_yields_no_frames() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b": comment one\n: comment two\n\n")
            .unwrap_frames();
        assert!(
            frames.is_empty(),
            "Comments-only stream should produce no frames"
        );

        let frames = framer.finish().unwrap_frames();
        assert!(
            frames.is_empty(),
            "Finish after comments-only stream should produce no frames"
        );
    }

    #[test]
    fn sse_framer_only_blank_lines_yields_no_frames() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"\n\n\n\n").unwrap_frames();
        assert!(
            frames.is_empty(),
            "Blank lines without data fields should produce no frames"
        );

        let frames = framer.finish().unwrap_frames();
        assert!(
            frames.is_empty(),
            "Finish after blank lines should produce no frames"
        );
    }

    #[test]
    fn sse_framer_data_field_empty_value() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data:\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "");
    }

    #[test]
    fn sse_framer_finish_after_complete_stream_is_empty() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: hello\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");

        let frames = framer.finish().unwrap_frames();
        assert!(
            frames.is_empty(),
            "Finish after fully drained stream should produce no frames"
        );
    }

    #[test]
    fn sse_framer_ignores_unknown_fields() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"retry: 5000\ndata: hello\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_preserves_url_with_multiple_colons() {
        let mut framer = SseFramer::new();

        let frames = framer
            .push_chunk(b"data: http://example.com:8080/api\n\n")
            .unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "http://example.com:8080/api");
    }

    #[test]
    fn sse_framer_finish_trims_trailing_cr() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: hello\r").unwrap_frames();
        assert!(frames.is_empty());

        let frames = framer.finish().unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_multibyte_utf8_split_across_chunks() {
        let full_char = "あ";
        let full_bytes = full_char.as_bytes();
        assert_eq!(full_bytes.len(), 3);

        let mut framer = SseFramer::new();

        let mut chunk1 = b"data: ".to_vec();
        chunk1.extend_from_slice(&full_bytes[..2]);
        let frames = framer.push_chunk(&chunk1).unwrap_frames();
        assert!(frames.is_empty(), "No complete frame yet");

        let mut chunk2 = full_bytes[2..].to_vec();
        chunk2.extend_from_slice(b"\n\n");
        let frames = framer.push_chunk(&chunk2).unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0].data, "あ",
            "Multi-byte char must be preserved across chunk split"
        );
    }

    #[test]
    fn sse_framer_data_newline_then_finish() {
        let mut framer = SseFramer::new();
        let frames = framer.push_chunk(b"data: hello\n").unwrap_frames();
        assert!(frames.is_empty(), "No blank line yet, no frame");

        let frames = framer.finish().unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_reusable_after_finish() {
        let mut framer = SseFramer::new();

        let frames = framer.push_chunk(b"data: first\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "first");

        let frames = framer.finish().unwrap_frames();
        assert!(frames.is_empty(), "Nothing left after complete stream");

        let frames = framer.push_chunk(b"data: second\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "second");
    }

    #[test]
    fn sse_framer_rejects_unterminated_line_exceeding_cap() {
        let mut framer = SseFramer::with_max_buffer_bytes(64);
        let big = b"x".repeat(65);
        let (_, err) = framer.push_chunk(&big);
        let err = err.expect("an unterminated line over the cap must error");
        let msg = err.to_string();
        assert!(
            msg.contains("line buffer") && msg.contains("64"),
            "expected line-buffer cap error mentioning 64, got: {msg}"
        );
    }

    #[test]
    fn sse_framer_rejects_oversized_data_frame_exceeding_cap() {
        let mut framer = SseFramer::with_max_buffer_bytes(64);
        let line = b"data: aaaaaaaa\n"; // 8 payload bytes, no blank line
        let mut last_ok = true;
        for _ in 0..16 {
            let (_, res) = framer.push_chunk(line);
            match res {
                None => last_ok = true,
                Some(e) => {
                    let msg = e.to_string();
                    assert!(
                        msg.contains("data payload cap") && msg.contains("64"),
                        "expected frame cap error mentioning 64, got: {msg}"
                    );
                    last_ok = false;
                    break;
                }
            }
        }
        assert!(
            !last_ok,
            "expected the frame cap to trip before 16 lines, but it never did"
        );
    }

    #[test]
    fn sse_framer_resets_data_byte_counter_after_frame_boundary() {
        let mut framer = SseFramer::with_max_buffer_bytes(32);
        for i in 0..50 {
            let chunk = format!("data: item{i}\n\n");
            let frames = framer.push_chunk(chunk.as_bytes()).unwrap_frames();
            assert_eq!(frames.len(), 1, "frame {i} should emit");
            assert_eq!(frames[0].data, format!("item{i}"));
        }
    }

    #[test]
    fn sse_framer_new_frames_at_the_default_cap_and_rejects_over_it() {
        // Observable default-cap behaviour of SseFramer::new(): an event
        // whose buffered bytes sit just under (and exactly at) the 1 MiB
        // default frames cleanly, and one byte over it is refused with the
        // cap-exceeded error naming the cap.
        const CAP: usize = 1024 * 1024;
        let wire_overhead = "data: ".len() + "\n\n".len();
        // The charged size of one data line is its payload plus the
        // per-line String overhead, so the largest clean payload is the
        // cap minus that overhead.
        let charged_overhead = LINE_OVERHEAD_BYTES;

        for payload_len in [CAP - charged_overhead - 1, CAP - charged_overhead] {
            let mut framer = SseFramer::new();
            let mut input = Vec::with_capacity(payload_len + wire_overhead);
            input.extend_from_slice(b"data: ");
            input.extend(std::iter::repeat_n(b'a', payload_len));
            input.extend_from_slice(b"\n\n");
            assert_eq!(input.len(), payload_len + wire_overhead);
            let (frames, error) = framer.push_chunk(&input);
            assert!(
                error.is_none(),
                "an event within the default cap frames cleanly: {error:?}"
            );
            assert_eq!(frames.len(), 1, "payload_len={payload_len}");
            assert_eq!(frames[0].data.len(), payload_len);
            assert!(frames[0].data.bytes().all(|b| b == b'a'));
        }

        let mut framer = SseFramer::new();
        let over_len = CAP - charged_overhead + 1;
        let mut input = Vec::with_capacity(over_len + wire_overhead);
        input.extend_from_slice(b"data: ");
        input.extend(std::iter::repeat_n(b'a', over_len));
        input.extend_from_slice(b"\n\n");
        let (frames, err) = framer.push_chunk(&input);
        assert!(frames.is_empty(), "no frame is emitted over the cap");
        let err = err.expect("an event over the default cap must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("exceeded") && msg.contains("1048576"),
            "expected the cap-exceeded error naming the default cap, got: {msg}"
        );
    }

    #[test]
    fn sse_framer_strips_single_leading_bom() {
        let mut framer = SseFramer::new();
        let mut input = vec![0xEF, 0xBB, 0xBF];
        input.extend_from_slice(b"data: hello\n\n");
        let frames = framer.push_chunk(&input).unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_strips_bom_split_across_chunks() {
        let mut framer = SseFramer::new();
        let frames = framer.push_chunk(&[0xEF, 0xBB]).unwrap_frames();
        assert!(frames.is_empty(), "no complete frame yet");
        let mut second = vec![0xBF];
        second.extend_from_slice(b"data: hello\n\n");
        let frames = framer.push_chunk(&second).unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn sse_framer_strips_only_one_bom() {
        let mut framer = SseFramer::new();
        let mut input = vec![0xEF, 0xBB, 0xBF];
        input.extend_from_slice(b"data: ");
        input.extend_from_slice(&[0xEF, 0xBB, 0xBF]);
        input.extend_from_slice(b"hello\n\n");
        let frames = framer.push_chunk(&input).unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "\u{FEFF}hello");
    }

    #[test]
    fn sse_framer_no_bom_preserves_leading_content() {
        let mut framer = SseFramer::new();
        let frames = framer.push_chunk(b"data: hello\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn a_chunk_larger_than_the_cap_of_complete_small_frames_is_accepted() {
        let mut framer = SseFramer::new();
        let frame = b"data: x\n\n";
        let repeats = (2 * 1024 * 1024) / frame.len() + 1;
        let mut chunk = Vec::with_capacity(repeats * frame.len());
        for _ in 0..repeats {
            chunk.extend_from_slice(frame);
        }
        assert!(chunk.len() > DEFAULT_MAX_BUFFER_BYTES);
        let (frames, error) = framer.push_chunk(&chunk);
        assert!(
            error.is_none(),
            "complete small frames are drainable however large the chunk: {error:?}"
        );
        assert_eq!(frames.len(), repeats);
        assert!(frames.iter().all(|frame| frame.data == "x"));
    }

    #[test]
    fn many_empty_data_lines_trip_the_frame_cap_and_stay_bounded() {
        let mut framer = SseFramer::new();
        let mut tripped = None;
        for _ in 0..1_000_000 {
            let (_, error) = framer.push_chunk(b"data:\n");
            if let Some(error) = error {
                tripped = Some(error.to_string());
                break;
            }
        }
        let message = tripped.expect("empty data lines must charge the frame cap");
        assert!(
            message.contains("data payload cap"),
            "expected the per-frame data cap, got: {message}"
        );
    }

    #[test]
    fn oversized_event_and_id_values_trip_the_frame_cap() {
        for prefix in [b"event: ".as_slice(), b"id: ".as_slice()] {
            let mut framer = SseFramer::with_max_buffer_bytes(64);
            let mut line = prefix.to_vec();
            line.extend(std::iter::repeat_n(b'a', 100));
            line.extend_from_slice(b"\n\n");
            let (_, error) = framer.push_chunk(&line);
            let message = error
                .expect("an oversized event/id value must be charged to the frame")
                .to_string();
            assert!(
                message.contains("frame") && message.contains("64"),
                "expected a frame-cap error naming 64 for {prefix:?}, got: {message}"
            );
        }
    }

    #[test]
    fn cr_only_stream_splits_into_frames() {
        let mut framer = SseFramer::new();
        let mut all = framer
            .push_chunk(b"data: one\r\rdata: two\r\r")
            .unwrap_frames();
        all.extend(framer.finish().unwrap_frames());
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].data, "one");
        assert_eq!(all[1].data, "two");
    }

    #[test]
    fn bom_after_an_empty_first_chunk_is_stripped() {
        let mut framer = SseFramer::new();
        assert!(framer.push_chunk(b"").unwrap_frames().is_empty());
        let mut chunk = vec![0xEF, 0xBB, 0xBF];
        chunk.extend_from_slice(b"data: hello\n\n");
        let frames = framer.push_chunk(&chunk).unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello");
    }

    #[test]
    fn crlf_strips_exactly_one_trailing_cr() {
        let mut framer = SseFramer::new();
        let frames = framer.push_chunk(b"data: hello\r\r\n\n").unwrap_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "hello\r");
    }

    #[test]
    fn frames_before_an_invalid_utf8_line_are_returned_with_the_error() {
        let mut framer = SseFramer::new();
        let mut chunk = b"data: first\n\n".to_vec();
        chunk.extend_from_slice(&[0xFF, 0xFE, b'\n']);
        let (frames, error) = framer.push_chunk(&chunk);
        assert_eq!(frames.len(), 1, "the valid frame survives the bad line");
        assert_eq!(frames[0].data, "first");
        assert!(
            matches!(error, Some(ProviderError::Utf8(_))),
            "the invalid line errors alongside the frames, got: {error:?}"
        );
    }

    #[test]
    fn a_chunk_of_many_complete_frames_is_processed_in_one_push() {
        // 100k complete lines in a single chunk: the cursor drain makes
        // this linear, where the old per-line drain was quadratic.
        let mut framer = SseFramer::new();
        let mut chunk = Vec::with_capacity(100_000 * 9);
        for _ in 0..100_000 {
            chunk.extend_from_slice(b"data: x\n\n");
        }
        let (frames, error) = framer.push_chunk(&chunk);
        assert!(error.is_none(), "complete frames drain cleanly: {error:?}");
        assert_eq!(frames.len(), 100_000);
        assert!(
            framer.buffer.is_empty(),
            "the cursor drain consumed the whole chunk in one push, retaining nothing"
        );
        assert_eq!(
            framer.current_data_bytes, 0,
            "per-frame charging resets at every blank-line boundary"
        );
        assert!(
            framer.current_data_lines.is_empty(),
            "no completed frame's lines are retained"
        );
    }

    #[test]
    fn sse_source_no_forbidden_imports() {
        let source = include_str!("sse.rs");
        let prod = source
            .split_once("#[cfg(test)]")
            .map(|(p, _)| p)
            .unwrap_or(source);
        assert!(
            !prod.contains("llm_proxy_protocol"),
            "sse.rs must not import llm_proxy_protocol"
        );
        assert!(
            !prod.contains("EndpointType"),
            "sse.rs must not mention EndpointType"
        );
        assert!(
            !prod.contains("OpenCodeClient"),
            "sse.rs must not mention OpenCodeClient"
        );
        assert!(
            !prod.contains("classify_endpoint"),
            "sse.rs must not mention classify_endpoint"
        );
        assert!(
            !prod.contains("is_anthropic_model"),
            "sse.rs must not mention provider model classification"
        );
        assert!(
            !prod.contains("is_gemini_model"),
            "sse.rs must not mention provider model classification"
        );
    }
}
