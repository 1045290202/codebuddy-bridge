//! Minimal incremental Server-Sent Events parser.

/// One SSE event: optional event name plus concatenated data lines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// Value of the `event:` field when present.
    pub event: Option<String>,
    /// `data:` lines joined with newlines.
    pub data: String,
}

/// Incremental SSE parser that tolerates arbitrary network chunk boundaries.
#[derive(Debug, Default)]
pub struct SseParser {
    buf: Vec<u8>,
    event: Option<String>,
    data: Vec<String>,
}

impl SseParser {
    /// Feed a chunk of bytes received from the wire.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Return the next complete event, if one is buffered.
    pub fn next_event(&mut self) -> Option<SseEvent> {
        loop {
            let line = self.next_line()?;
            if line.is_empty() {
                if let Some(event) = self.take_event() {
                    return Some(event);
                }
                continue;
            }
            self.process_line(&line);
        }
    }

    /// Flush a trailing event that was not terminated by a blank line.
    pub fn flush(&mut self) -> Option<SseEvent> {
        if !self.buf.is_empty() {
            let mut line = String::from_utf8_lossy(&self.buf).into_owned();
            self.buf.clear();
            if line.ends_with('\r') {
                line.pop();
            }
            self.process_line(&line);
        }
        self.take_event()
    }

    fn process_line(&mut self, line: &str) {
        if line.is_empty() || line.starts_with(':') {
            return;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => self.data.push(value.to_string()),
            _ => {}
        }
    }

    fn take_event(&mut self) -> Option<SseEvent> {
        if self.data.is_empty() {
            self.event = None;
            return None;
        }
        let data = self.data.join("\n");
        let event = self.event.take();
        self.data.clear();
        Some(SseEvent { event, data })
    }

    fn next_line(&mut self) -> Option<String> {
        let pos = self.buf.iter().position(|&b| b == b'\n')?;
        let mut line = String::from_utf8_lossy(&self.buf[..pos]).into_owned();
        self.buf.drain(..=pos);
        if line.ends_with('\r') {
            line.pop();
        }
        Some(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_split_chunks_and_crlf() {
        let mut parser = SseParser::default();
        parser.push(b":ok\r\n\r\nevent: mess");
        assert!(parser.next_event().is_none());
        parser.push(b"age\r\ndata: {\"a\":1}\r\n\r\ndata: second\r\ndata: line\r\n\r\n");

        let ev = parser.next_event().unwrap();
        assert_eq!(ev.event.as_deref(), Some("message"));
        assert_eq!(ev.data, "{\"a\":1}");
        let ev = parser.next_event().unwrap();
        assert_eq!(ev.event, None);
        assert_eq!(ev.data, "second\nline");
        assert!(parser.next_event().is_none());
    }

    #[test]
    fn flush_returns_unterminated_event() {
        let mut parser = SseParser::default();
        parser.push(b"data: tail");
        assert!(parser.next_event().is_none());
        let ev = parser.flush().unwrap();
        assert_eq!(ev.data, "tail");
        assert!(parser.flush().is_none());
    }

    #[test]
    fn ignores_comments_and_unknown_fields() {
        let mut parser = SseParser::default();
        parser.push(b": keep-alive\nid: 7\nretry: 1000\ndata: payload\n\n");
        let ev = parser.next_event().unwrap();
        assert_eq!(ev.data, "payload");
    }
}
