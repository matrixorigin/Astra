//! Incremental provider framing. EOF remains distinct from provider completion;
//! semantic text/tool/usage accumulation is owned by the calling decoder.

use astra_core::sse_blocks::{
    SseBlankLineUtf8Buf, SseFrameError, SseJsonEvent as ParsedSseEvent, validated_sse_event,
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseDecodeError {
    Transport,
    InvalidUtf8,
    InvalidJson,
    ConflictingEventName,
    EventTooLarge { limit: usize },
}

impl fmt::Display for SseDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport => f.write_str("provider SSE transport failed"),
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in model SSE response"),
            Self::ConflictingEventName => f.write_str("SSE event name conflicts with JSON type"),
            Self::InvalidJson => f.write_str("invalid JSON in SSE event"),
            Self::EventTooLarge { limit } => {
                write!(f, "provider SSE event exceeds {limit} byte limit")
            }
        }
    }
}

impl std::error::Error for SseDecodeError {}

fn decode_event(
    block: &str,
    done: &mut bool,
    typed_events: bool,
) -> Result<Option<ParsedSseEvent>, SseDecodeError> {
    let event = validated_sse_event(block).map_err(|_| SseDecodeError::InvalidJson)?;
    // Runner custody retains only the JSON. Check named events before either
    // preview or durable replay can interpret a contradictory tool selection.
    if typed_events && let Some(ParsedSseEvent::Data(value)) = &event {
        // Each event field replaces the previous name. An empty final
        // field resets the frame to the default, unnamed event.
        let name = block.rsplit(['\r', '\n']).find_map(|line| {
            let (field, name) = line.split_once(':').unwrap_or((line, ""));
            (field == "event").then(|| name.strip_prefix(' ').unwrap_or(name))
        });
        if let Some(name) = name.filter(|name| !name.is_empty())
            && value["type"].as_str() != Some(name)
        {
            return Err(SseDecodeError::ConflictingEventName);
        }
    }
    if event.is_some() && *done {
        return Err(SseDecodeError::InvalidJson);
    }
    *done |= matches!(event, Some(ParsedSseEvent::Done));
    Ok(event)
}

/// Deliver events before reporting any subsequent malformed data or transport
/// failure, including errors in the same HTTP chunk. The retained event limit
/// bounds partial data; stream length is not a retained-memory limit.
/// This decoder never opens a request, retries, or treats socket EOF as Done.
pub fn decode_provider_sse<E: Send + 'static>(
    stream: impl Stream<Item = Result<Bytes, E>> + Unpin + Send + 'static,
    limit: usize,
) -> impl Stream<Item = Result<ParsedSseEvent, SseDecodeError>> + Send + 'static {
    decode_sse(stream, limit, false)
}

pub(crate) fn decode_sse<E: Send + 'static>(
    stream: impl Stream<Item = Result<Bytes, E>> + Unpin + Send + 'static,
    limit: usize,
    typed_events: bool,
) -> impl Stream<Item = Result<ParsedSseEvent, SseDecodeError>> + Send + 'static {
    async_stream::stream! {
        let mut frames = SseBlankLineUtf8Buf::new();
        let mut done = false;
        futures_util::pin_mut!(stream);
        while let Some(chunk) = stream.next().await {
            let bytes = match chunk {
                Ok(bytes) => bytes,
                Err(_) => { yield Err(SseDecodeError::Transport); return; }
            };
            let mut remaining = bytes.as_ref();
            while !remaining.is_empty() {
                let block = match frames.next_frame(&mut remaining, Some(limit)) {
                    Ok(Some(block)) => block,
                    Ok(None) => break,
                    Err(SseFrameError::TooLarge { .. }) => { yield Err(SseDecodeError::EventTooLarge { limit }); return; }
                    Err(SseFrameError::InvalidUtf8(_)) => { yield Err(SseDecodeError::InvalidUtf8); return; }
                };
                match decode_event(&block, &mut done, typed_events) {
                    Ok(Some(event)) => yield Ok(event),
                    Ok(None) => {}
                    Err(error) => { yield Err(error); return; }
                }
            }
        }
        let tail = match frames.finish() {
            Ok(tail) => tail,
            Err(_) => { yield Err(SseDecodeError::InvalidUtf8); return; }
        };
        if let Some(block) = tail {
            if block.len() > limit { yield Err(SseDecodeError::EventTooLarge { limit }); return; }
            match decode_event(&block, &mut done, typed_events) {
                Ok(Some(event)) => yield Ok(event),
                Ok(None) => {}
                Err(error) => yield Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use serde_json::json;

    #[tokio::test]
    async fn chunk_boundaries_preserve_utf8_events_and_done() {
        for body in [
            "data: {\"text\":\"你好\"}\r\n\r\ndata: [DONE]\n\n",
            "\u{feff}data:{\"text\":\ndata:\"你好\"}\r\rdata:[DONE]\r\r",
            "data: {\"text\":\"你好\"}\n\r\ndata: [DONE]\r\n\n",
        ] {
            let bytes = body.as_bytes();
            for split in 0..=bytes.len() {
                let chunks = vec![
                    Ok::<_, ()>(Bytes::copy_from_slice(&bytes[..split])),
                    Ok(Bytes::copy_from_slice(&bytes[split..])),
                ];
                let events = decode_provider_sse(stream::iter(chunks), 128)
                    .collect::<Vec<_>>()
                    .await;
                assert_eq!(
                    events,
                    vec![
                        Ok(ParsedSseEvent::Data(json!({"text":"你好"}))),
                        Ok(ParsedSseEvent::Done)
                    ],
                    "split {split} in {body:?}",
                );
            }
        }
    }

    #[tokio::test]
    async fn malformed_json_or_utf8_preserves_prior_events_in_same_chunk() {
        for suffix in [
            b"data: broken\n\n".as_slice(),
            b"data: \xff\n\n".as_slice(),
            b"data: broken".as_slice(),
        ] {
            let mut bytes = b"data: {\"text\":\"partial\"}\n\n".to_vec();
            bytes.extend_from_slice(suffix);
            let events =
                decode_provider_sse(stream::iter(vec![Ok::<_, ()>(Bytes::from(bytes))]), 128)
                    .collect::<Vec<_>>()
                    .await;
            assert_eq!(
                events[0],
                Ok(ParsedSseEvent::Data(json!({"text":"partial"})))
            );
            assert!(events[1].is_err());
            assert_eq!(events.len(), 2);
        }
    }

    #[tokio::test]
    async fn transport_failure_preserves_progress_and_never_polls_for_redispatch() {
        let chunks = stream::iter(vec![
            Ok(Bytes::from_static(b"data: {}\n\n")),
            Err("https://private:secret@canary.invalid/path"),
        ])
        .chain(stream::poll_fn(|_| {
            panic!("decoder must stop after transport failure")
        }));
        let events = decode_provider_sse(chunks, 64).collect::<Vec<_>>().await;
        assert_eq!(
            events,
            vec![
                Ok(ParsedSseEvent::Data(json!({}))),
                Err(SseDecodeError::Transport)
            ]
        );
        assert!(!format!("{events:?}").contains("secret"));
    }

    #[tokio::test]
    async fn provider_done_is_not_fabricated_transport_eof() {
        let chunks = stream::iter(vec![
            Ok(Bytes::from_static(b"data: [DONE]\n\n")),
            Err("synthetic disconnect"),
        ]);
        assert_eq!(
            decode_provider_sse(chunks, 128).collect::<Vec<_>>().await,
            vec![Ok(ParsedSseEvent::Done), Err(SseDecodeError::Transport)]
        );
        let chunks = stream::iter(vec![Ok::<_, ()>(Bytes::from_static(
            b"data: [DONE]\n\ndata: {}\n\n",
        ))]);
        assert_eq!(
            decode_provider_sse(chunks, 128).collect::<Vec<_>>().await,
            vec![Ok(ParsedSseEvent::Done), Err(SseDecodeError::InvalidJson)]
        );
    }

    #[tokio::test]
    async fn incomplete_event_is_bounded_but_total_stream_can_exceed_limit() {
        let events = decode_provider_sse(
            stream::iter(vec![Ok::<_, ()>(Bytes::from_static(
                b"data: 12345678901234567890",
            ))]),
            8,
        )
        .collect::<Vec<_>>()
        .await;
        assert_eq!(
            events,
            vec![Err(SseDecodeError::EventTooLarge { limit: 8 })]
        );
        let events = decode_provider_sse(
            stream::iter(vec![Ok::<_, ()>(Bytes::from("data: {}\n\n".repeat(100)))]),
            8,
        )
        .collect::<Vec<_>>()
        .await;
        assert_eq!(events.len(), 100);
        assert!(
            events
                .iter()
                .all(|event| matches!(event, Ok(ParsedSseEvent::Data(_))))
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, Ok(ParsedSseEvent::Done)))
        );
    }
}
