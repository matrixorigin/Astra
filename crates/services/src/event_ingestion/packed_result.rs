//! Keep large, compressible tool results out of the resident queue in plain
//! form. The sender has already applied body policy and measured the original
//! event. The SQL writer always sees the exact original event, including on retry.
use super::{IngestionEvent, TRACE_BODY_MAX_BYTES};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use std::sync::Arc;

pub(super) struct PackedResult {
    data: Box<[u8]>,
    text_len: usize,
    event_bytes: u64,
}

impl PackedResult {
    pub(super) fn candidate(event: &IngestionEvent) -> bool {
        event
            .tool_call_detail
            .as_ref()
            .and_then(|detail| detail.result.text.as_ref())
            .is_some_and(|text| (64 * 1024..=TRACE_BODY_MAX_BYTES).contains(&text.len()))
    }

    pub(super) fn take(event: &mut IngestionEvent, event_bytes: u64) -> Option<Arc<Self>> {
        if !Self::candidate(event) {
            return None;
        }
        let result = &mut event.tool_call_detail.as_mut()?.result.text;
        let text = result.as_deref()?;
        // Stop after half the original length, including for incompressible input.
        let mut data = Vec::with_capacity(text.len() / 2);
        let mut encoder = Compress::new(Compression::fast(), true);
        if encoder
            .compress_vec(text.as_bytes(), &mut data, FlushCompress::Finish)
            .ok()?
            != Status::StreamEnd
            || encoder.total_in() != text.len() as u64
        {
            return None;
        }
        let text_len = text.len();
        *result = None;
        Some(Arc::new(Self {
            data: data.into_boxed_slice(),
            text_len,
            event_bytes,
        }))
    }

    // Only subtract the literal UTF-8 length. JSON quoting and escape overhead
    // remain charged. Event and transaction limits use the original size.
    pub(super) fn resident_bytes(&self) -> u64 {
        self.event_bytes - self.text_len as u64 + self.data.len() as u64
    }

    fn decode(&self) -> Result<String, String> {
        let mut data = Vec::with_capacity(self.text_len + 1);
        let mut decoder = Decompress::new(true);
        let status = decoder.decompress_vec(&self.data, &mut data, FlushDecompress::Finish);
        if !matches!(status, Ok(Status::StreamEnd))
            || data.len() != self.text_len
            || decoder.total_in() != self.data.len() as u64
        {
            return Err("invalid queued tool result".into());
        }
        String::from_utf8(data).map_err(|_| "invalid queued tool result encoding".into())
    }
}

impl IngestionEvent {
    fn packed_result(&self) -> Option<&PackedResult> {
        self.history_work_queue_reservation
            .as_ref()?
            .packed_result
            .as_deref()
    }

    pub(super) fn batch_bytes(&self, fallback: u64) -> u64 {
        if let Some(packed) = self.packed_result() {
            return packed.event_bytes;
        }
        super::delivery_lease(self).map_or(fallback, |lease| lease.bytes)
    }

    pub(super) fn expand_result(&mut self) -> Result<(), String> {
        if let Some(packed) = self.packed_result() {
            let text = packed.decode()?;
            let detail = self
                .tool_call_detail
                .as_mut()
                .ok_or("missing queued tool detail")?;
            detail.result.text = Some(text);
        }
        Ok(())
    }

    pub(super) fn release_expanded_result(&mut self) {
        if self.packed_result().is_some()
            && let Some(detail) = &mut self.tool_call_detail
        {
            detail.result.text = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        IngestionConfig, IngestionEventInsertValues, IngestionSender, ToolCallDetail,
        tests::test_event,
    };
    use crate::session_journal::{ToolCallDisposition, ToolCallRecord};
    use astra_core::history_work::serialized_bytes;

    fn event_with_result(value: String) -> super::IngestionEvent {
        let mut event = test_event("large", "session", "tool_call_completed");
        event.tool_call_detail = Some(ToolCallDetail::from_record(
            &ToolCallRecord {
                name: "read".into(),
                disposition: Some(ToolCallDisposition::Executed),
                result_full: Some(value),
                ok: true,
                ..Default::default()
            },
            true,
        ));
        event
    }

    #[test]
    fn packed_results_retain_original_batch_cost_and_exact_retry_identity() {
        let (mut sender, mut rx) = IngestionSender::for_tests(8);
        sender.trace_bodies = true;
        let text = "é水\n\"".repeat(10_000);
        let event = event_with_result(text.clone());
        let original = serialized_bytes(&event).unwrap();
        let hash = IngestionEventInsertValues::from_event(&event)
            .unwrap()
            .payload_hash;
        sender.enqueue(event);
        let mut event = rx.try_recv().unwrap();
        let stats = &sender.admission.stats;
        assert_eq!(event.batch_bytes(0), original);
        let charged = stats.lock().unwrap().resident_bytes_current;
        assert!(charged > 0 && charged < original);
        for _ in 0..2 {
            event.expand_result().unwrap();
            assert_eq!(
                event
                    .tool_call_detail
                    .as_ref()
                    .unwrap()
                    .result
                    .text
                    .as_ref(),
                Some(&text)
            );
            assert_eq!(
                IngestionEventInsertValues::from_event(&event)
                    .unwrap()
                    .payload_hash,
                hash
            );
            event.release_expanded_result();
            assert!(
                event
                    .tool_call_detail
                    .as_ref()
                    .unwrap()
                    .result
                    .text
                    .is_none()
            );
            assert_eq!(stats.lock().unwrap().resident_bytes_current, charged);
        }
        drop(event);
        assert_eq!(stats.lock().unwrap().resident_bytes_current, 0);
    }

    #[test]
    fn large_result_pressure_is_session_scoped_and_recovers_after_drain() {
        let (mut sender, mut rx) = IngestionSender::for_tests(8);
        sender.trace_bodies = true;
        let config = IngestionConfig {
            max_session_resident_events: 1,
            ..Default::default()
        };
        sender.admission =
            super::super::IngestionAdmission::new(&config, sender.admission.stats.clone());
        let large = || event_with_result("A".repeat(64 * 1024));
        sender.enqueue(large());
        let pending = rx.try_recv().unwrap();
        sender.enqueue(large());
        assert!(rx.try_recv().is_err());
        assert_eq!(sender.dropped_critical_before_acceptance_count(), 1);
        assert_eq!(sender.overflow_count(), 1);
        let mut other = large();
        other.session_id = "independent".into();
        sender.enqueue(other);
        assert_eq!(rx.try_recv().unwrap().session_id, "independent");
        drop(pending);
        sender.enqueue(large());
        let mut recovered = rx.try_recv().unwrap();
        recovered.expand_result().unwrap();
        assert_eq!(
            recovered.tool_call_detail.unwrap().result.text,
            Some("A".repeat(64 * 1024))
        );
    }

    #[test]
    fn invalid_packed_bytes_cannot_be_inserted_as_an_empty_body() {
        let mut event = event_with_result("A".repeat(64 * 1024));
        let raw = serialized_bytes(&event).unwrap();
        let mut packed = super::PackedResult::take(&mut event, raw).unwrap();
        std::sync::Arc::get_mut(&mut packed).unwrap().data[0] ^= 0xff;
        assert!(packed.decode().is_err());
    }

    #[test]
    fn oversized_trace_preserves_the_terminal_without_packing_a_withheld_body() {
        let (mut sender, mut rx) = IngestionSender::for_tests(8);
        sender.trace_bodies = true;
        let n = super::super::TRACE_BODY_MAX_BYTES;
        let event = event_with_result("\u{1}".repeat(n));
        assert!(
            serialized_bytes(&event).unwrap() > super::super::DEFAULT_INGESTION_MAX_EVENT_BYTES
        );
        sender.enqueue(event);
        let accepted = rx.try_recv().unwrap();
        assert!(accepted.packed_result().is_none());
        let result = &accepted.tool_call_detail.as_ref().unwrap().result;
        assert_eq!(result.status, super::super::TraceBodyStatus::Truncated);
        assert_eq!(result.bytes, Some(n as u64));
        assert!(result.text.is_none());
    }

    #[test]
    fn escaped_body_exceeding_custom_queue_limit_retains_terminal() {
        let (mut sender, mut rx) = IngestionSender::for_tests(8);
        sender.trace_bodies = true;
        let config = IngestionConfig {
            max_event_bytes: 512 * 1024,
            ..Default::default()
        };
        sender.admission =
            super::super::IngestionAdmission::new(&config, sender.admission.stats.clone());
        let event = event_with_result("\u{1}".repeat(100 * 1024));
        let size = serialized_bytes(&event).unwrap();
        assert!(
            size > config.max_event_bytes && size < super::super::DEFAULT_INGESTION_MAX_EVENT_BYTES
        );
        sender.enqueue(event);
        let accepted = rx.try_recv().unwrap();
        assert_eq!(accepted.event_type, "tool_call_completed");
        let result = &accepted.tool_call_detail.as_ref().unwrap().result;
        assert_eq!(result.status, super::super::TraceBodyStatus::Truncated);
        assert_eq!(result.bytes, Some(100 * 1024));
        assert!(result.text.is_none());
    }

    #[test]
    fn compressible_text_cannot_bypass_the_original_event_limit() {
        let (mut sender, mut rx) = IngestionSender::for_tests(8);
        sender.trace_bodies = true;
        let config = IngestionConfig {
            max_event_bytes: 64 * 1024,
            ..Default::default()
        };
        sender.admission =
            super::super::IngestionAdmission::new(&config, sender.admission.stats.clone());
        sender.enqueue(event_with_result("A".repeat(64 * 1024)));
        assert_eq!(sender.dropped_before_acceptance_count(), 1);
        assert!(rx.try_recv().is_err());
        assert_eq!(
            sender
                .admission
                .stats
                .lock()
                .unwrap()
                .resident_bytes_current,
            0
        );
    }
}
