//! Disposable, local read projections. A cursor is usable only for the same
//! journal generation and an uninterrupted chain of observed appends. No
//! writer waits for a projection, and no application data lives in this table.
use super::{
    JournalEvent, JournalEventType, JournalFileIdentity, JournalFileVersion, journal_file_identity,
    journal_file_path, journal_file_version, open_journal_file_is_current, peek_event_type,
    record_journal_read, validate_session_id,
};
use std::fs::{File, Metadata};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio_util::sync::CancellationToken;

// Limit the encoded record *before* deserialization or random-read allocation.
// A complete oversized event may change ownership; never silently skip it.
const MAX_RECORD_BYTES: usize = 8 * 1024 * 1024;

type Version = (JournalFileIdentity, JournalFileVersion);
type Witness = Mutex<Version>;
static READERS: OnceLock<Mutex<Vec<Weak<Witness>>>> = OnceLock::new();

// A missed update only costs a cold rebuild. Never infer append-only growth
// from inode and length: a truncate/regrow can include a different owner.
pub(super) fn note_append(before: &Metadata, file: &File, written: usize) {
    let Some(readers) = READERS.get() else { return };
    let Ok(mut readers) = readers.try_lock() else {
        return;
    };
    if readers.is_empty() {
        return;
    }
    let Some(old) = journal_file_identity(before).zip(journal_file_version(before)) else {
        return;
    };
    let mut after = None;
    readers.retain(|weak| {
        let Some(reader) = weak.upgrade() else {
            return false;
        };
        if let Ok(mut version) = reader.try_lock()
            && *version == old
        {
            let metadata = after.get_or_insert_with(|| file.metadata().ok());
            if let Some(metadata) = metadata
                && metadata.len() == before.len().saturating_add(written as u64)
                && let Some(next) = journal_file_version(metadata)
            {
                version.1 = next;
            }
        }
        true
    });
}

/// Resolve the local user's path on the calling thread, before blocking I/O.
#[derive(Clone, PartialEq, Eq)]
pub struct LocalJournalSource(PathBuf);

#[derive(Default)]
pub struct ProjectionCursor {
    witness: Option<Arc<Witness>>,
    offset: u64,
    // Pin the inode against reuse. This descriptor never holds a lock.
    file: Option<File>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RecordPosition {
    start: u64,
    len: u64,
}

impl RecordPosition {
    pub fn bytes(self) -> u64 {
        self.len
    }
}

impl LocalJournalSource {
    pub fn new(session: &str) -> io::Result<Self> {
        validate_session_id(session).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        Ok(Self(journal_file_path(session)))
    }

    /// Feed only complete records into a disposable index. Reset before
    /// visiting a new generation. Discard the index on any read error.
    pub fn refresh<T: Default>(
        &self,
        cursor: &mut ProjectionCursor,
        index: &mut T,
        cancel: &CancellationToken,
        interested: fn(JournalEventType) -> bool,
        mut visit: impl FnMut(&mut T, RecordPosition, JournalEvent),
    ) -> io::Result<()> {
        let mut file = File::open(&self.0)?;
        // Establish the length between writer batches, not during a short
        // write that may still roll back. Never hold a lock while decoding.
        // A dropped observer must not park a blocking worker behind a writer.
        loop {
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            match fs2::FileExt::try_lock_shared(&file) {
                Ok(()) => break,
                Err(e) if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(e) => return Err(e),
            }
        }
        let meta = file.metadata()?;
        let version = journal_file_identity(&meta).zip(journal_file_version(&meta));
        let reusable = cursor.witness.as_ref().is_some_and(|w| {
            w.lock()
                .is_ok_and(|known| Some(&*known) == version.as_ref())
        }) && cursor.offset <= meta.len();
        if !reusable {
            *cursor = ProjectionCursor::default();
            *index = T::default();
            if let Some(version) = version {
                let witness = Arc::new(Mutex::new(version));
                let mut readers = READERS
                    .get_or_init(Default::default)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                readers.retain(|reader| reader.strong_count() > 0);
                if readers.len() < 64 {
                    readers.push(Arc::downgrade(&witness));
                }
                cursor.witness = Some(witness);
            }
        }
        fs2::FileExt::unlock(&file)?;
        cursor.offset = scan_records(
            &mut file,
            cursor.offset,
            meta.len(),
            cancel,
            interested,
            |position, event| visit(index, position, event),
        )?;
        cursor.file = Some(file);
        self.validate(cursor)
    }

    /// Verify the open generation again after random reads, before publication.
    pub fn validate(&self, cursor: &ProjectionCursor) -> io::Result<()> {
        let file = cursor
            .file
            .as_ref()
            .ok_or_else(|| io::Error::other("no journal snapshot"))?;
        if !open_journal_file_is_current(file, &self.0)?
            || !cursor.witness.as_ref().is_none_or(|w| {
                let Ok(version) = w.lock() else { return false };
                super::journal_snapshot_version(file)
                    .is_ok_and(|current| current.as_ref() == Some(&*version))
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "journal changed during projection",
            ));
        }
        Ok(())
    }
}

// Serde streams ignored payloads, but buffers field names and enum tags and
// tracks nested containers. Bound those *before* handing each chunk to serde,
// which remains responsible for syntax, duplicate type fields and unknown tags.
const MAX_HEADER_TOKEN_BYTES: usize = 4096;
const MAX_HEADER_DEPTH: usize = 128;

#[derive(Default)]
struct HeaderBudget {
    depth: usize,
    in_string: bool,
    escaped: bool,
    key: bool,
    type_value: bool,
    token: Vec<u8>,
}

impl HeaderBudget {
    fn check(&mut self, chunk: &[u8]) -> io::Result<()> {
        for &b in chunk {
            if self.in_string {
                let closing = !self.escaped && b == b'"';
                self.escaped = !self.escaped && b == b'\\';
                if self.key || self.type_value {
                    if !closing && self.token.len() > MAX_HEADER_TOKEN_BYTES {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    self.token.push(b);
                    if closing {
                        self.type_value = self.key
                            && serde_json::from_slice::<String>(&self.token)
                                .is_ok_and(|key| key == "type");
                        self.key = false;
                        self.token.clear();
                    }
                }
                self.in_string = !closing;
                continue;
            }
            if b.is_ascii_whitespace() || b == b':' {
                continue;
            }
            // Reject serde's alternative struct-array and externally tagged
            // enum forms: only an object with a string type is a wire header.
            if (self.depth == 0 && b != b'{') || (self.type_value && b != b'"') {
                return Err(io::ErrorKind::InvalidData.into());
            }
            match b {
                b'"' => {
                    self.in_string = true;
                    if self.key || self.type_value {
                        self.token.push(b);
                    }
                }
                b'{' | b'[' => {
                    self.depth += 1;
                    if self.depth > MAX_HEADER_DEPTH {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    self.key = self.depth == 1;
                }
                b'}' | b']' => self.depth -= 1,
                b',' if self.depth == 1 => self.key = true,
                _ => {}
            }
        }
        Ok(())
    }
}

struct HeaderRead<'a, R> {
    input: R,
    cancel: &'a CancellationToken,
    budget: HeaderBudget,
}

impl<R: Read> Read for HeaderRead<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            // Read::bytes retries Interrupted, so map cancellation outside serde.
            return Err(io::ErrorKind::Other.into());
        }
        let n = self.input.read(buf)?;
        self.budget.check(&buf[..n])?;
        Ok(n)
    }
}

fn scan_records(
    file: &mut File,
    start: u64,
    end: u64,
    cancel: &CancellationToken,
    interested: fn(JournalEventType) -> bool,
    mut visit: impl FnMut(RecordPosition, JournalEvent),
) -> io::Result<u64> {
    if start == end {
        return Ok(start);
    }
    file.seek(SeekFrom::Start(start))?;
    let mut reader = BufReader::new(file).take(end - start);
    let mut offset = start;
    let mut count = 0;
    let mut line = Vec::new();
    let mut len = 0u64;
    loop {
        if cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            if offset + len != end {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            break;
        }
        let newline = chunk.iter().position(|&b| b == b'\n');
        let n = newline.map_or(chunk.len(), |i| i + 1);
        len += n as u64;
        // An arbitrarily long torn tail is not committed. Drain it in bounded
        // chunks without allocating more memory or advancing the cursor.
        if len <= MAX_RECORD_BYTES as u64 {
            line.extend_from_slice(&chunk[..n]);
        }
        reader.consume(n);
        if newline.is_none() {
            continue;
        }
        if len > MAX_RECORD_BYTES as u64 {
            let input = reader.get_mut();
            input.seek(SeekFrom::Start(offset))?;
            let record = BufReader::new(HeaderRead {
                input: input.take(len),
                cancel,
                budget: HeaderBudget::default(),
            });
            let header = serde_json::from_reader::<_, super::EventHeader>(record);
            if cancel.is_cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if !header.is_ok_and(|h| !interested(h.event_type)) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            record_journal_read(
                astra_core::history_work::HistoryWorkSite::SessionJournalAppendDeltaRead,
                len as usize,
                0,
            );
        } else {
            let text = std::str::from_utf8(&line).map_err(io::Error::other)?;
            if peek_event_type(text).is_some_and(interested) {
                let event = serde_json::from_str(text).map_err(io::Error::other)?;
                visit(RecordPosition { start: offset, len }, event);
                count += 1;
            }
        }
        offset += len;
        line.clear();
        len = 0;
    }
    record_journal_read(
        astra_core::history_work::HistoryWorkSite::SessionJournalAppendDeltaRead,
        (end - start) as usize,
        count,
    );
    Ok(offset)
}

impl ProjectionCursor {
    /// Revisit only the committed prefix of this same open snapshot. As for
    /// random reads, the caller must validate the generation before publication.
    pub fn replay(
        &mut self,
        cancel: &CancellationToken,
        interested: fn(JournalEventType) -> bool,
        visit: impl FnMut(RecordPosition, JournalEvent),
    ) -> io::Result<()> {
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("no journal snapshot"))?;
        if scan_records(file, 0, self.offset, cancel, interested, visit)? != self.offset {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(())
    }

    pub fn read_record(&mut self, position: RecordPosition) -> io::Result<JournalEvent> {
        if position.len > MAX_RECORD_BYTES as u64 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("no journal snapshot"))?;
        file.seek(SeekFrom::Start(position.start))?;
        let mut bytes = vec![0; position.len as usize];
        file.read_exact(&mut bytes)?;
        record_journal_read(
            astra_core::history_work::HistoryWorkSite::SessionJournalAppendDeltaRead,
            bytes.len(),
            1,
        );
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn journal_fanout_skips_only_unrelated_large_events_on_append_and_replay() {
        use super::super::{JournalWriter, OwnerScope};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bounded.jsonl");
        let writer =
            JournalWriter::from_path(OwnerScope::local_user(), "bounded", path.clone()).unwrap();
        let source = LocalJournalSource(path);
        let mut cursor = ProjectionCursor::default();
        let cancel = CancellationToken::new();
        let interested = |ty| {
            matches!(
                ty,
                JournalEventType::AgentSpawned | JournalEventType::AgentTerminated
            )
        };
        let mut seen = Vec::new();
        let mut refresh = |cursor: &mut ProjectionCursor| {
            source.refresh(cursor, &mut seen, &cancel, interested, |v, _, e| {
                v.push(e.event_type)
            })
        };
        writer
            .append(&JournalEvent::base(
                JournalEventType::AgentSpawned,
                Some("bounded"),
            ))
            .unwrap();
        refresh(&mut cursor).unwrap();
        let mut large = JournalEvent::llm_request_full(
            Some("bounded"),
            1,
            1,
            serde_json::json!({"messages":["x".repeat(MAX_RECORD_BYTES)]}),
        );
        writer.append(&large).unwrap();
        writer
            .append(&JournalEvent::base(
                JournalEventType::AgentTerminated,
                Some("bounded"),
            ))
            .unwrap();
        refresh(&mut cursor).unwrap();
        assert_eq!(
            seen,
            [
                JournalEventType::AgentSpawned,
                JournalEventType::AgentTerminated
            ]
        );
        let mut replay = Vec::new();
        cursor
            .replay(&cancel, interested, |_, e| replay.push(e.event_type))
            .unwrap();
        assert_eq!(replay, seen);
        large.event_type = JournalEventType::AgentSpawned;
        writer.append(&large).unwrap();
        assert_eq!(
            source
                .refresh(&mut cursor, &mut (), &cancel, interested, |_, _, _| {})
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn journal_fanout_bounds_header_tokens_across_chunks() {
        for prefix in [r#"{""#, r#"{"t\u0079pe":""#] {
            let mut budget = HeaderBudget::default();
            for chunk in prefix.as_bytes().chunks(1) {
                budget.check(chunk).unwrap();
            }
            budget.check(&[b'x'; MAX_HEADER_TOKEN_BYTES]).unwrap();
            assert_eq!(
                budget.check(b"x").unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        let mut budget = HeaderBudget::default();
        budget.check(br#"{"metadata":"#).unwrap();
        assert!(budget.check(&[b'['; MAX_HEADER_DEPTH]).is_err());
    }

    #[test]
    fn journal_fanout_rejects_ambiguous_headers_and_honors_cancel() {
        let cancel = CancellationToken::new();
        let parse = |input: &[u8]| {
            let reader = HeaderRead {
                input,
                cancel: &cancel,
                budget: HeaderBudget::default(),
            };
            serde_json::from_reader::<_, super::super::EventHeader>(BufReader::with_capacity(
                1, reader,
            ))
        };
        let valid = br#"{"metadata":{"type":"agent_spawned","text":"\"},\\"},"t\u0079pe":"turn"}"#;
        assert_eq!(parse(valid).unwrap().event_type, JournalEventType::Turn);
        assert!(parse(br#"{"type":"turn","t\u0079pe":"agent_spawned"}"#).is_err());
        assert!(parse(br#"{"type":{"turn":null}}"#).is_err());
        assert!(parse(br#"["turn"]"#).is_err());
        cancel.cancel();
        assert!(parse(valid).is_err());
    }

    #[test]
    fn journal_fanout_oversized_tail_only_fails_once_committed() {
        let mut journal = tempfile::NamedTempFile::new().unwrap();
        let event = JournalEvent::session_start(Some("bounded"), None);
        writeln!(journal, "{}", serde_json::to_string(&event).unwrap()).unwrap();
        let committed = journal.as_file().metadata().unwrap().len();
        // Sparse tail: much larger than the scan buffer, without allocating it.
        journal
            .as_file()
            .set_len(committed + 3 * MAX_RECORD_BYTES as u64)
            .unwrap();
        let source = LocalJournalSource(journal.path().to_owned());
        let mut cursor = ProjectionCursor::default();
        let mut seen = 0;
        let cancel = CancellationToken::new();
        let refresh = |cursor: &mut ProjectionCursor, seen: &mut usize| {
            source.refresh(cursor, seen, &cancel, |_| true, |n, _, _| *n += 1)
        };
        refresh(&mut cursor, &mut seen).unwrap();
        assert_eq!(cursor.offset, committed);
        assert_eq!(seen, 1);
        journal.seek(SeekFrom::End(0)).unwrap();
        journal.write_all(b"\n").unwrap();
        assert_eq!(
            refresh(&mut cursor, &mut seen).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn journal_fanout_replay_is_cancellable_and_excludes_later_appends() {
        let mut journal = tempfile::NamedTempFile::new().unwrap();
        let event = JournalEvent::session_start(Some("bounded"), None);
        let line = serde_json::to_string(&event).unwrap();
        writeln!(journal, "{line}\n{line}").unwrap();
        let source = LocalJournalSource(journal.path().to_owned());
        let mut cursor = ProjectionCursor::default();
        let cancel = CancellationToken::new();
        source
            .refresh(&mut cursor, &mut (), &cancel, |_| true, |_, _, _| {})
            .unwrap();
        writeln!(journal, "{line}").unwrap();
        let mut seen = 0;
        cursor.replay(&cancel, |_| true, |_, _| seen += 1).unwrap();
        assert_eq!(seen, 2);
        let error = cursor
            .replay(&cancel, |_| true, |_, _| cancel.cancel())
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    }
}
