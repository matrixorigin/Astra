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
        let start = cursor.offset;
        let mut count = 0;
        if start < meta.len() {
            file.seek(SeekFrom::Start(start))?;
            let mut reader = BufReader::new((&mut file).take(meta.len() - start));
            let mut line = Vec::new();
            loop {
                line.clear();
                // Check between bounded reads even for a single huge JSONL record.
                loop {
                    if cancel.is_cancelled() {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    let n = (&mut reader).take(64 * 1024).read_until(b'\n', &mut line)?;
                    if n == 0 || line.ends_with(b"\n") {
                        break;
                    }
                }
                let len = line.len() as u64;
                if !line.ends_with(b"\n") {
                    break;
                }
                let position = RecordPosition {
                    start: cursor.offset,
                    len,
                };
                cursor.offset += len;
                let text = std::str::from_utf8(&line).map_err(io::Error::other)?;
                if peek_event_type(text).is_some_and(interested) {
                    let event = serde_json::from_str(text).map_err(io::Error::other)?;
                    visit(index, position, event);
                    count += 1;
                }
            }
            record_journal_read(
                astra_core::history_work::HistoryWorkSite::SessionJournalAppendDeltaRead,
                (meta.len() - start) as usize,
                count,
            );
        }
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

impl ProjectionCursor {
    pub fn read_record(&mut self, position: RecordPosition) -> io::Result<JournalEvent> {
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
