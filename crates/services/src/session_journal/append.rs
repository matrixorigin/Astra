//! Local JSONL writes under the caller's exclusive file lock.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

#[cfg(test)]
thread_local! {
    pub(super) static FAIL_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Failure boundaries of the local journal writers.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AppendKind {
    /// The caller may retry the whole batch after an unsuccessful write.
    SessionBatch,
    /// Exact readback can settle a complete turn even if a later diagnostic
    /// in the same append failed.
    CanonicalCommit,
    /// Step replay keeps malformed legacy fragments separate from new events.
    StepEvent,
}

/// Append one or more newline-terminated records to an exclusively locked,
/// readable O_APPEND file. The caller owns the success durability fence.
/// A failed sync is ambiguous and must never cause a successful write to
/// be truncated.
pub fn append_locked_jsonl(file: &mut File, batch: &[u8], kind: AppendKind) -> io::Result<()> {
    if !batch.ends_with(b"\n") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unterminated JSONL batch",
        ));
    }
    let before = file.metadata()?;
    let mut start = before.len();
    if start > 0 {
        file.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            // Never turn an unconfirmed session record into a complete
            // one. It could contain a local continuation privacy boundary.
            if kind != AppendKind::StepEvent {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal has a non-empty unterminated tail",
                ));
            }
            file.write_all(b"\n")?;
            start += 1;
        }
    }

    // Track bytes accepted by write(2) so a short write followed by ENOSPC
    // cannot strand a partial record or duplicate a retried batch.
    let mut written = 0;
    #[cfg(test)]
    let fail_after = FAIL_AFTER.take();
    while written < batch.len() {
        let remaining = &batch[written..];
        #[cfg(not(test))]
        let result = file.write(remaining);
        #[cfg(test)]
        let result = match fail_after {
            Some(limit) if written >= limit => Err(io::ErrorKind::StorageFull.into()),
            Some(limit) => file.write(&remaining[..remaining.len().min(limit - written)]),
            None => file.write(remaining),
        };
        let error = match result {
            Ok(0) => io::Error::from(io::ErrorKind::WriteZero),
            Ok(n) => {
                written += n;
                continue;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => error,
        };
        if let Err(cleanup) = rollback_short_write(file, start, &batch[..written], kind) {
            return Err(io::Error::new(
                error.kind(),
                format!("journal append failed: {error}; could not confirm rollback: {cleanup}"),
            ));
        }
        return Err(error);
    }
    if kind != AppendKind::StepEvent {
        super::projection::note_append(&before, file, written);
    }
    Ok(())
}

fn rollback_short_write(
    file: &File,
    start: u64,
    written: &[u8],
    kind: AppendKind,
) -> io::Result<()> {
    let keep = match kind {
        AppendKind::CanonicalCommit => written
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or(0, |i| i + 1),
        AppendKind::SessionBatch | AppendKind::StepEvent => 0,
    };
    if written.len() == keep {
        return Ok(());
    }
    // Cooperating writers hold the same inode lock. Refuse to truncate
    // unexpected growth or shrinkage by an external writer.
    if file.metadata()?.len() != start + written.len() as u64 {
        return Err(io::Error::other("journal length changed while locked"));
    }
    file.set_len(start + keep as u64)?;
    file.sync_data()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_event_short_write_preserves_the_previous_event_and_allows_retry() {
        let mut file = tempfile::tempfile().unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        let first = b"{\"event\":1}\n";
        let second = b"{\"event\":2}\n";
        append_locked_jsonl(&mut file, first, AppendKind::StepEvent).unwrap();
        FAIL_AFTER.set(Some(4));
        let error = append_locked_jsonl(&mut file, second, AppendKind::StepEvent).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        append_locked_jsonl(&mut file, second, AppendKind::StepEvent).unwrap();
        file.rewind().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, [first.as_slice(), second.as_slice()].concat());
    }
}
