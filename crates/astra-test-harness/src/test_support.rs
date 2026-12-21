//! Test-only helpers that make subprocess fixtures deterministic.

#[cfg(unix)]
use std::io::{self, Write};
#[cfg(unix)]
use std::path::Path;

/// Close the writer before publishing so a concurrent exec cannot observe
/// a writable inode (`ETXTBSY`). A fixture must only flush its own writes.
#[cfg(unix)]
pub(crate) fn write_executable_shim(path: &Path, contents: impl AsRef<[u8]>) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut staged = tempfile::NamedTempFile::new_in(parent)?;
    staged.write_all(contents.as_ref())?;
    staged
        .as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o755))?;
    staged.as_file().sync_all()?;
    staged
        .into_temp_path()
        .persist(path)
        .map_err(|error| error.error)
}

#[cfg(all(test, unix))]
mod tests {
    use super::write_executable_shim;

    #[test]
    fn executable_shim_is_spawnable_after_atomic_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shim = dir.path().join("shim");
        for message in ["ready", "replaced"] {
            write_executable_shim(&shim, format!("#!/bin/sh\nprintf '{message}\\n'\n"))
                .expect("publish shim");
            let output = std::process::Command::new(&shim)
                .output()
                .expect("spawn published shim");
            assert!(output.status.success());
            assert_eq!(output.stdout, format!("{message}\n").as_bytes());
        }
    }
}
