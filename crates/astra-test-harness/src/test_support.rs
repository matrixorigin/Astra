//! Test-only helpers that make subprocess fixtures deterministic.

#[cfg(unix)]
use std::{fs, io, os::unix::fs::PermissionsExt, path::Path, process::Command};

/// Only the copy process opens the executable for writing. A concurrent fork
/// in the test runner can inherit the source writer until exec, even after
/// the parent closes it. Publishing that inode would cause ETXTBSY on Linux.
#[cfg(unix)]
pub(crate) fn write_executable_shim(path: &Path, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let dir = tempfile::tempdir_in(parent)?;
    fs::write(dir.path().join("source"), contents)?;
    let status = Command::new("cp")
        .current_dir(dir.path())
        .args(["source", "shim"])
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "staging executable failed: {status}"
        )));
    }
    let shim = dir.path().join("shim");
    fs::set_permissions(&shim, fs::Permissions::from_mode(0o755))?;
    fs::rename(shim, path)
}

#[cfg(all(test, unix))]
mod tests {
    use super::write_executable_shim;

    #[test]
    fn parallel_fixtures_can_execute_each_published_revision() {
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let dir = tempfile::tempdir().unwrap();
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
                });
            }
        });
    }
}
