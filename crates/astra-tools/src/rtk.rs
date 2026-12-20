//! Optional output filtering for foreground Bash on a user-controlled host.
//! Approval, audit, and exit classification always use the original command.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::sync::OnceCell;

// Keep git diff raw to preserve every change. RTK adds -json to go test,
// which changes testing.Verbose() and can turn a failure into a skip.
const COMMANDS: &[&str] = &["git status", "cargo check", "cargo test"];

/// Resolve only the first PATH hit. Never probe a project tool, even if it
/// shadows an installation later on PATH. Homebrew uses a Cellar symlink.
fn installed_binary() -> Option<PathBuf> {
    let candidate = which::which("rtk").ok()?;
    let binary = candidate.canonicalize().ok()?;
    let mut bins = vec![
        PathBuf::from("/usr/bin"),
        PathBuf::from("/usr/local/bin"),
        PathBuf::from("/opt/homebrew/bin"),
    ];
    if let Some(home) = dirs::home_dir().and_then(|dir| dir.canonicalize().ok()) {
        bins.extend([home.join(".cargo/bin"), home.join(".local/bin")]);
    }
    if !bins.iter().any(|dir| candidate == dir.join("rtk")) {
        return None;
    }
    if !bins.iter().any(|dir| binary == dir.join("rtk"))
        && !["/opt/homebrew/Cellar/rtk", "/usr/local/Cellar/rtk"]
            .iter()
            .any(|dir| binary.starts_with(dir) && binary.ends_with("bin/rtk"))
    {
        return None;
    }
    // The only dynamic shell word is the absolute executable. If its path
    // requires quoting, retain ordinary Bash instead of interpolating it.
    binary
        .to_str()?
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"/._-+".contains(&b))
        .then_some(binary)
}

type BinaryIdentity = (u64, u64, i64, i64);

fn identity(binary: &Path) -> Option<BinaryIdentity> {
    use std::os::unix::fs::MetadataExt;
    let meta = binary.symlink_metadata().ok()?;
    // SAFETY: geteuid has no arguments or preconditions.
    let uid = unsafe { libc::geteuid() };
    if !meta.is_file() || meta.mode() & 0o022 != 0 || ![0, uid].contains(&meta.uid()) {
        return None;
    }
    Some((meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()))
}

// Probes receive fixed literals, no request credentials, no project config,
// and bounded stdout. Only the existing Bash owner runs the real command.
async fn probe(binary: &Path, args: &[&str]) -> Option<(i32, String)> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let mut child = tokio::process::Command::new(binary)
            .args(args)
            .current_dir("/")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("RTK_TELEMETRY_DISABLED", "1")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .ok()?;
        let mut output = String::new();
        child
            .stdout
            .take()?
            .take(512)
            .read_to_string(&mut output)
            .await
            .ok()?;
        if output.len() == 512 {
            return None;
        }
        let status = child.wait().await.ok()?.code()?;
        Some((status, output.trim_end_matches(['\r', '\n']).to_owned()))
    })
    .await
    .ok()?
}

fn valid_version(output: &str) -> bool {
    let Some(version) = output.strip_prefix("rtk ") else {
        return false;
    };
    let mut parts = version.split('.');
    (0..3).all(|_| parts.next().is_some_and(|part| part.parse::<u32>().is_ok()))
        && parts.next().is_none()
}

/// Called after original admission. The host must also admit the exact
/// proposed launch before any RTK probe. Never execute rewrite output.
pub async fn local_bash_command(
    command: &str,
    roots: &[PathBuf],
    admit: impl FnOnce(&str) -> bool,
) -> Option<String> {
    let index = COMMANDS.iter().position(|&allowed| allowed == command)?;
    if std::env::var_os("RTK_DISABLED").is_some_and(|value| value == "1") {
        tracing::debug!("RTK disabled by RTK_DISABLED");
        return None;
    }
    static BINARY: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    let Some(binary) = BINARY.get_or_init(installed_binary) else {
        tracing::debug!("RTK unavailable or outside supported install locations");
        return None;
    };
    for root in roots {
        if binary.starts_with(root.canonicalize().ok()?) {
            return None;
        }
    }
    // Don't opt the caller into a second archive of raw tool output.
    let launch = format!(
        "RTK_TEE=0 RTK_RECALL=0 RTK_TELEMETRY_DISABLED=1 {} {command}",
        binary.display()
    );
    if !admit(&launch) {
        tracing::debug!("RTK launch declined by Bash policy");
        return None;
    }
    let current = identity(binary)?;
    static VERSION: OnceCell<Option<BinaryIdentity>> = OnceCell::const_new();
    let verified = VERSION
        .get_or_init(|| async {
            let (0, version) = probe(binary, &["--version"]).await? else {
                return None;
            };
            valid_version(&version).then_some(current)
        })
        .await;
    if *verified != Some(current) {
        tracing::debug!("RTK executable changed or version check failed");
        return None;
    }
    static SUPPORTED: [OnceCell<bool>; COMMANDS.len()] =
        [const { OnceCell::const_new() }; COMMANDS.len()];
    let supported = SUPPORTED[index]
        .get_or_init(|| async {
            matches!(probe(binary, &["rewrite", "--", command]).await,
            Some((0 | 3, proposal)) if proposal == format!("rtk {command}"))
        })
        .await;
    if !supported || identity(binary)? != current {
        tracing::debug!("RTK rewrite unavailable or incompatible");
        return None;
    }
    tracing::debug!("Using local RTK for foreground Bash");
    Some(launch)
}
