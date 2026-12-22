//! Optional output filtering for foreground Bash on a user-controlled host.
//! Approval, audit, and exit classification always use the original command.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::OnceCell;

// RTK can run git status twice and mask the first failure, omit changes
// from git diff, or change testing.Verbose() by adding -json to go test.
const COMMANDS: &[&str] = &["cargo check", "cargo test"];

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

// No project config, credentials or secondary archive for probes or stdin filters.
fn isolated_rtk(binary: &Path) -> tokio::process::Command {
    let mut child = tokio::process::Command::new(binary);
    child
        .current_dir("/")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("RTK_TELEMETRY_DISABLED", "1")
        .env("RTK_TEE", "0")
        .env("RTK_RECALL", "0")
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    child
}

async fn probe(binary: &Path, args: &[&str]) -> Option<(i32, String)> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let mut child = isolated_rtk(binary)
            .args(args)
            .stdin(Stdio::null())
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

fn candidate(command: &str, roots: &[PathBuf]) -> Option<(&'static Path, usize)> {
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
    Some((binary, index))
}

async fn verified_identity(binary: &Path) -> Option<BinaryIdentity> {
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
    Some(current)
}

/// Fixed stdin-only operation. Never give RTK the original command or run Cargo twice.
pub struct OutputFilter {
    binary: &'static Path,
    identity: BinaryIdentity,
    filter: &'static str,
}

/// Capture the admitted executable before Cargo starts. Only a completed
/// foreground result that can benefit from filtering needs a version probe.
pub fn output_filter(
    command: &str,
    roots: &[PathBuf],
    admit: impl FnOnce(&str) -> bool,
) -> Option<OutputFilter> {
    let (binary, _) = candidate(command, roots)?;
    let filter = match command {
        "cargo test" => "cargo-test",
        "cargo check" => "log",
        _ => return None,
    };
    if !admit(&format!("{} pipe --filter {filter}", binary.display())) {
        return None;
    }
    Some(OutputFilter {
        binary,
        identity: identity(binary)?,
        filter,
    })
}

impl OutputFilter {
    /// Only replace a complete, successful preview with a smaller one. Bound
    /// both pipes and the entire child lifetime, including an unsupported CLI.
    pub async fn compact(self, input: &str) -> Option<String> {
        if input.is_empty() || identity(self.binary)? != self.identity {
            return None;
        }
        tokio::time::timeout(Duration::from_millis(500), async {
            if verified_identity(self.binary).await? != self.identity
                || identity(self.binary)? != self.identity
            {
                return None;
            }
            let mut child = isolated_rtk(self.binary)
                .args(["pipe", "--filter", self.filter])
                .stdin(Stdio::piped())
                .spawn()
                .ok()?;
            let mut stdin = child.stdin.take()?;
            let mut stdout = child.stdout.take()?.take(input.len() as u64);
            let mut output = String::new();
            tokio::try_join!(
                async move { stdin.write_all(input.as_bytes()).await },
                stdout.read_to_string(&mut output)
            )
            .ok()?;
            if output.len() >= input.len()
                || output.trim().is_empty()
                || !child.wait().await.ok()?.success()
            {
                return None;
            }
            Some(output)
        })
        .await
        .ok()?
    }
}

/// Called after original admission. The host must also admit the exact
/// proposed launch before any RTK probe. Never execute rewrite output.
pub async fn local_bash_command(
    command: &str,
    roots: &[PathBuf],
    admit: impl FnOnce(&str) -> bool,
) -> Option<String> {
    let (binary, index) = candidate(command, roots)?;
    // Don't opt the caller into a second archive of raw tool output.
    let launch = format!(
        "RTK_TEE=0 RTK_RECALL=0 RTK_TELEMETRY_DISABLED=1 {} {command}",
        binary.display()
    );
    if !admit(&launch) {
        tracing::debug!("RTK launch declined by Bash policy");
        return None;
    }
    let current = verified_identity(binary).await?;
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
