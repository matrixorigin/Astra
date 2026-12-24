//! Git diff presentation for the REPL — terminal renderer today, IDE sink later.
//!
//! Design: [`DiffSink`] is the extension point. [`TerminalDiffSink`] prints colored
//! unified diffs. A future `IdeDiffSink` can reuse [`summarize_unified_diff`] /
//! parsed hunks for MCP / editor RPC.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};

use crossterm::style::Stylize;

use crate::cli::terminal_hyperlinks::{
    osc8_link, sanitize_osc8_component, terminal_hyperlinks_enabled,
};

/// Max bytes read from `git diff` / `git show` (avoid OOM on huge trees).
const MAX_DIFF_BYTES: usize = 2_000_000;
/// Stop rendering after this many lines (tail message points to narrowed `/diff -- <path>`).
const MAX_RENDER_LINES: usize = 8_000;

/// Compare working tree / index against commits (default matches common IDE “vs HEAD”).
#[derive(Clone, Debug)]
pub(crate) enum DiffScope {
    /// `git diff HEAD` — all local changes vs last commit (staged + unstaged).
    VsHead,
    /// `git diff --cached` — staged vs `HEAD`.
    Staged,
    /// `git diff` — unstaged only.
    Unstaged,
    /// `git show <rev>` — single commit patch.
    Show { rev: String },
    /// `git diff --stat HEAD` — file list + counts only.
    StatHead,
}

/// Cheap stats for a banner line.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DiffStats {
    pub files: usize,
    pub lines_added: usize,
    pub lines_removed: usize,
}

/// Receives structured diff output — implement for terminal now, IDE extension later.
pub(crate) trait DiffSink {
    fn header(&mut self, line: &str);
    fn stats_line(&mut self, stats: DiffStats);
    fn meta(&mut self, line: &str);
    fn hunk_header(&mut self, line: &str);
    fn add_line(&mut self, line: &str);
    fn del_line(&mut self, line: &str);
    fn context_line(&mut self, line: &str);
}

/// Colored unified diff for the terminal.
pub(crate) struct TerminalDiffSink {
    pub width: usize,
    lines_out: usize,
    truncated: bool,
}

impl TerminalDiffSink {
    pub fn new(width: usize) -> Self {
        Self {
            width: width.max(40),
            lines_out: 0,
            truncated: false,
        }
    }

    fn clip_with(&self, s: &str, max_chars: usize) -> String {
        let w = max_chars.max(1);
        if s.chars().count() <= w {
            return s.to_string();
        }
        let mut out = String::new();
        for (n, ch) in s.chars().enumerate() {
            if n + 1 >= w {
                out.push('…');
                break;
            }
            out.push(ch);
        }
        out
    }

    fn clip(&self, s: &str) -> String {
        self.clip_with(s, self.width.saturating_sub(1))
    }

    fn bump(&mut self) -> bool {
        self.lines_out += 1;
        if self.lines_out > MAX_RENDER_LINES {
            self.truncated = true;
            return false;
        }
        true
    }
}

fn strip_diff_path_prefix(path: &str) -> &str {
    path.strip_prefix("a/")
        .or_else(|| path.strip_prefix("b/"))
        .unwrap_or(path)
}

fn file_uri_for_diff_path(path: &str) -> String {
    let clean = sanitize_osc8_component(strip_diff_path_prefix(path));
    if clean.starts_with('/') {
        format!("file://{clean}")
    } else {
        format!("file://./{clean}")
    }
}

fn hyperlink_diff_path_meta(line: &str) -> String {
    if !terminal_hyperlinks_enabled() {
        return line.to_string();
    }
    for prefix in ["--- ", "+++ "] {
        if let Some(path) = line.strip_prefix(prefix) {
            if path == "/dev/null" {
                return line.to_string();
            }
            let link = osc8_link(&file_uri_for_diff_path(path), path);
            return format!("{prefix}{link}");
        }
    }
    line.to_string()
}

impl DiffSink for TerminalDiffSink {
    fn header(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        stdout_println!("{}", self.clip(line).magenta().bold());
    }

    fn stats_line(&mut self, stats: DiffStats) {
        if !self.bump() {
            return;
        }
        let s = format!(
            "  {} file(s)  +{}  -{}",
            stats.files, stats.lines_added, stats.lines_removed
        );
        stdout_println!("{}", s.green());
    }

    fn meta(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        let line = hyperlink_diff_path_meta(line);
        stdout_println!("{}", self.clip(&line).dim());
    }

    fn hunk_header(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        let max_chars = self.width.saturating_sub(3);
        stdout_print!("{}", "│ ".dim());
        stdout_println!("{}", self.clip_with(line, max_chars).magenta());
    }

    fn add_line(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        let body = line.strip_prefix('+').unwrap_or(line);
        let max_body = self.width.saturating_sub(4);
        let body_clip = self.clip_with(body, max_body);
        stdout_print!("{}", "│ ".dim());
        stdout_print!("{}", "+".green().bold());
        stdout_println!("{}", body_clip.green());
    }

    fn del_line(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        let body = line.strip_prefix('-').unwrap_or(line);
        let max_body = self.width.saturating_sub(4);
        let body_clip = self.clip_with(body, max_body);
        stdout_print!("{}", "│ ".dim());
        stdout_print!("{}", "-".red().bold());
        stdout_println!("{}", body_clip.red());
    }

    fn context_line(&mut self, line: &str) {
        if !self.bump() {
            return;
        }
        let max_chars = self.width.saturating_sub(3);
        stdout_print!("{}", "│ ".dim());
        stdout_println!("{}", self.clip_with(line, max_chars).dim());
    }
}

impl TerminalDiffSink {
    pub fn finish(&mut self) {
        if self.truncated {
            stdout_println!(
                "{}",
                format!(
                    "  … output truncated (>{MAX_RENDER_LINES} lines). Narrow with: /diff <path>"
                )
                .yellow()
            );
        }
        let _ = crate::cli::stream::output_sink::flush_stdout();
    }
}

/// Scan unified diff text for `diff --git` and +/- line counts.
pub(crate) fn summarize_unified_diff(text: &str) -> DiffStats {
    let mut stats = DiffStats::default();
    let mut in_hunk = false;
    for line in text.lines() {
        if line.starts_with("diff --git ") {
            stats.files += 1;
            in_hunk = false;
        } else if line.starts_with("@@") {
            in_hunk = true;
        } else if in_hunk {
            // File headers are outside hunks. Within a hunk, another '+' or
            // '-' is part of the changed line's content, not a header.
            if line.starts_with('+') {
                stats.lines_added += 1;
            } else if line.starts_with('-') {
                stats.lines_removed += 1;
            }
        }
    }
    stats
}

/// Classify and forward one line of unified diff.
pub(crate) fn render_diff_line(sink: &mut impl DiffSink, line: &str) {
    if line.starts_with("diff --git ") {
        sink.header(line);
        return;
    }
    if line.starts_with("index ")
        || line.starts_with("new file mode")
        || line.starts_with("deleted file mode")
        || line.starts_with("similarity index")
        || line.starts_with("rename from")
        || line.starts_with("rename to")
        || line.starts_with("Binary files ")
    {
        sink.meta(line);
        return;
    }
    if line.starts_with("--- ") || line.starts_with("+++ ") {
        sink.meta(line);
        return;
    }
    if line.starts_with("@@") {
        sink.hunk_header(line);
        return;
    }
    if let Some(body) = line.strip_prefix('+') {
        sink.add_line(&format!("+{body}"));
        return;
    }
    if let Some(body) = line.strip_prefix('-') {
        sink.del_line(&format!("-{body}"));
        return;
    }
    if line.starts_with('\\') {
        sink.meta(line);
        return;
    }
    sink.context_line(line);
}

fn is_git_repo(root: &Path) -> bool {
    Command::new("git")
        .args(["-C", root.to_str().unwrap_or("."), "rev-parse", "--git-dir"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Run git in `repo_root`; returns stdout UTF-8 or error message.
fn git_output(repo_root: &Path, args: &[String]) -> Result<String, String> {
    let mut child = Command::new("git")
        .current_dir(repo_root)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("git failed to start: {e}"))?;

    // Drain both pipes concurrently. Git can write warnings while producing a
    // diff, and reading one pipe to completion before the other can deadlock.
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "git did not provide stdout".to_string())?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| "git did not provide stderr".to_string())?;
    let stderr_thread = std::thread::spawn(move || {
        let mut reader = stderr;
        let mut bytes = Vec::new();
        reader.by_ref().take(64 * 1024).read_to_end(&mut bytes)?;
        std::io::copy(&mut reader, &mut std::io::sink())?;
        Ok::<_, std::io::Error>(bytes)
    });
    let mut stdout_bytes = Vec::new();
    let read = stdout
        .take((MAX_DIFF_BYTES + 1) as u64)
        .read_to_end(&mut stdout_bytes);
    let oversized = stdout_bytes.len() > MAX_DIFF_BYTES;
    if oversized || read.is_err() {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|e| format!("git process failed: {e}"))?;
    let stderr_bytes = stderr_thread
        .join()
        .map_err(|_| "git error reader panicked".to_string())?
        .map_err(|e| format!("failed to read git error: {e}"))?;
    read.map_err(|e| format!("failed to read git output: {e}"))?;
    if oversized {
        return Err(format!(
            "diff output exceeds {} MB — narrow with a path",
            MAX_DIFF_BYTES / 1_000_000
        ));
    }
    if !status.success() {
        let err = String::from_utf8_lossy(&stderr_bytes);
        let msg = err.trim();
        if msg.is_empty() {
            return Err("git exited with an error".into());
        }
        return Err(msg.to_string());
    }
    Ok(String::from_utf8_lossy(&stdout_bytes).into_owned())
}

/// Fetch raw unified diff text for the given scope and path filters.
pub(crate) fn fetch_git_diff_text(
    repo_root: &Path,
    scope: DiffScope,
    paths: &[String],
) -> Result<String, String> {
    if !is_git_repo(repo_root) {
        return Err("not a git repository (or git not installed)".into());
    }

    let mut args: Vec<String> = vec![
        "-c".into(),
        "core.pager=".into(),
        "diff".into(),
        "--no-color".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
    ];

    match &scope {
        DiffScope::VsHead => args.push("HEAD".into()),
        DiffScope::Staged => args.push("--cached".into()),
        DiffScope::Unstaged => {}
        DiffScope::Show { .. } | DiffScope::StatHead => {
            return Err("internal: use fetch_git_show_patch or fetch_git_diff_stat_head".into());
        }
    }

    if !paths.is_empty() {
        args.push("--".into());
        for p in paths {
            args.push(p.clone());
        }
    }

    git_output(repo_root, &args)
}

pub(crate) fn fetch_git_show_patch(
    repo_root: &Path,
    rev: &str,
    paths: &[String],
) -> Result<String, String> {
    if !is_git_repo(repo_root) {
        return Err("not a git repository (or git not installed)".into());
    }
    if rev.trim().is_empty() || rev.starts_with('-') || rev.contains(['\0', '\n', '\r']) {
        return Err("invalid revision; use a commit, tag, or branch name".into());
    }
    let args: Vec<String> = vec![
        "-c".into(),
        "core.pager=".into(),
        "show".into(),
        "--no-color".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "-p".into(),
        "--end-of-options".into(),
        rev.to_string(),
    ]
    .into_iter()
    .chain((!paths.is_empty()).then(|| "--".into()))
    .chain(paths.iter().cloned())
    .collect();
    git_output(repo_root, &args)
}

pub(crate) fn fetch_git_diff_stat_head(
    repo_root: &Path,
    paths: &[String],
) -> Result<String, String> {
    if !is_git_repo(repo_root) {
        return Err("not a git repository (or git not installed)".into());
    }
    let mut args = vec![
        "-c".into(),
        "core.pager=".into(),
        "diff".into(),
        "--no-color".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "HEAD".into(),
        "--stat".into(),
        "--stat-width=100".into(),
    ];
    if !paths.is_empty() {
        args.push("--".into());
        for p in paths {
            args.push(p.clone());
        }
    }
    git_output(repo_root, &args)
}

/// Parse `/diff` arguments: optional mode word then path list.
fn parse_diff_args(arg: &str) -> Result<(DiffScope, Vec<String>), String> {
    let tokens =
        shell_words::split(arg).map_err(|_| "Unclosed quote in diff arguments.".to_string())?;
    if tokens.is_empty() {
        return Ok((DiffScope::VsHead, vec![]));
    }
    Ok(match tokens[0].as_str() {
        "staged" => (DiffScope::Staged, tokens[1..].to_vec()),
        "unstaged" | "patch" => (DiffScope::Unstaged, tokens[1..].to_vec()),
        "stat" => (DiffScope::StatHead, tokens[1..].to_vec()),
        "show" => {
            let rev = tokens.get(1).cloned().unwrap_or_default();
            let paths = if tokens.len() > 2 {
                tokens[2..].to_vec()
            } else {
                vec![]
            };
            (DiffScope::Show { rev }, paths)
        }
        _ => (DiffScope::VsHead, tokens),
    })
}

/// Load a bounded, uncoloured diff for a TUI reader. The terminal renderer
/// remains the presentation owner for line-mode output, while this helper
/// keeps Git invocation and size limits in one place for both surfaces.
pub(crate) fn fetch_diff_for_tui(
    repo_root: &Path,
    arg: &str,
) -> Result<(DiffScope, String), String> {
    let (scope, paths) = parse_diff_args(arg)?;
    let text = match &scope {
        DiffScope::Show { rev } if rev.is_empty() => {
            return Err("Usage: /diff show <rev> [path…]".into());
        }
        DiffScope::Show { rev } => fetch_git_show_patch(repo_root, rev, &paths)?,
        DiffScope::StatHead => fetch_git_diff_stat_head(repo_root, &paths)?,
        _ => fetch_git_diff_text(repo_root, scope.clone(), &paths)?,
    };
    Ok((scope, text))
}

/// Entry: print diff for cwd. Uses `git` binary for true unified diffs (line-accurate review).
pub(crate) fn run_diff_command(repo_root: &Path, arg: &str, term_width: usize) {
    let t = arg.trim();
    if matches!(t.split_whitespace().next(), Some("help" | "-h" | "--help")) {
        print_diff_usage();
        return;
    }

    let (scope, paths) = match parse_diff_args(arg) {
        Ok(parsed) => parsed,
        Err(error) => {
            eprintln!("{}", error.yellow());
            return;
        }
    };

    eprintln!();
    match scope {
        DiffScope::Show { rev } if rev.is_empty() => {
            eprintln!("{}", "  Usage: /diff show <rev> [paths…]".yellow());
        }
        DiffScope::Show { rev } => {
            eprintln!("{}", format!("  ─── git show {rev} ───").dim());
            match fetch_git_show_patch(repo_root, &rev, &paths) {
                Ok(text) => {
                    let stats = summarize_unified_diff(&text);
                    let mut sink = TerminalDiffSink::new(term_width);
                    sink.stats_line(stats);
                    for line in text.lines() {
                        render_diff_line(&mut sink, line);
                    }
                    sink.finish();
                }
                Err(e) => eprintln!("{}", format!("  ✗ {e}").red()),
            }
        }
        DiffScope::StatHead => {
            eprintln!("{}", "  ─── git diff HEAD --stat ───".dim());
            match fetch_git_diff_stat_head(repo_root, &paths) {
                Ok(text) => {
                    if text.trim().is_empty() {
                        eprintln!("{}", "  No changes.".dim());
                    } else {
                        for line in text.lines() {
                            stdout_println!("{}", line);
                        }
                        let _ = crate::cli::stream::output_sink::flush_stdout();
                    }
                }
                Err(e) => eprintln!("{}", format!("  ✗ {e}").red()),
            }
        }
        _ => {
            let label = match scope {
                DiffScope::VsHead => "git diff HEAD",
                DiffScope::Staged => "git diff --cached",
                DiffScope::Unstaged => "git diff",
                _ => "git diff",
            };
            eprintln!("{}", format!("  ─── {label} ───").dim());
            match fetch_git_diff_text(repo_root, scope, &paths) {
                Ok(text) => {
                    let trimmed = text.trim_end();
                    if trimmed.is_empty()
                        || trimmed == "No changes"
                        || trimmed == "No staged changes"
                    {
                        eprintln!("{}", "  No changes.".dim());
                        return;
                    }
                    let stats = summarize_unified_diff(&text);
                    let mut sink = TerminalDiffSink::new(term_width);
                    sink.stats_line(stats);
                    for line in text.lines() {
                        render_diff_line(&mut sink, line);
                    }
                    sink.finish();
                }
                Err(e) => eprintln!("{}", format!("  ✗ {e}").red()),
            }
        }
    }
}

fn print_diff_usage() {
    eprintln!();
    eprintln!(
        "{}",
        "  /diff — review changes (unified diff, colored)"
            .magenta()
            .bold()
    );
    eprintln!(
        "{}",
        "  /diff              all local changes vs HEAD (staged + unstaged)".dim()
    );
    eprintln!("{}", "  /diff staged       staged vs HEAD".dim());
    eprintln!("{}", "  /diff unstaged     unstaged only".dim());
    eprintln!(
        "{}",
        "  /diff stat         short file list + line counts".dim()
    );
    eprintln!("{}", "  /diff show <rev>   single-commit patch".dim());
    eprintln!(
        "{}",
        "  /diff <path> …     limit to paths (any mode: put after keywords)".dim()
    );
    eprintln!(
        "{}",
        "  IDE: diff rendering is pluggable (see diff_presenter::DiffSink).".dim()
    );
}

#[cfg(test)]
mod tests {
    use super::{
        DiffScope, DiffSink, DiffStats, hyperlink_diff_path_meta, parse_diff_args,
        render_diff_line, summarize_unified_diff,
    };

    struct CollectSink(Vec<String>);

    impl DiffSink for CollectSink {
        fn header(&mut self, line: &str) {
            self.0.push(format!("H:{line}"));
        }
        fn stats_line(&mut self, stats: DiffStats) {
            self.0.push(format!(
                "S:{}+{}-{}",
                stats.files, stats.lines_added, stats.lines_removed
            ));
        }
        fn meta(&mut self, line: &str) {
            self.0.push(format!("M:{line}"));
        }
        fn hunk_header(&mut self, line: &str) {
            self.0.push(format!("@:{line}"));
        }
        fn add_line(&mut self, line: &str) {
            self.0.push(format!("A:{line}"));
        }
        fn del_line(&mut self, line: &str) {
            self.0.push(format!("D:{line}"));
        }
        fn context_line(&mut self, line: &str) {
            self.0.push(format!("C:{line}"));
        }
    }

    #[test]
    fn summarize_counts_files_and_lines() {
        let u = r"diff --git a/x b/x
--- a/x
+++ b/x
@@ -1 +1 @@
-old
+new
diff --git a/y b/y
--- a/y
+++ b/y
@@ -0,0 +1,2 @@
+a
+b
";
        let s = summarize_unified_diff(u);
        assert_eq!(s.files, 2);
        assert_eq!(s.lines_added, 3);
        assert_eq!(s.lines_removed, 1);
    }

    #[test]
    fn summarize_counts_literal_signed_lines_inside_hunks() {
        let u = r"diff --git a/notes b/notes
--- a/notes
+++ b/notes
@@ -1,4 +1,4 @@
--- old separator
--old flag
-old normal
+new normal
++new flag
+++ new separator
 unchanged
diff --git a/binary b/binary
Binary files a/binary and b/binary differ
diff --git a/next b/next
--- a/next
+++ b/next
@@ -1 +1 @@
-old
+new
";
        assert_eq!(
            summarize_unified_diff(u),
            DiffStats {
                files: 3,
                lines_added: 4,
                lines_removed: 4,
            },
        );
    }

    #[test]
    fn summarize_counts_signed_lines_in_new_and_deleted_files() {
        let u = r"diff --git a/new b/new
new file mode 100644
--- /dev/null
+++ b/new
@@ -0,0 +1,2 @@
++
+++ new heading
diff --git a/old b/old
deleted file mode 100644
--- a/old
+++ /dev/null
@@ -1,2 +0,0 @@
--
--- old heading
";
        assert_eq!(
            summarize_unified_diff(u),
            DiffStats {
                files: 2,
                lines_added: 2,
                lines_removed: 2,
            },
        );
    }

    #[test]
    fn parse_diff_args_modes() {
        assert!(parse_diff_args("show HEAD \"unfinished path").is_err());
        let (sc, p) = parse_diff_args("").unwrap();
        assert!(matches!(sc, DiffScope::VsHead));
        assert!(p.is_empty());

        let (sc, p) = parse_diff_args("staged foo.rs").unwrap();
        assert!(matches!(sc, DiffScope::Staged));
        assert_eq!(p, vec!["foo.rs"]);

        let (sc, p) = parse_diff_args("show abc123").unwrap();
        assert!(matches!(sc, DiffScope::Show { rev } if rev == "abc123"));
        assert!(p.is_empty());

        let (sc, p) = parse_diff_args("show v1.2.3 src/lib.rs").unwrap();
        assert!(matches!(sc, DiffScope::Show { rev } if rev == "v1.2.3"));
        assert_eq!(p, vec!["src/lib.rs"]);

        let (sc, p) = parse_diff_args("unstaged 'docs/release notes.md'").unwrap();
        assert!(matches!(sc, DiffScope::Unstaged));
        assert_eq!(p, vec!["docs/release notes.md"]);
    }

    #[test]
    fn render_diff_line_routing() {
        let mut c = CollectSink(vec![]);
        render_diff_line(&mut c, "diff --git a/f b/f");
        render_diff_line(&mut c, "--- a/f");
        render_diff_line(&mut c, "+++ b/f");
        render_diff_line(&mut c, "@@ -1 +1 @@");
        render_diff_line(&mut c, "-x");
        render_diff_line(&mut c, "+y");
        render_diff_line(&mut c, " context");
        assert!(c.0.iter().any(|l| l.starts_with("H:")));
        assert!(c.0.iter().any(|l| l.starts_with("A:+y")));
        assert!(c.0.iter().any(|l| l.starts_with("D:-x")));
    }

    #[test]
    fn diff_path_meta_formats_osc8_file_links() {
        let rendered = hyperlink_diff_path_meta("+++ b/crates/astra-cli/src/main.rs");
        assert!(rendered.contains("\x1b]8;;file://./crates/astra-cli/src/main.rs\x1b\\"));
        assert!(rendered.contains("b/crates/astra-cli/src/main.rs"));
        assert!(rendered.ends_with("\x1b]8;;\x1b\\"));
    }

    #[test]
    fn diff_path_meta_sanitizes_controls_and_skips_dev_null() {
        assert_eq!(hyperlink_diff_path_meta("--- /dev/null"), "--- /dev/null");
        let rendered = hyperlink_diff_path_meta("+++ b/src/\x1bmain.rs");
        assert!(!rendered.contains("src/\x1bmain.rs"));
        assert!(rendered.contains("src/main.rs"));
    }
}
