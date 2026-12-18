//! Git safety validation for shell commands.
//!
//! Provides defense-in-depth checks that run *before* a git command is executed.

use std::path::{Path, PathBuf};

use super::bash_ast::{CommandWord, RemovalTarget};

/// Result of a git safety check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitSafetyViolation {
    /// Expansion can change Git's global options or which subcommand runs.
    UnresolvedGitInvocation,
    /// Commit message contains command substitution (`$()`, backticks, `${}`).
    CommitMessageInjection { pattern: &'static str },
    /// Commit message starts with `-` (argument injection).
    CommitMessageDash,
    /// Command uses `--no-verify` or similar hook-skip flags.
    HookSkipFlag { flag: &'static str },
    /// Force push detected (`--force`, `-f`, `--force-with-lease`).
    ForcePush,
    /// Force push to a protected branch (main, master, develop).
    ForcePushProtectedBranch { branch: String },
    /// A force push whose branch destinations cannot be bounded from argv.
    ForcePushUnresolvedBranches,
    /// `git -c` used (arbitrary config = code execution via core.fsmonitor, diff.external, etc.).
    GitConfigFlag,
    /// `git --exec-path` or `--config-env` used (execution path manipulation).
    GitExecPathFlag,
    /// `git commit --amend` without explicit user request.
    CommitAmend,
    /// Command can discard tracked or untracked worktree changes.
    WorktreeDestructive { operation: &'static str },
    /// Current directory looks like a bare git repo (potential hook execution trap).
    BareRepoDetected,
    /// git rebase with --exec (arbitrary command execution).
    RebaseExec,
    /// git clone with --recurse-submodules (submodule hooks execute arbitrary code).
    CloneRecurseSubmodules,
    /// git submodule update --init (submodule hooks execute arbitrary code).
    SubmoduleUpdateInit,
    /// git -C or --git-dir used (boundary escape — operates on a different repo).
    GitBoundaryEscape { flag: &'static str },
    /// git branch -D (force delete — loses unreachable commits).
    BranchForceDelete,
    /// git stash drop or git stash clear (permanently deletes stashed work).
    StashDestructive { operation: &'static str },
    /// git tag -d (deletes a tag — can lose versioning anchor).
    TagDelete,
    /// git bisect run (executes arbitrary command at each step).
    BisectRun,
}

impl std::fmt::Display for GitSafetyViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnresolvedGitInvocation => {
                write!(
                    f,
                    "Git options or subcommand depend on shell expansion and require approval"
                )
            }
            Self::CommitMessageInjection { pattern } => {
                write!(
                    f,
                    "commit message contains shell injection pattern: {pattern}"
                )
            }
            Self::CommitMessageDash => {
                write!(f, "commit message starts with '-' (argument injection)")
            }
            Self::HookSkipFlag { flag } => {
                write!(f, "hook-skip flag '{flag}' requires explicit user approval")
            }
            Self::ForcePush => write!(f, "force push requires explicit user approval"),
            Self::ForcePushProtectedBranch { branch } => {
                write!(f, "force push to protected branch '{branch}' blocked")
            }
            Self::ForcePushUnresolvedBranches => {
                write!(
                    f,
                    "push may force-update protected branches and requires explicit approval"
                )
            }
            Self::GitConfigFlag => {
                write!(f, "git -c flag blocked (arbitrary config = code execution)")
            }
            Self::GitExecPathFlag => {
                write!(
                    f,
                    "git --exec-path/--config-env blocked (path manipulation)"
                )
            }
            Self::CommitAmend => {
                write!(f, "git commit --amend requires explicit user approval")
            }
            Self::WorktreeDestructive { operation } => {
                write!(
                    f,
                    "{operation} can discard worktree changes and requires explicit user approval"
                )
            }
            Self::BareRepoDetected => {
                write!(f, "current directory appears to be a bare git repo")
            }
            Self::RebaseExec => {
                write!(f, "git rebase --exec executes arbitrary commands")
            }
            Self::CloneRecurseSubmodules => {
                write!(
                    f,
                    "git clone --recurse-submodules may execute untrusted hooks"
                )
            }
            Self::SubmoduleUpdateInit => {
                write!(f, "git submodule update --init may execute untrusted hooks")
            }
            Self::GitBoundaryEscape { flag } => {
                write!(f, "git {flag} bypasses working directory (boundary escape)")
            }
            Self::BranchForceDelete => {
                write!(f, "git branch -D permanently deletes a branch")
            }
            Self::StashDestructive { operation } => {
                write!(f, "git stash {operation} permanently deletes stashed work")
            }
            Self::TagDelete => {
                write!(f, "git tag -d deletes a tag and may lose versioning anchor")
            }
            Self::BisectRun => {
                write!(
                    f,
                    "git bisect run executes arbitrary commands at each bisect step"
                )
            }
        }
    }
}

/// Whether a violation is "soft" — respects auto-run mode and session overrides.
///
/// Soft violations are legitimate repository mutations. They remain structured
/// risk evidence, but are not permission or capability boundaries by themselves.
/// Findings that can redirect execution or escape the selected repository remain
/// hard boundaries and are handled independently of destructive intent.
pub fn is_soft_violation(v: &GitSafetyViolation) -> bool {
    matches!(
        v,
        GitSafetyViolation::ForcePush
            | GitSafetyViolation::CommitAmend
            | GitSafetyViolation::WorktreeDestructive { .. }
            | GitSafetyViolation::BranchForceDelete
            | GitSafetyViolation::StashDestructive { .. }
            | GitSafetyViolation::TagDelete
    )
}

/// Validate a shell command for git safety violations.
///
/// Returns all detected violations (may be multiple per command).
pub fn validate_git_command(command: &str) -> Vec<GitSafetyViolation> {
    super::bash_ast::analyze_shell(command).git
}

/// Check if a directory looks like a bare git repo (attack vector for hook execution).
///
/// A bare repo has HEAD, objects/, and refs/ at the top level without a `.git/HEAD`.
pub fn is_bare_git_repo(dir: &Path) -> bool {
    let head = dir.join("HEAD");
    let objects = dir.join("objects");
    let refs = dir.join("refs");
    let dot_git_head = dir.join(".git").join("HEAD");

    head.is_file() && objects.is_dir() && refs.is_dir() && !dot_git_head.is_file()
}

/// Inspect each resolved Git invocation separately. Pathspecs, search terms
/// and commit messages are not switches for other Git subcommands.
pub(crate) fn inspect_git_argv(argv: &[CommandWord], analysis: &mut super::bash_ast::BashAnalysis) {
    let violations = &mut analysis.git;
    use GitSafetyViolation as V;
    let mut idx = 0;
    let mut directory = Some(PathBuf::new());
    while let Some(word) = argv.get(idx) {
        let Some(flag) = word.literal() else {
            violations.push(V::UnresolvedGitInvocation);
            return;
        };
        if !flag.starts_with('-') {
            break;
        }
        idx += 1;
        match flag.split('=').next().unwrap_or_default() {
            "-c" | "--config" => violations.push(V::GitConfigFlag),
            "--exec-path" | "--config-env" => violations.push(V::GitExecPathFlag),
            "--git-dir" => violations.push(V::GitBoundaryEscape { flag: "--git-dir" }),
            "--work-tree" => violations.push(V::GitBoundaryEscape {
                flag: "--work-tree",
            }),
            opt if opt.starts_with("-C") => violations.push(V::GitBoundaryEscape { flag: "-C" }),
            _ => {}
        }
        if matches!(
            flag,
            "-c" | "-C"
                | "--config-env"
                | "--git-dir"
                | "--work-tree"
                | "--namespace"
                | "--super-prefix"
        ) {
            // A single value stays in this option's slot. If it can split or
            // disappear, later words can become options or the subcommand.
            let value = argv.get(idx);
            if value.is_some_and(CommandWord::may_split) {
                violations.push(V::UnresolvedGitInvocation);
                if flag != "-C" {
                    return;
                }
            }
            // Git applies each -C relative to the preceding one. An absolute
            // directory resets the base, even after a dynamic directory.
            if flag == "-C" {
                directory = value.and_then(CommandWord::literal).and_then(|dir| {
                    if Path::new(dir).is_absolute() {
                        Some(dir.into())
                    } else {
                        directory.map(|base| base.join(dir))
                    }
                });
            }
            idx += 1;
        }
    }
    let Some(sub) = argv.get(idx).and_then(CommandWord::literal) else {
        return;
    };
    let sub = sub.to_ascii_lowercase();
    let tail = &argv[idx + 1..];
    if sub == "push" {
        let push = parse_git_push_arguments(tail);
        if push.skip_hook {
            violations.push(V::HookSkipFlag {
                flag: "--no-verify",
            });
        }
        classify_forced_push(&push, violations);
        return;
    }
    let mut args = Vec::new();
    let mut words = tail.iter();
    while let Some(word) = words.next() {
        let value = word.risk_text();
        if value == "--" {
            break;
        }
        if sub == "commit" {
            let message = match value {
                "-m" | "--message" => words.next().map(|arg| (arg, arg.risk_text())),
                _ => value
                    .strip_prefix("--message=")
                    .or_else(|| value.strip_prefix("-m"))
                    .map(|text| (word, text)),
            };
            if let Some((arg, text)) = message {
                if arg.literal().is_none() {
                    for (marker, pattern) in [("$(", "$(...)"), ("${", "${...}"), ("`", "backtick")]
                    {
                        if text.contains(marker) {
                            violations.push(V::CommitMessageInjection { pattern });
                            break;
                        }
                    }
                }
                if text.trim_start_matches(['\'', '"']).starts_with('-') {
                    violations.push(V::CommitMessageDash);
                }
                continue;
            }
        }
        args.push(value.to_owned());
    }
    let has = |flag: &str| args.iter().any(|a| a == flag);
    let option = |flag: &str| {
        args.iter()
            .any(|a| a == flag || a.strip_prefix(flag).is_some_and(|v| v.starts_with('=')))
    };
    if !matches!(
        sub.as_str(),
        "grep" | "log" | "show" | "diff" | "status" | "ls-files"
    ) && has("--no-verify")
    {
        violations.push(V::HookSkipFlag {
            flag: "--no-verify",
        });
    }
    let has_exec = option("--exec") || args.iter().any(|a| a.starts_with("-x"));
    let worktree = |operation| V::WorktreeDestructive { operation };
    match sub.as_str() {
        "commit" if has("--amend") => violations.push(V::CommitAmend),
        "rebase" if has_exec => violations.push(V::RebaseExec),
        "pull" if has_exec && (has("-r") || option("--rebase")) => violations.push(V::RebaseExec),
        "clone" if has("--recursive") || option("--recurse-submodules") => {
            violations.push(V::CloneRecurseSubmodules)
        }
        "submodule" if has("update") && (has("--init") || has("--recursive")) => {
            violations.push(V::SubmoduleUpdateInit)
        }
        "worktree"
            if tail.first().and_then(CommandWord::literal) == Some("remove")
                && !has("-h")
                && !has("--help") =>
        {
            violations.push(worktree("git worktree remove"));
            // Before -- an expansion can supply force, even when quoted.
            // A single unsplit operand alone cannot supply both flag and target.
            let operands = &tail[1..];
            let force = operands
                .iter()
                .take_while(|word| word.literal() != Some("--"))
                .any(|word| match word.literal() {
                    Some(flag) => flag == "--force" || short_git_flag_contains(flag, 'f'),
                    None => operands.len() > 1 || word.may_split(),
                });
            let mut options = true;
            for word in operands {
                if options
                    && let Some(flag) = word.literal()
                    && flag.starts_with('-')
                {
                    options = flag != "--";
                    continue;
                }
                analysis.removals.push(RemovalTarget::Worktree {
                    directory: directory.clone(),
                    operand: word
                        .literal()
                        .filter(|path| !path.is_empty())
                        .map(PathBuf::from),
                    force,
                });
            }
        }
        "reset" if has("--hard") => violations.push(worktree("git reset --hard")),
        "restore" if git_restore_touches_worktree(&args) => {
            violations.push(worktree("git restore"))
        }
        "checkout"
            if git_checkout_discards_worktree(&args)
                || tail.windows(2).any(|w| w[0].literal() == Some("--")) =>
        {
            violations.push(worktree("git checkout"))
        }
        "clean" if git_clean_deletes_worktree(&args) => violations.push(worktree("git clean")),
        "branch"
            if has("-D") || ((has("-d") || has("--delete")) && (has("-f") || has("--force"))) =>
        {
            violations.push(V::BranchForceDelete)
        }
        "stash" if has("drop") => violations.push(V::StashDestructive { operation: "drop" }),
        "stash" if has("clear") => violations.push(V::StashDestructive { operation: "clear" }),
        "tag" if has("-d") || has("--delete") => violations.push(V::TagDelete),
        "bisect" if has("run") => violations.push(V::BisectRun),
        _ => {}
    }
}

#[derive(Default)]
struct GitPushArguments<'a> {
    force: bool,
    skip_hook: bool,
    all_branches: bool,
    mirror: bool,
    tags: bool,
    unresolved_arguments: bool,
    refspecs: Vec<&'a str>,
}

fn parse_git_push_arguments(words: &[CommandWord]) -> GitPushArguments<'_> {
    let mut push = GitPushArguments::default();
    let mut options = true;
    let mut has_repository_operand = false;
    let mut args = words.iter();
    while let Some(word) = args.next() {
        let Some(arg) = word.literal() else {
            // An expansion can supply an option or a forced refspec. After
            // `--`, a single word in the repository slot cannot do either.
            push.unresolved_arguments |= options || has_repository_operand || word.may_split();
            has_repository_operand = true;
            continue;
        };
        if options && arg == "--" {
            options = false;
            continue;
        }
        if options && arg.starts_with('-') && arg != "-" {
            let mut takes_next_value = false;
            match arg {
                "--force" | "--force-with-lease" => push.force = true,
                "--no-verify" => push.skip_hook = true,
                "--all" | "--branches" => push.all_branches = true,
                "--no-all" | "--no-branches" => push.all_branches = false,
                "--mirror" => push.mirror = true,
                "--no-mirror" => push.mirror = false,
                "--tags" => push.tags = true,
                "--no-tags" => push.tags = false,
                "--repo"
                | "--receive-pack"
                | "--exec"
                | "--recurse-submodules"
                | "--push-option" => takes_next_value = true,
                arg if arg.starts_with("--force-with-lease=") => push.force = true,
                arg if !arg.starts_with("--") => {
                    let flags = &arg[1..];
                    let (switches, value) = flags
                        .split_once('o')
                        .map_or((flags, None), |(prefix, value)| (prefix, Some(value)));
                    if switches.bytes().all(|flag| b"vqdnfu46".contains(&flag)) {
                        push.force |= switches.contains('f');
                        takes_next_value = value == Some("");
                    }
                }
                _ => {}
            }
            if takes_next_value {
                // A value with a fixed argv slot cannot change the option
                // list. An expansion that can split may shift later words.
                push.unresolved_arguments |= args.next().is_some_and(CommandWord::may_split);
            }
            continue;
        }
        if has_repository_operand {
            push.refspecs.push(arg);
        } else {
            has_repository_operand = true;
        }
    }
    push
}

fn is_protected_push_target(branch: &str) -> bool {
    matches!(
        branch.rsplit('/').next(),
        Some("main" | "master" | "develop" | "production" | "staging")
    )
}

fn classify_forced_push(push: &GitPushArguments<'_>, violations: &mut Vec<GitSafetyViolation>) {
    use GitSafetyViolation as V;

    if push.unresolved_arguments {
        violations.push(V::ForcePushUnresolvedBranches);
        return;
    }

    let global_force = push.force || push.mirror;
    let mut forced_refspecs = push
        .refspecs
        .iter()
        .copied()
        .filter(|spec| global_force || spec.starts_with('+'))
        .peekable();
    if !global_force && forced_refspecs.peek().is_none() {
        return;
    }
    violations.push(V::ForcePush);
    let mut unresolved_branches = global_force
        && (push.all_branches || push.mirror || (push.refspecs.is_empty() && !push.tags));
    for refspec in forced_refspecs {
        let refspec = refspec.strip_prefix('+').unwrap_or(refspec);
        let destination = refspec.split_once(':').map(|(_, destination)| destination);
        let branch = destination.unwrap_or(refspec);
        if is_protected_push_target(branch) {
            violations.push(V::ForcePushProtectedBranch {
                branch: branch.to_owned(),
            });
            return;
        }
        // A source-only refspec lets Git choose the destination from its
        // symbolic ref or the remote's push configuration.
        unresolved_branches |=
            destination.is_none() || branch.is_empty() || branch == "HEAD" || branch.contains('*');
    }
    if unresolved_branches {
        violations.push(V::ForcePushUnresolvedBranches);
    }
}

fn short_git_flag_contains(word: &str, flag: char) -> bool {
    word.starts_with('-') && !word.starts_with("--") && word.chars().skip(1).any(|ch| ch == flag)
}

fn args_request_help(args: &[String]) -> bool {
    args.iter()
        .any(|word| matches!(word.as_str(), "-h" | "--help" | "help"))
}

fn git_restore_touches_worktree(args: &[String]) -> bool {
    if args_request_help(args) {
        return false;
    }
    let has_staged = args
        .iter()
        .any(|word| word == "--staged" || short_git_flag_contains(word, 'S'));
    let has_worktree = args
        .iter()
        .any(|word| word == "--worktree" || short_git_flag_contains(word, 'W'));
    has_worktree || !has_staged
}

fn git_checkout_discards_worktree(args: &[String]) -> bool {
    if args_request_help(args) {
        return false;
    }
    args.iter().any(|word| {
        word == "--force"
            || word == "-f"
            || short_git_flag_contains(word, 'f')
            || short_git_flag_contains(word, 'F')
    })
}

fn git_clean_deletes_worktree(args: &[String]) -> bool {
    if args_request_help(args) {
        return false;
    }
    let dry_run = args
        .iter()
        .any(|word| word == "--dry-run" || word == "-n" || short_git_flag_contains(word, 'n'));
    if dry_run {
        return false;
    }
    args.iter()
        .any(|word| word == "--force" || word == "-f" || short_git_flag_contains(word, 'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Commit message injection ---

    #[test]
    fn commit_message_injection_patterns() {
        for cmd in [
            r#"git commit -m "$(whoami) was here""#,
            "git commit -m \"`id` commit\"",
            r#"git commit -m "${HOME} commit""#,
            r#"git commit --message="$(whoami) was here""#,
            r#"git commit -m"$(whoami) was here""#,
            r#"git commit -m$(whoami)"#,
            r#"git commit -m '$('$(whoami)')'"#,
            r#"git commit -m 'safe'`id`"#,
            r#"git commit -m "$(cat <<EOF
message
EOF
)""#,
            r#"git commit -m "$(< .git/COMMIT_EDITMSG)""#,
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|v| matches!(v, GitSafetyViolation::CommitMessageInjection { .. })),
                "should block: {cmd}"
            );
        }
    }

    #[test]
    fn safe_commit_messages_allowed() {
        // Single quotes prevent expansion; normal messages are safe
        for cmd in [
            "git commit -m '$(whoami) was here'",
            "git commit -m 'fix: resolve null pointer'",
        ] {
            let v = validate_git_command(cmd);
            assert!(v.is_empty(), "should allow: {cmd}");
        }
    }

    // --- Blocked operations ---

    #[test]
    fn git_search_patterns_are_data_not_options() {
        for cmd in [
            "git grep -F -- '--no-verify'",
            "git log --grep='--no-verify'",
            "git grep -e push -f patterns",
            "git grep -F 'stash clear'",
            "git grep -e commit -- --amend",
            "echo git commit --no-verify",
        ] {
            assert!(validate_git_command(cmd).is_empty(), "{cmd}");
        }
        for cmd in [
            "git grep word && git commit --no-verify",
            "git push --no-verify origin main",
        ] {
            assert!(
                validate_git_command(cmd)
                    .iter()
                    .any(|v| matches!(v, GitSafetyViolation::HookSkipFlag { .. })),
                "{cmd}"
            );
        }
    }

    #[test]
    fn blocked_git_operations() {
        // --no-verify
        let v = validate_git_command("git commit --no-verify -m 'skip hooks'");
        assert!(v.iter().any(|v| matches!(
            v,
            GitSafetyViolation::HookSkipFlag {
                flag: "--no-verify"
            }
        )));

        // --amend
        let v = validate_git_command("git commit --amend -m 'rewrite'");
        assert!(
            v.iter()
                .any(|v| matches!(v, GitSafetyViolation::CommitAmend))
        );
    }

    #[test]
    fn worktree_removal_resolves_git_directories_per_invocation() {
        let repo = tempfile::tempdir().unwrap();
        let root = repo.path().join(".worktrees/active");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir(repo.path().join(".worktrees/other")).unwrap();
        let check = |command: &str| crate::check_workspace_removal(command, &root, &root);
        for command in [
            "rm -rf ../active # generated files".into(),
            "echo \"$label\"; rm -r ../active; cd ..".into(),
            "echo \"$(pwd)\"; git -C .. worktree remove other/../active".into(),
            "cd .. && rm -rf active".into(),
            "cd \"$dir\" && rm -rf active".into(),
            "\"$move\" .. && rm -r active".into(),
            "find . -execdir rm -r active \\;".into(),
            "env -C .. rm -rf active".into(),
            format!(
                "git -C '{}' worktree remove -f .worktrees/active",
                repo.path().display()
            ),
            "git -C .. -C .. worktree remove --force .worktrees/active".into(),
            "git -C .. worktree remove -f other/../active".into(),
            "git -C ../.. -C '' worktree remove -- .worktrees/active".into(),
            "git -C .. worktree remove -ff active".into(),
            "git -C \"$repo\" worktree remove -f relative".into(),
            "git -C $repo worktree remove -f relative".into(),
        ] {
            assert!(check(&command).is_err(), "{command}");
        }
        for command in [
            "rm -rf ../other # generated files",
            "echo \"$label\"; rm -r ../other; cd ..",
            "(cd .. && pwd); git worktree remove -f ../other",
            "git -C .. worktree remove -f other # clean up",
            "git -C ../.. worktree remove --force .worktrees/other",
            "git -C .. worktree remove other",
            "git -C \"$repo\" worktree list",
            "git -C .. status && git worktree remove -f ../other",
        ] {
            assert!(check(command).is_ok(), "{command}");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&root, repo.path().join("link")).unwrap();
            assert!(check("git -C ../.. worktree remove --force link").is_err());
            assert!(check("rm -r ../../link").is_ok());
        }
    }

    #[test]
    fn worktree_destructive_operations_require_approval() {
        for (cmd, operation) in [
            ("git reset --hard HEAD~1", "git reset --hard"),
            ("git worktree remove help", "git worktree remove"),
            ("git worktree remove -- --help", "git worktree remove"),
            ("git worktree remove old", "git worktree remove"),
            (
                "git -C repo worktree remove -ff -- old",
                "git worktree remove",
            ),
            (
                "git restore --staged --worktree crates/foo/src/lib.rs",
                "git restore",
            ),
            ("git restore -- .", "git restore"),
            ("git checkout -- .", "git checkout"),
            ("git checkout -f main", "git checkout"),
            ("git clean -fd", "git clean"),
            ("git stash && git checkout origin/main -- .", "git checkout"),
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter().any(|v| matches!(
                    v,
                    GitSafetyViolation::WorktreeDestructive { operation: op } if *op == operation
                )),
                "should flag {operation}: {cmd}; got {v:?}"
            );
        }
    }

    #[test]
    fn non_destructive_worktree_queries_remain_allowed() {
        for cmd in [
            "git status --short",
            "git restore --staged crates/foo/src/lib.rs",
            "git checkout main",
            "git clean -nfd",
            "git restore --help",
            "git worktree list --porcelain",
            "git worktree remove --help",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                !v.iter()
                    .any(|v| matches!(v, GitSafetyViolation::WorktreeDestructive { .. })),
                "false positive for {cmd}: {v:?}"
            );
        }
    }

    #[test]
    fn dynamic_git_global_words_require_approval() {
        for command in [
            r#"git "$options" status"#,
            "git --namespace $namespace status",
        ] {
            let findings = validate_git_command(command);
            assert!(
                findings.iter().any(|finding| !is_soft_violation(finding)),
                "{command}: {findings:?}"
            );
        }
        assert!(validate_git_command("git --no-pager status").is_empty());
        assert!(validate_git_command(r#"git --namespace "$namespace" status"#).is_empty());
    }

    #[test]
    fn push_options_do_not_become_targets() {
        for option in ["-o", "--push-option", "-vo"] {
            let violations = validate_git_command(&format!(
                "git push --force {option} staging -- origin topic:refs/heads/feature/docs"
            ));
            assert_eq!(violations, [GitSafetyViolation::ForcePush]);
        }
        assert!(
            validate_git_command("git push --push-option --no-verify origin feature").is_empty()
        );
    }

    #[test]
    fn protected_push_targets_use_the_refspec_destination() {
        for (refspec, expected) in [
            ("topic:main", Some("main")),
            ("topic:refs/heads/main", Some("refs/heads/main")),
            ("main:feature/docs", None),
            ("refs/heads/main", Some("refs/heads/main")),
        ] {
            let mut violations = Vec::new();
            classify_forced_push(
                &GitPushArguments {
                    force: true,
                    refspecs: vec![refspec],
                    ..Default::default()
                },
                &mut violations,
            );
            let protected = violations.iter().find_map(|violation| match violation {
                GitSafetyViolation::ForcePushProtectedBranch { branch } => Some(branch.as_str()),
                _ => None,
            });
            assert_eq!(protected, expected);
        }
    }

    #[test]
    fn grouped_push_flags_distinguish_switches_and_option_values() {
        assert_eq!(
            validate_git_command("git push -nfu origin topic:refs/heads/feature/docs"),
            [GitSafetyViolation::ForcePush]
        );
        assert!(validate_git_command("git push -vocomment-f origin feature").is_empty());
    }

    #[test]
    fn split_push_option_value_keeps_push_arguments_unresolved() {
        let violations = validate_git_command(
            "git push -o $metadata fixture-remote topic:refs/heads/feature/docs",
        );
        assert!(violations.contains(&GitSafetyViolation::ForcePushUnresolvedBranches));
    }

    #[test]
    fn forced_push_classifies_only_forced_refspecs() {
        let mut violations = Vec::new();
        classify_forced_push(
            &GitPushArguments {
                refspecs: vec!["+feature/docs:refs/heads/feature/docs", "main"],
                ..Default::default()
            },
            &mut violations,
        );
        assert_eq!(violations, [GitSafetyViolation::ForcePush]);
    }

    #[test]
    fn force_push_without_explicit_destination_requires_approval() {
        for refspec in ["HEAD", "refs/heads/feature/docs", "+feature/docs"] {
            let mut violations = Vec::new();
            classify_forced_push(
                &GitPushArguments {
                    force: !refspec.starts_with('+'),
                    refspecs: vec![refspec],
                    ..Default::default()
                },
                &mut violations,
            );
            assert!(
                violations.contains(&GitSafetyViolation::ForcePushUnresolvedBranches),
                "{refspec} has no explicit destination: {violations:?}"
            );
        }
    }

    #[test]
    fn broad_forced_push_requires_approval() {
        let mut violations = Vec::new();
        classify_forced_push(
            &GitPushArguments {
                force: true,
                all_branches: true,
                ..Default::default()
            },
            &mut violations,
        );
        assert_eq!(
            violations,
            [
                GitSafetyViolation::ForcePush,
                GitSafetyViolation::ForcePushUnresolvedBranches
            ]
        );
        assert!(!is_soft_violation(
            &GitSafetyViolation::ForcePushUnresolvedBranches
        ));
    }

    #[test]
    fn force_push_behavior() {
        // Detect force push
        for (cmd, is_protected) in [
            ("git push --force origin main", true),
            ("git push -f origin main", false),
            ("git push --force origin master", true),
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::ForcePush)),
                "ForcePush for: {cmd}"
            );
            if is_protected {
                assert!(
                    v.iter().any(|violation| matches!(
                        violation,
                        GitSafetyViolation::ForcePushProtectedBranch { .. }
                    )),
                    "ForcePushProtectedBranch for: {cmd}"
                );
            }
        }
        // Feature branch NOT protected
        let v = validate_git_command("git push --force origin feature/my-feature");
        assert!(!v.iter().any(|violation| matches!(
            violation,
            GitSafetyViolation::ForcePushProtectedBranch { .. }
        )));
        // Feature branches containing "main"/"develop" are NOT protected (false positive regression)
        for cmd in [
            "git push --force origin feature/main-refactor",
            "git push -f origin feature/develop-ui",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::ForcePush))
            );
            assert!(
                !v.iter().any(|violation| matches!(
                    violation,
                    GitSafetyViolation::ForcePushProtectedBranch { .. }
                )),
                "false positive for {cmd}"
            );
        }
        // "origin/main" with remote prefix IS protected
        let v = validate_git_command("git push --force origin origin/main");
        assert!(v.iter().any(|violation| matches!(
            violation,
            GitSafetyViolation::ForcePushProtectedBranch { .. }
        )));
        // Non-force flags are NOT force push
        for cmd in [
            "git push --follow-tags origin my-branch",
            "git push -nq origin my-branch",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                !v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::ForcePush)),
                "false positive: {cmd}"
            );
        }
        // --force-with-lease IS force push
        let v = validate_git_command("git push --force-with-lease");
        assert!(v.iter().any(|v| matches!(v, GitSafetyViolation::ForcePush)));
        // Path-prefixed git
        let v = validate_git_command("/usr/bin/git push --force");
        assert!(v.iter().any(|v| matches!(v, GitSafetyViolation::ForcePush)));
    }

    #[test]
    fn git_safety_respects_shell_token_boundaries() {
        for cmd in [
            "git push --force|cat",
            "git push --force origin main; echo done",
            "'git' push --force origin main",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::ForcePush)),
                "force push should be detected for shell form {cmd}: {v:?}"
            );
        }

        let v = validate_git_command("git push --force origin main; echo done");
        assert!(
            v.iter().any(|violation| matches!(
                violation,
                GitSafetyViolation::ForcePushProtectedBranch { .. }
            )),
            "protected branch should survive semicolon token boundary: {v:?}"
        );

        let v = validate_git_command("echo 'git push --force origin main'");
        assert!(
            v.is_empty(),
            "quoted prose must not be parsed as an invocation: {v:?}"
        );
    }

    #[test]
    fn ordinary_cd_git_compounds_are_not_safety_boundaries() {
        for command in [
            "cd /workspace && git status",
            "cd /workspace && git diff origin/main...HEAD --stat | awk '{print $1}'",
            "cd /workspace; git log -1",
        ] {
            let violations = validate_git_command(command);
            assert!(
                violations.is_empty(),
                "working-directory selection is enforced by the sandbox, not a syntax heuristic: {violations:?}"
            );
        }
    }

    // --- git -c config injection ---

    #[test]
    fn git_config_flags_blocked() {
        for cmd in [
            "git -c core.fsmonitor=evil status",
            "git --exec-path=/tmp/evil status",
            "git --config-env=core.editor=EDITOR commit",
            "git --work-tree=/tmp/evil status",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter().any(|violation| matches!(
                    violation,
                    GitSafetyViolation::GitConfigFlag
                        | GitSafetyViolation::GitExecPathFlag
                        | GitSafetyViolation::GitBoundaryEscape { .. }
                )),
                "should block: {cmd}"
            );
        }
    }

    #[test]
    fn git_global_flag_scan_stops_at_subcommand_and_shell_boundary() {
        for cmd in [
            "git grep -c needle",
            "git status -c core.fsmonitor=not-a-global-option",
            "git diff origin/main...HEAD --stat | awk -c '{print $1}'",
            "cd /workspace && git diff --stat | python -c 'print(1)'",
            "git status && head -c 10 file",
        ] {
            let violations = validate_git_command(cmd);
            assert!(
                !violations
                    .iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::GitConfigFlag)),
                "non-global -c must not be attributed to git: {cmd}; got {violations:?}"
            );
        }

        for cmd in [
            "git -c core.fsmonitor=evil status",
            "cd /workspace && git --config=core.fsmonitor=evil status",
        ] {
            let violations = validate_git_command(cmd);
            assert!(
                violations
                    .iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::GitConfigFlag)),
                "git global config flag must remain visible: {cmd}; got {violations:?}"
            );
        }
    }

    #[test]
    fn branch_force_delete_detected_without_lowercasing_flag() {
        for cmd in [
            "git branch -D old-feature",
            "git branch --delete --force old-feature",
            "git branch -d --force old-feature",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::BranchForceDelete)),
                "should flag branch force delete: {cmd}; got {v:?}"
            );
        }

        let v = validate_git_command("git branch -d old-feature");
        assert!(
            !v.iter()
                .any(|violation| matches!(violation, GitSafetyViolation::BranchForceDelete)),
            "safe branch delete should not be force delete: {v:?}"
        );
    }

    #[test]
    fn destructive_git_flags_survive_shell_operator_boundaries() {
        for (cmd, expected) in [
            ("git reset --hard; echo done", "reset"),
            ("git tag --delete v1.0; echo done", "tag"),
            ("git -C../ status", "boundary"),
        ] {
            let v = validate_git_command(cmd);
            let matched = match expected {
                "reset" => v.iter().any(|violation| {
                    matches!(violation, GitSafetyViolation::WorktreeDestructive { .. })
                }),
                "tag" => v
                    .iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::TagDelete)),
                "boundary" => v.iter().any(|violation| {
                    matches!(violation, GitSafetyViolation::GitBoundaryEscape { .. })
                }),
                _ => false,
            };
            assert!(matched, "should flag {expected} for {cmd}; got {v:?}");
        }
    }

    #[test]
    fn rebase_exec_blocked() {
        for cmd in [
            "git rebase --exec 'rm -rf /' main",
            "git rebase -x 'rm -rf /' main",
            "git rebase --exec='rm -rf /' main",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::RebaseExec)),
                "should block rebase --exec: {cmd}"
            );
        }
        // Plain rebase without --exec is allowed
        let v = validate_git_command("git rebase main");
        assert!(
            !v.iter()
                .any(|violation| matches!(violation, GitSafetyViolation::RebaseExec)),
            "should allow plain rebase"
        );
    }

    #[test]
    fn clone_recurse_submodules_blocked() {
        for cmd in [
            "git clone --recurse-submodules https://evil/repo",
            "git clone --recursive https://evil/repo",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter().any(|violation| matches!(
                    violation,
                    GitSafetyViolation::CloneRecurseSubmodules
                )),
                "should block: {cmd}"
            );
        }
        // Plain clone is allowed
        let v = validate_git_command("git clone https://safe/repo");
        assert!(
            !v.iter()
                .any(|violation| matches!(violation, GitSafetyViolation::CloneRecurseSubmodules))
        );
    }

    #[test]
    fn submodule_update_init_blocked() {
        for cmd in [
            "git submodule update --init",
            "git submodule update --init --recursive",
            "git submodule update --recursive",
        ] {
            let v = validate_git_command(cmd);
            assert!(
                v.iter()
                    .any(|violation| matches!(violation, GitSafetyViolation::SubmoduleUpdateInit)),
                "should block: {cmd}"
            );
        }
        // Plain submodule status is allowed
        let v = validate_git_command("git submodule status");
        assert!(
            !v.iter()
                .any(|violation| matches!(violation, GitSafetyViolation::SubmoduleUpdateInit))
        );
    }

    // --- validate_git_command edge cases ---

    #[test]
    fn validate_git_command_edge_cases() {
        // Non-git commands
        for cmd in ["echo hello", ""] {
            let violations = validate_git_command(cmd);
            assert!(violations.is_empty(), "should be empty for: {cmd}");
        }
        // Multiple violations in one command
        let violations = validate_git_command("git commit --amend --no-verify");
        assert!(
            violations.len() >= 2,
            "should detect both amend and no-verify"
        );
    }

    #[test]
    fn bare_repo_detection() {
        // Bare: HEAD + objects + refs at top level, no .git
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::create_dir(dir.path().join("objects")).unwrap();
        std::fs::create_dir(dir.path().join("refs")).unwrap();
        assert!(is_bare_git_repo(dir.path()));

        // Normal: .git/HEAD + objects + refs
        let dir2 = tempfile::tempdir().unwrap();
        let git_dir = dir2.path().join(".git");
        std::fs::create_dir(&git_dir).unwrap();
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::create_dir(dir2.path().join("objects")).unwrap();
        std::fs::create_dir(dir2.path().join("refs")).unwrap();
        assert!(!is_bare_git_repo(dir2.path()));

        // Empty dir
        let dir3 = tempfile::tempdir().unwrap();
        assert!(!is_bare_git_repo(dir3.path()));
    }

    // --- violation display ---
    #[test]
    fn violation_display_all_variants() {
        // Ensure Display impl doesn't panic for any variant
        let violations = vec![
            GitSafetyViolation::CommitMessageInjection { pattern: "$()" },
            GitSafetyViolation::CommitMessageDash,
            GitSafetyViolation::HookSkipFlag {
                flag: "--no-verify",
            },
            GitSafetyViolation::ForcePush,
            GitSafetyViolation::ForcePushProtectedBranch {
                branch: "main".into(),
            },
            GitSafetyViolation::GitConfigFlag,
            GitSafetyViolation::GitExecPathFlag,
            GitSafetyViolation::CommitAmend,
            GitSafetyViolation::WorktreeDestructive {
                operation: "git reset --hard",
            },
            GitSafetyViolation::BareRepoDetected,
            GitSafetyViolation::RebaseExec,
            GitSafetyViolation::CloneRecurseSubmodules,
            GitSafetyViolation::SubmoduleUpdateInit,
        ];
        for v in &violations {
            let msg = format!("{v}");
            assert!(!msg.is_empty());
        }
    }
}
