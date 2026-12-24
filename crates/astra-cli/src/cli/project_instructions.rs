//! Project Instructions Discovery
//!
//! Discovers and formats project-level instructions from `.astra/instructions.md`
//! and `~/.astra/instructions.md` files. Also handles knowledge injection from
//! `.astra/knowledge.md` for cross-session learning.

use astra_tools::fs_ops::open_regular_file;
use same_file::Handle;
use std::io::{self, Read};
use std::path::Path;

const INSTRUCTION_BYTES: usize = 64 * 1024;
const KNOWLEDGE_BYTES: usize = 8 * 1024;
const EXPLICIT_PROMPT_BYTES: usize = 1024 * 1024;

// A file can grow after open. Bound the actual read, including one byte
// to distinguish exact fit from truncation. Never apply partial rules.
fn read_prompt(mut reader: impl Read, limit: usize, allow_excerpt: bool) -> io::Result<String> {
    let mut bytes = Vec::new();
    reader
        .by_ref()
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        if !allow_excerpt {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("exceeds {limit} bytes"),
            ));
        }
        bytes.truncate(limit);
        if let Err(error) = std::str::from_utf8(&bytes)
            && error.error_len().is_none()
        {
            bytes.truncate(error.valid_up_to());
        }
        if let Some(end) = bytes.iter().rposition(|&b| b == b'\n') {
            bytes.truncate(end);
        }
    }
    String::from_utf8(bytes).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[derive(Debug)]
pub(crate) struct ResolvedPrompt {
    pub text: String,
    source: Option<Handle>,
}

/// Resolve a system prompt, expanding `@file` syntax to file contents.
///
/// If the prompt starts with `@`, the rest is treated as a file path and
/// the file contents are returned. Otherwise, the prompt is returned as-is.
pub(crate) fn resolve_system_prompt(sp: String) -> Result<ResolvedPrompt, String> {
    if let Some(path) = sp.strip_prefix('@') {
        if path.is_empty() {
            return Err("Error: @file syntax requires a file path (e.g. @prompt.txt)".to_string());
        }
        match open_regular_file(Path::new(path))
            .and_then(Handle::from_file)
            .and_then(|source| {
                let text = read_prompt(source.as_file(), EXPLICIT_PROMPT_BYTES, false)?;
                Ok(ResolvedPrompt {
                    text,
                    source: Some(source),
                })
            }) {
            Ok(content) => Ok(content),
            Err(e) => Err(format!(
                "Error: cannot read system prompt file '{}': {}",
                path, e
            )),
        }
    } else {
        Ok(ResolvedPrompt {
            text: sp,
            source: None,
        })
    }
}

/// Discover project-level instructions from `.astra/instructions.md` files.
///
/// Search order (first match per level wins):
/// 1. `.astra/instructions.md` in the current working directory (project-level)
/// 2. `~/.astra/instructions.md` in the user home (global/user-level)
///
/// Both levels are combined if present: project-level first, then global,
/// separated by a newline.
pub(crate) fn discover_project_instructions() -> Option<String> {
    let project_root = std::env::current_dir().ok();
    let home = dirs::home_dir();
    discover_instructions_from_paths(project_root.as_deref(), home.as_deref())
}

/// Core logic: discover instructions from explicit paths (testable without cwd mutation).
pub(crate) fn discover_instructions_from_paths(
    project_root: Option<&Path>,
    home: Option<&Path>,
) -> Option<String> {
    load_instructions(project_root, home, None, |path, error| {
        tracing::warn!(path = %path.display(), %error, "Skipped workspace instructions");
    })
}

fn load_instructions(
    project_root: Option<&Path>,
    home: Option<&Path>,
    explicit: Option<&Handle>,
    warn: impl Fn(&Path, &io::Error),
) -> Option<String> {
    let mut seen = Vec::new();
    let mut load = |root: Option<&Path>, name: &str, limit, excerpt| {
        let path = root?.join(".astra").join(name);
        let handle = match open_regular_file(&path).and_then(Handle::from_file) {
            Ok(handle) => handle,
            Err(error) => {
                if error.kind() != io::ErrorKind::NotFound {
                    warn(&path, &error);
                }
                return None;
            }
        };
        if explicit == Some(&handle) || seen.contains(&handle) {
            return None;
        }
        let result = read_prompt(handle.as_file(), limit, excerpt);
        // A rejected rule file must not reappear as a partial excerpt.
        seen.push(handle);
        match result {
            Ok(text) if !text.trim().is_empty() => Some(format!(
                "<!-- source: {} -->\n{}",
                path.display(),
                text.trim()
            )),
            Ok(_) => None,
            Err(error) => {
                warn(&path, &error);
                None
            }
        }
    };

    // Full rules take precedence over aliases. Keep the original prompt order.
    let project = load(project_root, "instructions.md", INSTRUCTION_BYTES, false);
    let user = load(home, "instructions.md", INSTRUCTION_BYTES, false);
    let knowledge = load(project_root, "knowledge.md", KNOWLEDGE_BYTES, true);
    let parts: Vec<_> = [project, knowledge, user].into_iter().flatten().collect();
    (!parts.is_empty()).then(|| parts.join("\n\n"))
}

/// Resolve project context only after the caller has selected its workspace.
pub(crate) fn workspace_prompt(
    explicit: Option<ResolvedPrompt>,
    no_instructions: bool,
    append: Option<String>,
) -> Option<String> {
    let project = if no_instructions {
        None
    } else {
        load_instructions(
            std::env::current_dir().ok().as_deref(),
            dirs::home_dir().as_deref(),
            explicit.as_ref().and_then(|prompt| prompt.source.as_ref()),
            |path, error| eprintln!("Warning: skipped {path:?} ({error})"),
        )
        .map(|text| format_project_instructions(&text))
    };
    [explicit.map(|prompt| prompt.text), project, append]
        .into_iter()
        .flatten()
        .filter(|part| !part.is_empty())
        .reduce(|mut prompt, part| {
            prompt.push_str("\n\n");
            prompt.push_str(&part);
            prompt
        })
}

/// Format project instructions for injection into the effective message.
pub(crate) fn format_project_instructions(instructions: &str) -> String {
    format!(
        "<project_instructions>\nThe following are project-level instructions that apply to all interactions in this workspace.\n\n{instructions}\n</project_instructions>"
    )
}

#[cfg(test)]
mod tests {
    use super::{
        discover_instructions_from_paths, format_project_instructions, resolve_system_prompt,
    };
    use std::fs;
    use std::io::Read;
    use tempfile::TempDir;

    #[test]
    fn resolve_system_prompt_plain_text() {
        let result = resolve_system_prompt("Hello world".to_string());
        assert_eq!(result.unwrap().text, "Hello world");
    }

    #[test]
    fn resolve_system_prompt_empty_at_path() {
        let result = resolve_system_prompt("@".to_string());
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("requires a file path"));
    }

    #[test]
    fn resolve_system_prompt_missing_file() {
        let result = resolve_system_prompt("@/nonexistent/path/prompt.txt".to_string());
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("cannot read"));
    }

    #[test]
    fn resolve_system_prompt_from_file() {
        let dir = TempDir::new().unwrap();
        let file_path = dir.path().join("prompt.txt");
        fs::write(&file_path, "Test prompt content").unwrap();

        let result = resolve_system_prompt(format!("@{}", file_path.display()));
        assert_eq!(result.unwrap().text, "Test prompt content");
    }

    #[test]
    fn discovery_includes_each_file_once_even_across_directory_aliases() {
        let dir = TempDir::new().unwrap();
        let home = dir.path().join("home");
        let project = dir.path().join("project");
        for root in [&home, &project] {
            fs::create_dir_all(root.join(".astra")).unwrap();
        }
        let rules = home.join(".astra/instructions.md");
        fs::write(&rules, "only-once").unwrap();
        fs::hard_link(&rules, project.join(".astra/instructions.md")).unwrap();
        for root in [&home, &project] {
            let text = discover_instructions_from_paths(Some(root), Some(&home)).unwrap();
            assert_eq!(text.matches("only-once").count(), 1);
        }
    }

    #[test]
    fn instruction_aliases_never_use_the_knowledge_excerpt_policy() {
        let dir = TempDir::new().unwrap();
        let project = dir.path().join("project");
        let home = dir.path().join("home");
        for root in [&project, &home] {
            fs::create_dir_all(root.join(".astra")).unwrap();
        }
        let rules = home.join(".astra/instructions.md");
        let knowledge = project.join(".astra/knowledge.md");
        let read = || discover_instructions_from_paths(Some(&project), Some(&home));
        let text = format!("first\n{}\nlast", "x".repeat(super::KNOWLEDGE_BYTES));
        fs::write(&rules, &text).unwrap();
        fs::hard_link(&rules, &knowledge).unwrap();
        let prompt = read().unwrap();
        assert!(prompt.ends_with(&text));
        assert_eq!(prompt.matches("first").count(), 1);
        assert!(!prompt.contains("knowledge.md"));

        fs::write(&rules, "x".repeat(super::INSTRUCTION_BYTES + 1)).unwrap();
        assert!(read().is_none(), "oversized rules cannot be excerpted");

        fs::remove_file(knowledge).unwrap();
        fs::write(project.join(".astra/knowledge.md"), "summary").unwrap();
        fs::write(project.join(".astra/instructions.md"), "project rules").unwrap();
        fs::write(rules, "user rules").unwrap();
        let prompt = read().unwrap();
        assert!(prompt.find("project rules").unwrap() < prompt.find("summary").unwrap());
        assert!(prompt.find("summary").unwrap() < prompt.find("user rules").unwrap());
    }

    #[test]
    fn prompt_reads_stop_at_the_limit_and_only_knowledge_can_be_partial() {
        let mut source = std::io::repeat(b'x').take(100_000);
        assert!(super::read_prompt(&mut source, 8, false).is_err());
        assert_eq!(source.limit(), 100_000 - 9);
        assert_eq!(
            super::read_prompt("abc界".as_bytes(), 5, true).unwrap(),
            "abc"
        );
        assert_eq!(
            super::read_prompt("abc界".as_bytes(), 6, false).unwrap(),
            "abc界"
        );
        assert_eq!(
            super::read_prompt(b"line\ncut".as_slice(), 7, true).unwrap(),
            "line"
        );
    }

    #[test]
    fn discover_instructions_empty_dirs() {
        let dir = TempDir::new().unwrap();
        let result = discover_instructions_from_paths(Some(dir.path()), Some(dir.path()));
        assert!(result.is_none());
    }

    #[test]
    fn discover_instructions_project_only() {
        let dir = TempDir::new().unwrap();
        let astra_dir = dir.path().join(".astra");
        fs::create_dir(&astra_dir).unwrap();
        fs::write(astra_dir.join("instructions.md"), "Project instructions").unwrap();

        let result = discover_instructions_from_paths(Some(dir.path()), None);
        assert!(result.is_some());
        let content = result.unwrap();
        assert!(content.contains("Project instructions"));
        assert!(content.contains("<!-- source:"));
    }

    #[test]
    fn discover_instructions_user_only() {
        let dir = TempDir::new().unwrap();
        let astra_dir = dir.path().join(".astra");
        fs::create_dir(&astra_dir).unwrap();
        fs::write(astra_dir.join("instructions.md"), "User instructions").unwrap();

        let result = discover_instructions_from_paths(None, Some(dir.path()));
        assert!(result.is_some());
        let content = result.unwrap();
        assert!(content.contains("User instructions"));
    }

    #[test]
    fn discover_instructions_combined() {
        let project_dir = TempDir::new().unwrap();
        let user_dir = TempDir::new().unwrap();

        let project_astra = project_dir.path().join(".astra");
        fs::create_dir(&project_astra).unwrap();
        fs::write(project_astra.join("instructions.md"), "Project rules").unwrap();

        let user_astra = user_dir.path().join(".astra");
        fs::create_dir(&user_astra).unwrap();
        fs::write(user_astra.join("instructions.md"), "User defaults").unwrap();

        let result =
            discover_instructions_from_paths(Some(project_dir.path()), Some(user_dir.path()));
        assert!(result.is_some());
        let content = result.unwrap();
        assert!(content.contains("Project rules"));
        assert!(content.contains("User defaults"));
    }

    #[test]
    fn discover_instructions_ignores_empty() {
        let dir = TempDir::new().unwrap();
        let astra_dir = dir.path().join(".astra");
        fs::create_dir(&astra_dir).unwrap();
        fs::write(astra_dir.join("instructions.md"), "   \n\n  ").unwrap();

        let result = discover_instructions_from_paths(Some(dir.path()), None);
        assert!(result.is_none());
    }

    #[test]
    fn format_project_instructions_wraps_content() {
        let result = format_project_instructions("Test content");
        assert!(result.starts_with("<project_instructions>"));
        assert!(result.ends_with("</project_instructions>"));
        assert!(result.contains("Test content"));
    }
}
