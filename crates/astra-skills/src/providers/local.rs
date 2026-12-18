//! Local filesystem skill provider — discovers and loads skills from SKILL.md files.
//!
//! Scans filesystem directories for skill directories containing a `SKILL.md`
//! file. Agent Skills-compatible paths are discovered automatically.

use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::RwLock;

use crate::loader;
use crate::manifest::{LoadedSkill, SkillManifest, SkillSourceKind};
use crate::traits::{SkillError, SkillProvider};

/// Provides skills from local filesystem directories.
pub struct LocalSkillProvider {
    /// Directories to scan for skills.
    search_paths: Vec<PathBuf>,
    // Bind the selected manifest to its original root and file. Never turn
    // model input into a path or scan other roots when a selected file moves.
    files: RwLock<HashMap<String, (usize, PathBuf)>>,
}

impl LocalSkillProvider {
    /// Create with standard CLI search paths.
    ///
    /// This includes project walk-up paths (`.astra/skills/`, `.agent/skills/`,
    /// `.claude/skills/`) plus user-level HOME paths. Use this for standalone CLI
    /// execution, where project-local skills are part of the local workspace.
    pub fn standard() -> Self {
        Self::with_paths(loader::skill_search_paths())
    }

    /// Create with walk-up search paths anchored at an explicit project root.
    ///
    /// Unlike [`Self::standard`], discovery is anchored at `project_root` instead
    /// of the process current directory. Tool execution may run in a workspace
    /// that differs from the process cwd (e.g. a CLI process launched from a
    /// monorepo while the session workspace is a nested repository); anchoring
    /// at the explicit root keeps that workspace's project skills visible.
    pub fn with_project_root(project_root: &std::path::Path) -> Self {
        Self::with_paths(loader::skill_search_paths_from_root(project_root))
    }

    /// Create with only user-level HOME search paths.
    ///
    /// This is the provider API servers should use for their deployment-local
    /// catalog. It deliberately does not walk the current working directory, so
    /// a server launched from a repository cannot accidentally expose that
    /// repository's project-local skills to every web user.
    pub fn home_global() -> Self {
        Self::with_paths(loader::home_skill_search_paths())
    }

    /// Create with custom search paths.
    pub fn with_paths(paths: Vec<PathBuf>) -> Self {
        Self {
            search_paths: paths,
            files: RwLock::default(),
        }
    }
}

fn index_error<T>(_: std::sync::PoisonError<T>) -> SkillError {
    SkillError::Internal("local skill index lock poisoned".into())
}

#[async_trait]
impl SkillProvider for LocalSkillProvider {
    fn source_kind(&self) -> SkillSourceKind {
        SkillSourceKind::Local
    }

    fn for_discovery(&self) -> Option<std::sync::Arc<dyn SkillProvider>> {
        Some(std::sync::Arc::new(Self::with_paths(
            self.search_paths.clone(),
        )))
    }

    async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
        let mut manifests = Vec::new();
        let mut files = HashMap::new();
        let mut seen_paths = HashSet::new();

        for (index, root) in self.search_paths.iter().enumerate() {
            let mut candidates = loader::discover_skills_in_dir(root);
            candidates.sort_unstable();
            for (_, path) in candidates {
                // Different search roots may refer to the same physical file.
                let Ok(canonical) = path.canonicalize() else {
                    continue;
                };
                if !seen_paths.insert(canonical) {
                    continue;
                }
                match loader::load_skill_from_path_confined(&path, root) {
                    Ok(skill) => {
                        let name = skill.manifest.name.to_ascii_lowercase();
                        if let std::collections::hash_map::Entry::Vacant(slot) = files.entry(name) {
                            slot.insert((index, path));
                            manifests.push(skill.manifest);
                        }
                    }
                    Err(e) => eprintln!("  ⚠ Failed to parse {}: {}", path.display(), e),
                }
            }
        }
        // Register aliases last so they cannot shadow canonical names.
        for manifest in &manifests {
            let file = files[&manifest.name.to_ascii_lowercase()].clone();
            for alias in &manifest.aliases {
                if !alias.trim().is_empty() {
                    files
                        .entry(alias.trim().to_ascii_lowercase())
                        .or_insert_with(|| file.clone());
                }
            }
        }
        *self.files.write().map_err(index_error)? = files;
        Ok(manifests)
    }

    async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
        // Direct provider callers may load before discovery. Registry loads
        // already have an index and only open the chosen file.
        if self.files.read().map_err(index_error)?.is_empty() {
            self.discover().await?;
        }
        let (index, path) = self
            .files
            .read()
            .map_err(index_error)?
            .get(&name.trim().to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| SkillError::NotFound(format!("local skill not found: {name}")))?;
        loader::load_skill_from_path_confined(&path, &self.search_paths[index])
    }

    async fn refresh(&self) -> Result<(), SkillError> {
        self.files.write().map_err(index_error)?.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn create_test_skill(dir: &std::path::Path, name: &str, content: &str) {
        let skill_dir = dir.join(name);
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(skill_dir.join("SKILL.md"), content).unwrap();
    }

    #[tokio::test]
    async fn discover_finds_local_skills() {
        let dir = TempDir::new().unwrap();
        create_test_skill(
            dir.path(),
            "review",
            "---\nname: review\ndescription: Code review\n---\nReview the code.",
        );
        create_test_skill(
            dir.path(),
            "debug",
            "---\nname: debug\ndescription: Debug helper\n---\nDebug the issue.",
        );

        let provider = LocalSkillProvider::with_paths(vec![dir.path().to_path_buf()]);
        let manifests = provider.discover().await.unwrap();
        assert_eq!(manifests.len(), 2);

        let names: Vec<&str> = manifests.iter().map(|m| m.name.as_str()).collect();
        assert!(names.contains(&"review"));
        assert!(names.contains(&"debug"));
    }

    #[tokio::test]
    async fn load_returns_full_skill() {
        let dir = TempDir::new().unwrap();
        create_test_skill(
            dir.path(),
            "test-skill",
            "---\nname: test-skill\ndescription: A test\n---\nStep 1: Do it.\nStep 2: Done.",
        );

        let provider = LocalSkillProvider::with_paths(vec![dir.path().to_path_buf()]);
        let loaded = provider.load("test-skill").await.unwrap();

        assert_eq!(loaded.manifest.name, "test-skill");
        assert!(loaded.instructions.contains("Step 1"));
        assert_eq!(loaded.manifest.source, SkillSourceKind::Local);
    }

    #[tokio::test]
    async fn load_not_found() {
        let dir = TempDir::new().unwrap();
        let provider = LocalSkillProvider::with_paths(vec![dir.path().to_path_buf()]);
        let result = provider.load("nonexistent").await;
        assert!(matches!(result, Err(SkillError::NotFound(_))));
    }

    /// Kebab-case manifest `name` with snake_case directory.
    #[tokio::test]
    async fn load_resolves_kebab_name_from_snake_case_dir() {
        let dir = TempDir::new().unwrap();
        create_test_skill(
            dir.path(),
            "review_changes",
            "---\nname: review-changes\ndescription: Review\n---\nDo the review.",
        );

        let provider = LocalSkillProvider::with_paths(vec![dir.path().to_path_buf()]);
        let loaded = provider.load("review-changes").await.unwrap();
        assert_eq!(loaded.manifest.name, "review-changes");
        assert!(loaded.instructions.contains("Do the review."));
    }

    #[tokio::test]
    async fn load_resolves_by_alias_when_dir_name_differs() {
        let dir = TempDir::new().unwrap();
        create_test_skill(
            dir.path(),
            "my_skill_dir",
            "---\nname: canonical\ndescription: X\naliases:\n  - review-changes\n---\nBody.",
        );

        let provider = LocalSkillProvider::with_paths(vec![dir.path().to_path_buf()]);
        let loaded = provider.load("REVIEW-CHANGES").await.unwrap();
        assert_eq!(loaded.manifest.name, "canonical");
    }

    #[tokio::test]
    async fn priority_order_respected() {
        let high = TempDir::new().unwrap();
        let low = TempDir::new().unwrap();

        create_test_skill(
            high.path(),
            "project_copy",
            "---\nname: shared\ndescription: High priority\n---\nHigh.",
        );
        create_test_skill(
            low.path(),
            "shared",
            "---\nname: shared\ndescription: Low priority\n---\nLow.",
        );

        let provider = LocalSkillProvider::with_paths(vec![
            high.path().to_path_buf(),
            low.path().to_path_buf(),
        ]);

        let manifests = provider.discover().await.unwrap();
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].description, "High priority");
        assert_eq!(
            provider.load("shared").await.unwrap().instructions.trim(),
            "High."
        );
    }

    #[tokio::test]
    async fn load_stays_bound_to_the_discovered_file_until_refresh() {
        let dir = TempDir::new().unwrap();
        for (folder, text) in [("shared", "Second"), ("first", "First")] {
            create_test_skill(
                dir.path(),
                folder,
                &format!("---\nname: shared\ndescription: {text}\n---\n{text}"),
            );
        }
        let provider = LocalSkillProvider::with_paths(vec![dir.path().into()]);
        let manifests = provider.discover().await.unwrap();
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].description, "First");
        assert_eq!(provider.load("shared").await.unwrap().instructions, "First");
        std::fs::remove_file(dir.path().join("first/SKILL.md")).unwrap();
        assert!(provider.load("shared").await.is_err());
        provider.refresh().await.unwrap();
        assert_eq!(
            provider.load("shared").await.unwrap().instructions,
            "Second"
        );
    }

    #[tokio::test]
    async fn missing_dir_is_silently_skipped() {
        let provider =
            LocalSkillProvider::with_paths(vec![PathBuf::from("/nonexistent/path/skills")]);
        let manifests = provider.discover().await.unwrap();
        assert!(manifests.is_empty());
    }

    #[tokio::test]
    async fn with_project_root_anchors_discovery_at_explicit_root() {
        let root = TempDir::new().unwrap();
        // Project-local skill dirs under the explicit root.
        std::fs::create_dir_all(root.path().join(".astra").join("skills")).unwrap();
        std::fs::create_dir_all(root.path().join(".agent").join("skills")).unwrap();
        create_test_skill(
            &root.path().join(".astra").join("skills"),
            "rooted-skill",
            "---\nname: rooted-skill\ndescription: From project root\n---\nRooted.",
        );

        let provider = LocalSkillProvider::with_project_root(root.path());
        let manifests = provider.discover().await.unwrap();
        assert!(
            manifests.iter().any(|m| m.name == "rooted-skill"),
            "project-root-anchored discovery must find the project skill, got: {manifests:?}"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn symlink_dedup_prevents_double_loading() {
        let real_dir = TempDir::new().unwrap();
        let link_dir = TempDir::new().unwrap();

        create_test_skill(
            real_dir.path(),
            "review",
            "---\nname: review\ndescription: Real\n---\nInstructions.",
        );

        // Create a symlink pointing to the real skill directory
        let link_target = link_dir.path().join("review");
        std::os::unix::fs::symlink(real_dir.path().join("review"), &link_target).unwrap();

        // Both real and symlink dirs in search paths
        let provider = LocalSkillProvider::with_paths(vec![
            real_dir.path().to_path_buf(),
            link_dir.path().to_path_buf(),
        ]);

        let manifests = provider.discover().await.unwrap();
        // Should only find the skill once despite the symlink
        assert_eq!(manifests.len(), 1);
    }

    #[tokio::test]
    async fn review_changes_skill_recommends_fixed_fanout_for_parallel_reviews() {
        let repo_skills = astra_core::test_paths::workspace_path(".agent/skills")
            .canonicalize()
            .expect("repo skills dir should resolve in workspace tests");
        let provider = LocalSkillProvider::with_paths(vec![repo_skills]);
        let loaded = provider.load("review-changes").await.unwrap();
        assert!(
            loaded
                .manifest
                .allowed_tools
                .iter()
                .any(|tool| tool == "agent_fanout"),
            "review-changes recommends the fixed fanout workflow"
        );
        assert!(
            !loaded
                .manifest
                .allowed_tools
                .iter()
                .any(|tool| tool == "agent"),
            "review-changes should not recommend a competing per-agent lifecycle"
        );
    }

    #[tokio::test]
    async fn standard_astra_priority_prefers_agent_contract_over_claude_compatibility() {
        let root = TempDir::new().unwrap();
        std::fs::create_dir_all(root.path().join(".git")).unwrap();
        let agent_skills = root.path().join(".agent/skills");
        let claude_skills = root.path().join(".claude/skills");

        create_test_skill(
            &agent_skills,
            "review_changes",
            "---\nname: review-changes\ndescription: Astra review contract\nallowed_tools:\n  - agent_fanout\n---\nVerify every child finding before synthesis.",
        );
        create_test_skill(
            &claude_skills,
            "review_changes",
            "---\nname: review-changes\ndescription: Compatibility review contract\nallowed_tools:\n  - read_file\n---\nCompatibility instructions.",
        );

        let provider =
            LocalSkillProvider::with_paths(loader::skill_search_paths_from(root.path(), None));
        let loaded = provider.load("review-changes").await.unwrap();

        assert_eq!(loaded.manifest.description, "Astra review contract");
        assert!(
            loaded
                .manifest
                .allowed_tools
                .iter()
                .any(|tool| tool == "agent_fanout")
        );
        assert!(
            loaded
                .instructions
                .contains("Verify every child finding before synthesis")
        );
    }
}
