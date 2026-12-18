//! Database skill provider — adapts `SkillService` to the `SkillProvider` trait.
//!
//! Wraps the existing `astra_services::skills::SkillService` to expose
//! database-backed skills through the unified skill framework.

use async_trait::async_trait;
use std::sync::Arc;

use astra_services::skills::{SkillRecord, SkillService};

use crate::manifest::{LoadedSkill, SkillManifest, SkillSourceKind};
use crate::traits::{SkillError, SkillProvider};

/// Adapts `SkillService` (database-backed) to the `SkillProvider` trait.
///
/// Skills in the database follow a different schema from SKILL.md files,
/// so this adapter maps between the two representations.
pub struct DatabaseSkillProvider {
    service: Arc<dyn SkillService>,
    user_id: String,
}

impl DatabaseSkillProvider {
    pub fn new(service: Arc<dyn SkillService>, user_id: String) -> Self {
        Self { service, user_id }
    }

    /// Decode the same published contract for direct and CLI-discovered skills.
    /// The service owns the remote mode and URL. Other manifest fields are
    /// publisher input, never authority for server commands or file access.
    pub fn from_record(record: SkillRecord) -> Result<LoadedSkill, SkillError> {
        use serde_json::Value;

        let Some(Value::Object(mut fields)) = record.metadata else {
            return Err(SkillError::LoadFailed("Missing skill definition".into()));
        };
        let remote = match fields.remove("skill_type") {
            None => false,
            Some(Value::String(kind)) if kind == "local" => false,
            Some(Value::String(kind)) if kind == "remote" => true,
            _ => {
                return Err(SkillError::LoadFailed(
                    "Invalid published skill type".into(),
                ));
            }
        };
        let instructions = match fields.remove("instructions") {
            Some(Value::String(text)) => text,
            None if remote => String::new(),
            _ => {
                return Err(SkillError::LoadFailed(
                    "Missing metadata.instructions".into(),
                ));
            }
        };
        if fields.get("hooks").is_some_and(|value| !value.is_null()) {
            return Err(SkillError::PermissionDenied(
                "Published skills cannot run Server hooks.".into(),
            ));
        }
        // Deserialize only supported fields. In particular a publisher cannot
        // assert a trusted source, a filesystem root or a higher trust tier.
        fields.retain(|key, _| {
            matches!(
                key.as_str(),
                "execution_context"
                    | "user_invocable"
                    | "when_to_use"
                    | "category"
                    | "tags"
                    | "aliases"
                    | "allowed_tools"
                    | "input_schema"
                    | "output_schema"
                    | "remote_url"
                    | "forward_headers"
                    | "required_headers"
                    | "composition"
                    | "success_criteria"
            )
        });
        fields.insert("name".into(), Value::String(record.skill_name));
        let mut manifest: SkillManifest = serde_json::from_value(Value::Object(fields))
            .map_err(|_| SkillError::LoadFailed("Invalid published skill contract".into()))?;
        manifest.version = record.version.parse().unwrap_or_default();
        manifest.description = record.description.unwrap_or_default();
        manifest.source = SkillSourceKind::Database;
        if remote != manifest.remote_url.is_some() {
            return Err(SkillError::LoadFailed(
                "Invalid published remote skill endpoint".into(),
            ));
        }
        if !manifest.success_criteria.is_empty()
            || manifest
                .composition
                .as_ref()
                .is_some_and(|c| !c.steps.is_empty())
        {
            return Err(SkillError::PermissionDenied(
                "Published skills cannot run Server verification or invoke pipeline steps. Use a Server-installed workflow.".into(),
            ));
        }
        Ok(LoadedSkill {
            manifest,
            instruction_tokens: (instructions.len() as u32) / 4,
            instructions,
            resources: None,
            skill_dir: None,
        })
    }
}

/// Number of catalog rows fetched per DB round trip.
///
/// The web composer can expose large personal catalogs. Fetching in pages keeps
/// each query bounded while still allowing selected skills outside the first
/// page to participate in runtime allowlist validation.
const DATABASE_SKILL_DISCOVERY_PAGE_SIZE: u32 = 500;

/// Hard cap for a single runtime resolver snapshot.
///
/// This is not a visibility fallback: if a user grows beyond this size, the
/// resolver design should move to direct name lookups for allowlisted skills.
/// The cap protects prompt construction from accidentally materializing an
/// unbounded catalog in one turn.
const DATABASE_SKILL_DISCOVERY_MAX_ROWS: u32 = 5_000;

#[async_trait]
impl SkillProvider for DatabaseSkillProvider {
    fn source_kind(&self) -> SkillSourceKind {
        SkillSourceKind::Database
    }

    async fn discover(&self) -> Result<Vec<SkillManifest>, SkillError> {
        let mut cursor = None;
        let mut manifests = Vec::new();
        loop {
            let remaining =
                DATABASE_SKILL_DISCOVERY_MAX_ROWS.saturating_sub(manifests.len() as u32);
            if remaining == 0 {
                break;
            }
            let limit = remaining.min(DATABASE_SKILL_DISCOVERY_PAGE_SIZE);
            let result = self
                .service
                .list_skills(self.user_id.clone(), limit, cursor)
                .await
                .map_err(|(_, err)| {
                    SkillError::Internal(format!(
                        "failed to list skills from database for user '{}': {}",
                        self.user_id, err.0.detail
                    ))
                })?;

            let page_len = result.skills.len() as u32;
            manifests.extend(result.skills.into_iter().map(|item| {
                let version = item.version.parse().unwrap_or_default();

                SkillManifest {
                    name: item.skill_name,
                    version,
                    description: item.description.unwrap_or_default(),
                    source: SkillSourceKind::Database,
                    category: item.category,
                    ..Default::default()
                }
            }));

            cursor = result.next_cursor.clone();
            if page_len < limit || cursor.is_none() {
                break;
            }
        }

        Ok(manifests)
    }

    async fn load(&self, name: &str) -> Result<LoadedSkill, SkillError> {
        let record = self
            .service
            .get_skill(self.user_id.clone(), name.to_string(), None)
            .await
            .map_err(|(status, err)| {
                if status == axum::http::StatusCode::NOT_FOUND {
                    SkillError::NotFound(format!("database skill not found: {name}"))
                } else {
                    SkillError::LoadFailed(format!(
                        "failed to load skill '{}' from database: {}",
                        name, err.0.detail
                    ))
                }
            })?;

        Self::from_record(record)
    }

    async fn refresh(&self) -> Result<(), SkillError> {
        // Database is always "fresh" — each discover/load hits the DB directly.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::ErrorResponse;
    use astra_services::skills::*;
    use axum::Json;
    use axum::http::StatusCode;

    struct MockSkillService {
        skills: Vec<SkillListItem>,
    }

    #[async_trait]
    impl SkillService for MockSkillService {
        async fn list_skills(
            &self,
            _user_id: String,
            limit: u32,
            cursor: Option<SkillListCursor>,
        ) -> Result<SkillListRecord, (StatusCode, Json<ErrorResponse>)> {
            let start = cursor
                .as_ref()
                .map(|cursor| {
                    self.skills
                        .iter()
                        .position(|skill| {
                            (
                                skill.skill_name.as_str(),
                                skill.version.as_str(),
                                skill.skill_id.as_str(),
                            ) > (
                                cursor.skill_name.as_str(),
                                cursor.version.as_str(),
                                cursor.skill_id.as_str(),
                            )
                        })
                        .unwrap_or(self.skills.len())
                })
                .unwrap_or(0);
            let end = start
                .saturating_add(limit as usize + 1)
                .min(self.skills.len());
            let mut skills = self.skills[start..end].to_vec();
            let has_more = skills.len() > limit as usize;
            if has_more {
                skills.truncate(limit as usize);
            }
            let next_cursor = if has_more {
                skills.last().map(skill_list_cursor_from_item).transpose()?
            } else {
                None
            };
            Ok(SkillListRecord {
                skills,
                total: Some(self.skills.len() as i64),
                limit,
                next_cursor,
            })
        }

        async fn get_skill(
            &self,
            _user_id: String,
            skill_id: String,
            _version: Option<String>,
        ) -> Result<SkillRecord, (StatusCode, Json<ErrorResponse>)> {
            self.skills
                .iter()
                .find(|s| s.skill_name == skill_id || s.skill_id == skill_id)
                .map(|s| {
                    let metadata = if s.skill_name == "remote-http" {
                        serde_json::json!({
                            "skill_type": "remote",
                            "remote_url": "http://127.0.0.1:18080/skills/execute",
                            "input_schema": {
                                "type": "object",
                                "properties": {
                                    "task": {"type": "string"}
                                }
                            },
                            "output_schema": {
                                "type": "object",
                                "properties": {
                                    "result": {"type": "string"}
                                }
                            },
                            "forward_headers": [
                                "authorization",
                                "x-workspace-id"
                            ],
                            "required_headers": [
                                "x-workspace-id"
                            ]
                        })
                    } else {
                        serde_json::json!({"instructions": "DB skill instructions."})
                    };
                    SkillRecord {
                        skill_id: s.skill_id.clone(),
                        skill_name: s.skill_name.clone(),
                        version: s.version.clone(),
                        description: s.description.clone(),
                        metadata: Some(metadata),
                        created_at: s.created_at.clone(),
                    }
                })
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        Json(ErrorResponse::new(format!(
                            "Skill '{}' not found",
                            skill_id
                        ))),
                    )
                })
        }

        async fn get_skill_info(
            &self,
            _: String,
            _: String,
        ) -> Result<SkillInfoRecord, (StatusCode, Json<ErrorResponse>)> {
            Err((
                StatusCode::NOT_IMPLEMENTED,
                Json(ErrorResponse::new("get_skill_info not available")),
            ))
        }

        async fn list_skill_versions(
            &self,
            _: String,
            _: String,
        ) -> Result<Vec<SkillVersionRecord>, (StatusCode, Json<ErrorResponse>)> {
            Err((
                StatusCode::NOT_IMPLEMENTED,
                Json(ErrorResponse::new("list_skill_versions not available")),
            ))
        }

        async fn get_skill_status(
            &self,
            _: String,
            _: u32,
        ) -> Result<SkillStatusRecord, (StatusCode, Json<ErrorResponse>)> {
            Err((
                StatusCode::NOT_IMPLEMENTED,
                Json(ErrorResponse::new("get_skill_status not available")),
            ))
        }

        async fn publish_skill(
            &self,
            _: String,
            _: SkillPublishRequestData,
        ) -> Result<serde_json::Value, (StatusCode, Json<ErrorResponse>)> {
            Err((
                StatusCode::NOT_IMPLEMENTED,
                Json(ErrorResponse::new("publish_skill not available")),
            ))
        }

        async fn unpublish_skill(
            &self,
            _: String,
            _: String,
        ) -> Result<serde_json::Value, (StatusCode, Json<ErrorResponse>)> {
            Err((
                StatusCode::NOT_IMPLEMENTED,
                Json(ErrorResponse::new("unpublish_skill not available")),
            ))
        }
    }

    fn mock_service() -> Arc<dyn SkillService> {
        Arc::new(MockSkillService {
            skills: vec![
                SkillListItem {
                    skill_id: "review@1.0.0".into(),
                    skill_name: "review".into(),
                    version: "1.0.0".into(),
                    description: Some("Code review skill".into()),
                    status: Some("active".into()),
                    source: Some("user".into()),
                    category: Some("code-quality".into()),
                    created_at: None,
                },
                SkillListItem {
                    skill_id: "deploy@2.0.0".into(),
                    skill_name: "deploy".into(),
                    version: "2.0.0".into(),
                    description: Some("Deployment automation".into()),
                    status: Some("active".into()),
                    source: Some("marketplace".into()),
                    category: Some("devops".into()),
                    created_at: None,
                },
                SkillListItem {
                    skill_id: "remote-http@1.0.0".into(),
                    skill_name: "remote-http".into(),
                    version: "1.0.0".into(),
                    description: Some("Remote HTTP skill".into()),
                    status: Some("active".into()),
                    source: Some("user".into()),
                    category: Some("integration".into()),
                    created_at: None,
                },
            ],
        })
    }

    #[tokio::test]
    async fn discover_lists_all_skills() {
        let provider = DatabaseSkillProvider::new(mock_service(), "user-1".to_string());
        let manifests = provider.discover().await.unwrap();
        assert_eq!(manifests.len(), 3);

        let names: Vec<&str> = manifests.iter().map(|m| m.name.as_str()).collect();
        assert!(names.contains(&"review"));
        assert!(names.contains(&"deploy"));
        assert!(names.contains(&"remote-http"));

        assert!(
            manifests
                .iter()
                .all(|m| m.source == SkillSourceKind::Database)
        );
    }

    #[tokio::test]
    async fn load_returns_instructions() {
        let provider = DatabaseSkillProvider::new(mock_service(), "user-1".to_string());
        let loaded = provider.load("review").await.unwrap();
        assert_eq!(loaded.manifest.name, "review");
        assert_eq!(loaded.instructions, "DB skill instructions.");
        assert_eq!(loaded.manifest.source, SkillSourceKind::Database);
    }

    #[tokio::test]
    async fn load_not_found() {
        let provider = DatabaseSkillProvider::new(mock_service(), "user-1".to_string());
        let result = provider.load("nonexistent").await;
        assert!(matches!(result, Err(SkillError::NotFound(_))));
    }

    #[test]
    fn published_contract_cannot_supply_execution_authority_or_skip_required_checks() {
        let read = |metadata| {
            DatabaseSkillProvider::from_record(SkillRecord {
                skill_id: "published".into(),
                skill_name: "review".into(),
                version: "1.0.0".into(),
                description: None,
                created_at: None,
                metadata: Some(metadata),
            })
        };
        let loaded = read(serde_json::json!({
            "instructions":"review", "source":"bundled", "trust_tier":"verified",
            "allowed_tools":["read_file"], "execution_context":"fork"
        }))
        .unwrap();
        assert_eq!(loaded.manifest.source, SkillSourceKind::Database);
        assert_eq!(
            loaded.manifest.trust_tier,
            crate::manifest::TrustTier::Unverified
        );
        assert_eq!(loaded.manifest.allowed_tools, ["read_file"]);
        for mut fields in [
            serde_json::json!({"execution_context":"fork","success_criteria":[{"required":true}]}),
            serde_json::json!({"hooks":{"pre_invoke":["run"]}}),
            serde_json::json!({"composition":{"steps":[{"skill":"internal"}]}}),
            serde_json::json!({"skill_type":"local","remote_url":"https://example.com"}),
            serde_json::json!({"skill_type":"remote"}),
            serde_json::json!({"execution_context":"unknown"}),
        ] {
            fields["instructions"] = "Never inline this".into();
            assert!(read(fields).is_err());
        }
    }

    #[tokio::test]
    async fn load_remote_skill_maps_remote_url_and_schema() {
        let provider = DatabaseSkillProvider::new(mock_service(), "user-1".to_string());
        let loaded = provider.load("remote-http").await.unwrap();
        assert_eq!(loaded.manifest.name, "remote-http");
        assert_eq!(
            loaded.manifest.remote_url.as_deref(),
            Some("http://127.0.0.1:18080/skills/execute")
        );
        assert!(loaded.manifest.input_schema.is_some());
        assert!(loaded.manifest.output_schema.is_some());
        assert_eq!(
            loaded.manifest.forward_headers,
            vec!["authorization".to_string(), "x-workspace-id".to_string()]
        );
        assert_eq!(
            loaded.manifest.required_headers,
            vec!["x-workspace-id".to_string()]
        );
    }
}
