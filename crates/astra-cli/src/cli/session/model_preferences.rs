//! Explicit interactive model choices, scoped to the local profile/account and API deployment.
//! The default and the session that changed it commit together. A newly bound session
//! snapshots its inherited preference without changing the default for other terminals.
use super::session_state::{SessionModelChoice, SessionState};
use astra_services::{LocalSessionArtifactStore, SessionArtifactStore};
use astra_turn_types::{ModelSelector, RequestedModelPolicy};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ModelPreference {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    offering_id: Option<String>,
}

impl ModelPreference {
    fn from_choice(choice: &SessionModelChoice) -> Self {
        Self {
            name: choice.to_string(),
            offering_id: choice.offering_id().map(str::to_owned),
        }
    }

    fn apply(&self, state: &mut SessionState) {
        state.model = Some(self.name.clone().into());
        state.cli_context.select_model(Some(&self.name));
        if let Some(id) = &self.offering_id {
            state.cli_context.requested_model_policy = Some(RequestedModelPolicy::Fixed {
                selector: ModelSelector::OfferingId {
                    offering_id: id.clone(),
                },
            });
        }
    }
}

// One rename publishes both the account default and the selection of the session
// that set it. Before replacing this record, archive that session's choice in
// its normal local artifact directory. No operation scans other sessions.
#[derive(Default, Serialize, Deserialize)]
struct LastSelection {
    session: Option<String>,
    choice: Option<ModelPreference>,
}

fn read_json<T: serde::de::DeserializeOwned + Default>(path: &Path) -> io::Result<T> {
    match fs::File::open(path) {
        Ok(file) => Ok(serde_json::from_reader(io::BufReader::new(file))?),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct InteractiveModelPreferences {
    path: PathBuf,
    owner: astra_services::OwnerScope,
    launch_model: Option<String>,
    active: Option<ModelPreference>,
    recorded_session: Option<String>,
}

impl InteractiveModelPreferences {
    fn path(&self) -> Result<&Path, String> {
        if self.owner != astra_services::local_owner_scope() {
            return Err("Model preference owner changed; reopen /model after sign-in.".into());
        }
        Ok(&self.path)
    }
    fn session_file(&self, id: &str) -> io::Result<PathBuf> {
        let directory = LocalSessionArtifactStore
            .session_dir_for_owner(&self.owner, id)
            .map_err(io::Error::other)?;
        Ok(directory.join(format!(
            "model-choice-{}",
            self.path
                .file_name()
                .expect("deployment key")
                .to_string_lossy()
        )))
    }

    fn writer(&self) -> io::Result<fs::File> {
        self.path().map_err(io::Error::other)?;
        fs::create_dir_all(self.path.parent().expect("owner preference directory"))?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.path.with_extension("lock"))?;
        FileExt::try_lock_exclusive(&lock).map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock {
                io::Error::new(
                    error.kind(),
                    "Another Astra process is saving a model choice. Retry the operation.",
                )
            } else {
                error
            }
        })?;
        Ok(lock)
    }

    fn save(&self, session: Option<&str>, choice: Option<ModelPreference>) -> io::Result<()> {
        let _lock = self.writer()?;
        let previous: LastSelection = read_json(&self.path)?;
        if let Some(id) = previous
            .session
            .as_deref()
            .filter(|id| Some(*id) != session)
        {
            let file = self.session_file(id)?;
            // A deleted session no longer needs an override. Never recreate it.
            if file.parent().expect("session directory").try_exists()? {
                astra_core::history_work_baseline::write_json_atomic(&file, &previous.choice)?;
            }
        }
        if let Some(id) = session {
            fs::create_dir_all(self.session_file(id)?.parent().expect("session directory"))?;
        }
        astra_core::history_work_baseline::write_json_atomic(
            &self.path,
            &LastSelection {
                session: session.map(str::to_owned),
                choice,
            },
        )
    }

    fn load(&self, session: Option<&str>) -> io::Result<Option<ModelPreference>> {
        let last: LastSelection = read_json(self.path().map_err(io::Error::other)?)?;
        if let Some(id) = session.filter(|id| Some(*id) != last.session.as_deref()) {
            let saved: Option<ModelPreference> = read_json(&self.session_file(id)?)?;
            if saved.is_some() {
                return Ok(saved);
            }
        }
        Ok(last.choice)
    }

    fn snapshot(&self, id: &str, choice: &ModelPreference) -> io::Result<()> {
        let _lock = self.writer()?;
        let last: LastSelection = read_json(&self.path)?;
        let file = self.session_file(id)?;
        if last.session.as_deref() != Some(id)
            && read_json::<Option<ModelPreference>>(&file)?.is_none()
        {
            fs::create_dir_all(file.parent().expect("session directory"))?;
            astra_core::history_work_baseline::write_json_atomic(&file, choice)?;
        }
        Ok(())
    }
}

impl SessionState {
    pub(crate) fn pinned_model_offering(&self) -> Option<&str> {
        match &self.cli_context.requested_model_policy {
            Some(RequestedModelPolicy::Fixed {
                selector: ModelSelector::OfferingId { offering_id },
            }) => Some(offering_id),
            _ => None,
        }
    }

    pub(crate) fn initialize_model_preferences(
        &mut self,
        api: &astra_thin_client::ThinClient,
    ) -> Result<(), String> {
        let owner = astra_services::local_owner_scope();
        let path = LocalSessionArtifactStore
            .owner_root(&owner)?
            .join("model-preferences")
            .join(format!(
                "{:x}.json",
                Sha256::digest(api.base_url().as_str().as_bytes())
            ));
        if self
            .model_preferences
            .as_ref()
            .is_some_and(|store| store.path == path && self.model.is_some())
        {
            return Ok(());
        }
        self.drop_previous_model_preference();
        let launch_model = if let Some(old) = &self.model_preferences {
            old.launch_model.clone()
        } else if matches!(
            self.cli_context.requested_model_policy,
            Some(RequestedModelPolicy::Fixed { .. })
        ) {
            self.model.as_deref().map(str::to_owned)
        } else {
            None
        };
        self.model_preferences = Some(InteractiveModelPreferences {
            path,
            owner,
            launch_model,
            active: None,
            recorded_session: None,
        });
        let choice = self.saved_model_preference(self.session_id.as_deref())?;
        if let Some(choice) = choice {
            self.apply_saved_model(choice);
        }
        Ok(())
    }

    pub(crate) fn saved_model_preference(
        &self,
        session: Option<&str>,
    ) -> Result<Option<ModelPreference>, String> {
        let Some(store) = &self.model_preferences else {
            return Ok(None);
        };
        if store.launch_model.is_some() {
            return Ok(None);
        }
        store
            .load(session)
            .map_err(|e| format!("Cannot read saved /model choice: {e}"))
    }

    pub(crate) fn apply_saved_model(&mut self, choice: ModelPreference) {
        choice.apply(self);
        if let Some(store) = &mut self.model_preferences {
            store.active = Some(choice);
            store.recorded_session = None;
        }
    }

    pub(crate) fn remember_model_selection(
        &mut self,
        model: Option<&SessionModelChoice>,
    ) -> Result<(), String> {
        let Some(store) = &mut self.model_preferences else {
            return Ok(());
        };
        let choice = model.map(ModelPreference::from_choice);
        store
            .save(self.session_id.as_deref(), choice.clone())
            .map_err(|e| format!("Cannot save the /model choice: {e}"))?;
        store.active = choice;
        store.recorded_session.clone_from(&self.session_id);
        store.launch_model = None;
        Ok(())
    }

    pub(crate) fn remember_bound_session_model(&mut self, id: &str) -> Result<(), String> {
        let Some(store) = &mut self.model_preferences else {
            return Ok(());
        };
        let Some(choice) = &store.active else {
            return Ok(());
        };
        if store.recorded_session.as_deref() != Some(id) {
            store
                .snapshot(id, choice)
                .map_err(|e| format!("Cannot save this session's /model choice: {e}"))?;
            store.recorded_session = Some(id.to_owned());
        }
        Ok(())
    }

    pub(crate) fn drop_previous_model_preference(&mut self) {
        if self
            .model_preferences
            .as_ref()
            .is_some_and(|store| store.active.is_some())
        {
            self.reset_account_model_preference();
        }
    }

    pub(crate) fn reset_account_model_preference(&mut self) {
        if let Some(store) = &mut self.model_preferences {
            store.active = None;
            store.recorded_session = None;
            self.model = store.launch_model.clone().map(Into::into);
            self.cli_context.select_model(store.launch_model.as_deref());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn concurrent_terminals_preserve_bound_session_choices_after_retry() {
        let (_tmp, _dir) = crate::tests::isolated_sessions_dir();
        let api = astra_thin_client::ThinClient::new("https://example.invalid", None).unwrap();
        let start = |session: &str| {
            let mut state = SessionState::default();
            state.set_session_id(session.to_owned());
            state.initialize_model_preferences(&api).unwrap();
            state
        };
        let mut first = start("session-a");
        let mut second = start("session-b");
        let kimi = SessionModelChoice::from("kimi".to_owned());
        let deepseek = SessionModelChoice::from("deepseek".to_owned());
        first.remember_model_selection(Some(&kimi)).unwrap();
        let lock = first.model_preferences.as_ref().unwrap().writer().unwrap();
        assert!(second.remember_model_selection(Some(&deepseek)).is_err());
        assert_eq!(start("session-b").model.as_deref(), Some("kimi"));
        drop(lock);
        second.remember_model_selection(Some(&deepseek)).unwrap();
        assert_eq!(start("session-a").model.as_deref(), Some("kimi"));
        assert_eq!(start("session-b").model.as_deref(), Some("deepseek"));
        assert_eq!(start("session-c").model.as_deref(), Some("deepseek"));
    }
}
