use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::cli::clipboard::ClipboardImage;

pub(crate) const MAX_DRAFT_IMAGES: usize = astra_services::image_input::MAX_IMAGE_PARTS;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct InteractiveSubmission {
    pub(crate) text: String,
    pub(crate) images: Vec<ClipboardImage>,
}

impl InteractiveSubmission {
    pub(crate) fn is_empty(&self) -> bool {
        self.text.trim().is_empty() && self.images.is_empty()
    }

    pub(crate) fn image_parts(&self) -> Vec<Value> {
        self.images.iter().map(image_part).collect()
    }
}

pub(crate) fn image_part(image: &ClipboardImage) -> Value {
    json!({
        "type": "image_url",
        "image_url": {
            "url": format!(
                "data:{};base64,{}",
                image.mime,
                STANDARD.encode(&image.bytes)
            )
        }
    })
}

fn model_supports_image_input(
    current_model: Option<&str>,
    current_offering_id: Option<&str>,
    catalog: &[astra_services::ModelListItemResponse],
) -> Option<bool> {
    let selected_model = match current_offering_id {
        Some(offering_id) => catalog
            .iter()
            .find(|model| model.offering_id == offering_id),
        None => current_model.and_then(|name| catalog.iter().find(|model| model.name == name)),
    };
    selected_model.map(|model| model.supports_image_input)
}

pub(crate) async fn attach_clipboard_image(
    pending_parts: &mut Vec<Value>,
    current_model: Option<&str>,
    current_offering_id: Option<&str>,
    cached_catalog: Option<Vec<astra_services::ModelListItemResponse>>,
    api: &astra_thin_client::ThinClient,
    auth: Option<&crate::cli::session::session_runtime::AdmittedAuth>,
) -> Result<String, String> {
    let catalog = match cached_catalog {
        Some(rows) => rows,
        None => {
            let auth = auth.ok_or("Sign in to check which models accept images.")?;
            tokio::time::timeout(
                astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
                crate::cli::session::session_runtime::fetch_admitted_model_catalog(api, auth),
            )
            .await
            .map_err(|_| "Checking image support timed out. Try pasting again.")?
            .map_err(|error| {
                format!("Could not check image support: {error}. Try pasting again.")
            })?
        }
    };
    let model_name = current_model.unwrap_or("default");
    let supports_images = model_supports_image_input(current_model, current_offering_id, &catalog)
        .ok_or_else(|| format!("Could not find model `{model_name}` in the catalog. Select a model with /model and paste again."))?;
    if !supports_images {
        return Err(unsupported_image_model_message(model_name, &catalog));
    }
    if pending_parts.len() >= MAX_DRAFT_IMAGES {
        return Err(format!(
            "A message can contain at most {MAX_DRAFT_IMAGES} images. Send or remove the current attachments first."
        ));
    }

    let image = crate::cli::clipboard::read_clipboard_image_async().await?;
    let attached_bytes = pending_parts
        .iter()
        .filter_map(|part| part["image_url"]["url"].as_str()?.split_once(','))
        .map(|(_, payload)| astra_services::image_input::decoded_payload_bytes(payload))
        .fold(image.bytes.len(), usize::saturating_add);
    if attached_bytes > astra_services::image_input::MAX_MESSAGE_IMAGE_BYTES {
        return Err(astra_services::image_input::MESSAGE_IMAGE_LIMIT_NOTICE.into());
    }
    let label = image_label(pending_parts.len(), &image);
    pending_parts.push(image_part(&image));
    Ok(format!(
        "{label} attached · {} image(s) in this draft. Press Ctrl+C to discard the draft.",
        pending_parts.len()
    ))
}

/// Refuse explicit submission while this composer draft still owns an
/// outstanding image paste. The key is consumed before moving text to history.
pub(crate) fn clipboard_image_paste_blocks_submission(
    draft_revision: Option<u64>,
    pane: &crate::tui::bottom_pane::BottomPane,
    key: crossterm::event::KeyEvent,
) -> bool {
    use crossterm::event::{KeyCode, KeyModifiers};
    let submit = match key.code {
        KeyCode::Enter => !key
            .modifiers
            .intersects(KeyModifiers::SHIFT | KeyModifiers::ALT),
        KeyCode::Char('q' | 'Q') => key.modifiers.contains(KeyModifiers::CONTROL),
        _ => false,
    };
    submit
        && !pane.has_active_view()
        && !pane.composer.is_browsing_history()
        && draft_revision == Some(pane.composer.draft_revision())
}

pub(crate) fn apply_clipboard_image_read(
    state: &mut crate::cli::session::session_state::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
    event: crate::tui::event::ClipboardImageReadEvent,
) -> crate::tui::history_cell::system::SystemCell {
    if pane.has_active_view()
        || pane.composer.is_history_search_active()
        || event.model_name.as_deref()
            != astra_core::model_override::normalize_model_override(state.model.as_deref())
        || event.offering_id.as_deref()
            != state.model.as_ref().and_then(|model| model.offering_id())
        || !event.is_current(
            state.session_id.as_deref(),
            state.session_attachment_epoch,
            pane.composer.draft_revision(),
            &state.pending_image_parts,
            state
                .clipboard_image_request_id
                .as_ref()
                .map(|(id, _)| id.as_str()),
        )
    {
        if state
            .clipboard_image_request_id
            .as_ref()
            .is_some_and(|(id, _)| id == &event.request_id)
        {
            state.clipboard_image_request_id = None;
        }
        return crate::tui::history_cell::system::SystemCell::info(
            "Clipboard image result discarded because the model, session, or draft changed. Paste again to attach it.",
        );
    }

    state.clipboard_image_request_id = None;
    match event.result {
        Ok((parts, message)) => {
            if state.draft_image_marker.is_none() {
                let marker = format!(
                    "[Images {}]",
                    event
                        .request_id
                        .rsplit('-')
                        .next()
                        .unwrap_or(&event.request_id)
                );
                pane.composer.handle_paste(&marker);
                state.draft_image_marker = Some(marker);
            }
            state.pending_image_parts = parts;
            crate::tui::history_cell::system::SystemCell::info(message)
        }
        Err(error) => crate::tui::history_cell::system::SystemCell::error(error),
    }
}

pub(crate) fn restore_unstarted_image_draft(
    state: &mut crate::cli::session::session_state::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
    submission_id: &str,
    text: String,
) -> bool {
    if state
        .image_submission
        .as_ref()
        .is_none_or(|submission| submission.submission_id != submission_id)
    {
        return false;
    }
    let submission = state
        .image_submission
        .take()
        .expect("matching image submission");
    state.pending_image_parts = submission.parts;
    pane.restore_separate_draft(text);
    true
}

pub(crate) fn image_label(index: usize, image: &ClipboardImage) -> String {
    format!(
        "[Image #{} · {} · {}]",
        index + 1,
        image.mime,
        display_bytes(image.bytes.len())
    )
}

fn display_bytes(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
    }
}

pub(crate) fn unsupported_image_model_message(
    current_model: &str,
    catalog: &[astra_services::ModelListItemResponse],
) -> String {
    let capable: Vec<&str> = catalog
        .iter()
        .filter(|model| model.supports_image_input)
        .map(|model| model.name.as_str())
        .collect();
    unsupported_image_model_message_from_names(current_model, &capable)
}

fn unsupported_image_model_message_from_names(current_model: &str, capable: &[&str]) -> String {
    if capable.is_empty() {
        return format!(
            "Current model `{current_model}` does not support image input. No image-capable models are available in the catalog."
        );
    }
    let examples = capable
        .iter()
        .take(3)
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Current model `{current_model}` does not support image input. Image-capable models ({} total): {examples}.",
        capable.len()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(byte: u8) -> ClipboardImage {
        ClipboardImage {
            mime: "image/png",
            bytes: vec![byte, 2, 3],
        }
    }

    #[test]
    fn image_only_and_mixed_submissions_use_the_required_parts_contract() {
        let image_only = InteractiveSubmission {
            text: String::new(),
            images: vec![image(1)],
        };
        assert!(!image_only.is_empty());
        assert_eq!(
            image_only.image_parts(),
            vec![json!({
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64,AQID"}
            })]
        );

        let mixed = InteractiveSubmission {
            text: "describe this".to_string(),
            images: vec![image(1)],
        };
        assert_eq!(mixed.text, "describe this");
        assert_eq!(mixed.image_parts(), image_only.image_parts());
    }

    #[test]
    fn unsupported_model_message_lists_three_and_the_full_total() {
        let message = unsupported_image_model_message_from_names(
            "text-only",
            &["vision-a", "vision-b", "vision-c", "vision-d"],
        );
        assert!(message.contains("4 total"), "{message}");
        assert!(message.contains("vision-a"), "{message}");
        assert!(message.contains("vision-c"), "{message}");
        assert!(!message.contains("vision-d"), "{message}");

        let empty = unsupported_image_model_message_from_names("text-only", &[]);
        assert!(empty.contains("No image-capable models"), "{empty}");
    }

    #[test]
    fn labels_contain_only_metadata() {
        let label = image_label(0, &image(0));
        assert_eq!(label, "[Image #1 · image/png · 3 B]");
        assert!(!label.contains("base64"), "{label}");
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;

    fn catalog_model(
        name: &str,
        offering_id: &str,
        supports_image_input: bool,
    ) -> astra_services::ModelListItemResponse {
        astra_services::ModelListItemResponse {
            supports_image_input,
            supported_reasoning_efforts: None,
            thinking_protocol: None,
            offering_id: offering_id.into(),
            access_id: "genesis".into(),
            access_kind: astra_services::ModelAccessKind::AstraCloud,
            access_label: "Genesis".into(),
            execution_placement: astra_services::ModelExecutionPlacement::Server,
            name: name.into(),
            provider: "openai".into(),
            description: None,
            is_active: true,
            context_window: 128_000,
            max_completion_tokens: None,
            architecture: None,
            thinking_capability: None,
            pricing: None,
        }
    }

    #[test]
    fn attached_images_are_visible_in_the_draft_and_survive_a_preflight_retry() {
        let mut state = crate::cli::session::session_state::SessionState::default();
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        let part =
            json!({"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}});
        state.clipboard_image_request_id = Some(("paste".into(), pane.composer.draft_revision()));
        let event = crate::tui::event::ClipboardImageReadEvent {
            request_id: "paste".into(),
            session_id: None,
            attachment_epoch: state.session_attachment_epoch,
            draft_revision: pane.composer.draft_revision(),
            original_parts: Vec::new(),
            model_name: None,
            offering_id: None,
            result: Ok((vec![part.clone()], String::new())),
        };
        state.model = Some("a-different-model".into());
        let stale = crate::tui::event::ClipboardImageReadEvent {
            result: event.result.clone(),
            request_id: "paste".into(),
            session_id: None,
            attachment_epoch: state.session_attachment_epoch,
            draft_revision: pane.composer.draft_revision(),
            original_parts: Vec::new(),
            model_name: None,
            offering_id: None,
        };
        let _ = apply_clipboard_image_read(&mut state, &mut pane, stale);
        assert!(state.pending_image_parts.is_empty());
        assert!(state.draft_image_marker.is_none());
        state.model = None;
        state.clipboard_image_request_id = Some(("paste".into(), pane.composer.draft_revision()));
        let _ = apply_clipboard_image_read(&mut state, &mut pane, event);
        let draft = pane.composer.clear_and_submit();
        assert!(draft.contains(state.draft_image_marker.as_deref().unwrap()));
        state.bind_image_submission_for_turn(Some("first"));
        assert_eq!(state.image_parts_for_turn(), vec![part.clone()]);
        assert!(!restore_unstarted_image_draft(
            &mut state,
            &mut pane,
            "unrelated",
            draft.clone()
        ));
        assert!(restore_unstarted_image_draft(
            &mut state,
            &mut pane,
            "first",
            draft.clone()
        ));
        assert_eq!(pane.composer.text(), draft);
        state.bind_image_submission_for_turn(Some("retry"));
        assert_eq!(state.image_parts_for_turn(), vec![part]);
    }

    #[test]
    fn pending_image_paste_follows_edits_and_blocks_submit_until_it_finishes() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut state = crate::SessionState::default();
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        pane.composer.set_text("Describe");
        let revision = pane.composer.draft_revision();
        state.clipboard_image_request_id = Some(("paste".into(), revision));
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        pane.composer.handle_paste(" this");
        assert_eq!(pane.composer.text(), "Describe this");
        assert!(clipboard_image_paste_blocks_submission(
            Some(revision),
            &pane,
            enter
        ));
        assert!(!clipboard_image_paste_blocks_submission(
            Some(revision),
            &pane,
            KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT),
        ));
        let part =
            json!({"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}});
        let part_event = || crate::tui::event::ClipboardImageReadEvent {
            request_id: "paste".into(),
            session_id: None,
            attachment_epoch: 0,
            draft_revision: revision,
            original_parts: Vec::new(),
            model_name: None,
            offering_id: None,
            result: Ok((vec![part.clone()], "attached".into())),
        };
        let _ = apply_clipboard_image_read(&mut state, &mut pane, part_event());
        assert_eq!(state.pending_image_parts, vec![part.clone()]);
        assert!(pane.composer.text().contains("Describe this"));
        assert!(state.clipboard_image_request_id.is_none());

        state.pending_image_parts.clear();
        state.clipboard_image_request_id = Some(("paste".into(), revision));
        pane.composer.set_text("A replacement draft");
        assert!(!clipboard_image_paste_blocks_submission(
            Some(revision),
            &pane,
            enter
        ));
        let _ = apply_clipboard_image_read(&mut state, &mut pane, part_event());
        assert!(state.pending_image_parts.is_empty());
        assert_eq!(pane.composer.text(), "A replacement draft");
    }

    #[test]
    fn offering_id_controls_default_and_effort_image_capability() {
        let catalog = vec![
            catalog_model("text-first", "offer-text", false),
            catalog_model("vision-second", "offer-vision", true),
        ];
        assert_eq!(
            model_supports_image_input(Some("vision-second:max"), Some("offer-vision"), &catalog),
            Some(true)
        );
        assert_eq!(
            model_supports_image_input(Some("default"), Some("offer-vision"), &catalog),
            Some(true)
        );
        assert_eq!(model_supports_image_input(None, None, &catalog), None);
    }
}
