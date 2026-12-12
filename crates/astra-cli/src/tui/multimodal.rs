use astra_services::image_input::{
    MAX_IMAGE_PARTS, MAX_MESSAGE_IMAGE_BYTES, MESSAGE_IMAGE_LIMIT_NOTICE,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::cli::clipboard::ClipboardImage;

#[derive(Debug)]
pub(crate) struct ClipboardImageReadEvent {
    pub(crate) request_id: uuid::Uuid,
    pub(crate) session_id: Option<String>,
    pub(crate) attachment_epoch: u64,
    pub(crate) model_name: Option<String>,
    pub(crate) offering_id: Option<String>,
    pub(crate) result: Result<(serde_json::Value, String), String>,
}

fn image_part(image: &ClipboardImage) -> Value {
    let mut url = format!("data:{};base64,", image.mime);
    url.reserve(image.bytes.len().div_ceil(3) * 4);
    STANDARD.encode_string(&image.bytes, &mut url);
    let mut part = json!({"type": "image_url", "image_url": {}});
    part["image_url"]["url"] = Value::String(url);
    part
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

pub(crate) fn check_image_support(
    current_model: Option<&str>,
    offering_id: Option<&str>,
    catalog: &[astra_services::ModelListItemResponse],
) -> Result<(), String> {
    let name = current_model.unwrap_or("default");
    match model_supports_image_input(current_model, offering_id, catalog) {
        Some(true) => Ok(()),
        Some(false) => Err(unsupported_image_model_message(name, catalog)),
        None => Err(format!(
            "Could not find model `{name}` in the catalog. Select a model with /model and paste again."
        )),
    }
}

pub(crate) async fn read_clipboard_image(
    (image_count, attached_bytes): (usize, usize),
    current_model: Option<&str>,
    offering_id: Option<&str>,
    cached_support: Option<Result<(), String>>,
    api: &astra_thin_client::ThinClient,
    auth: Option<&crate::cli::session::session_runtime::AdmittedAuth>,
    read: impl Future<Output = Result<ClipboardImage, String>>,
) -> Result<(Value, String), String> {
    if image_count >= MAX_IMAGE_PARTS {
        return Err(format!(
            "A message can contain at most {MAX_IMAGE_PARTS} images. Send or remove the current attachments first."
        ));
    }
    let needs_catalog = cached_support.transpose()?.is_none();
    // Capture one immutable paste before waiting on the network. A later
    // copy must never change the bytes associated with this key press.
    let image = read.await?;
    if attached_bytes.saturating_add(image.bytes.len()) > MAX_MESSAGE_IMAGE_BYTES {
        return Err(MESSAGE_IMAGE_LIMIT_NOTICE.into());
    }
    if needs_catalog {
        let auth = auth.ok_or("Sign in to check which models accept images.")?;
        let catalog = tokio::time::timeout(
            astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
            crate::cli::session::session_runtime::fetch_admitted_model_catalog(api, auth),
        )
        .await
        .map_err(|_| "Checking image support timed out. Try pasting again.")?
        .map_err(|error| format!("Could not check image support: {error}. Try pasting again."))?;
        check_image_support(current_model, offering_id, &catalog)?;
    }
    Ok((image_part(&image), image_label(image_count, &image)))
}

/// Deleting the visible marker removes the attachments. A parked draft still
/// owns its images until the user restores or discards that draft.
pub(crate) fn clear_removed_images(
    state: &mut crate::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
) -> bool {
    if let Some(marker) = &pane.composer.draft_image_marker
        && !pane.composer.has_visible_images()
        && !pane.has_parked_draft_containing(marker)
    {
        pane.composer.draft_image_marker = None;
        state.pending_image_parts.clear();
        return true;
    }
    false
}

pub(crate) fn apply_clipboard_image_read(
    state: &mut crate::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
    event: ClipboardImageReadEvent,
) -> Option<crate::tui::history_cell::system::SystemCell> {
    use crate::tui::history_cell::system::SystemCell;

    if !pane.composer.finish_image_read(event.request_id) {
        return None;
    }
    if event.session_id != state.session_id
        || event.attachment_epoch != state.session_attachment_epoch
        || event.model_name.as_deref()
            != astra_core::model_override::normalize_model_override(state.model.as_deref())
        || event.offering_id.as_deref()
            != state.model.as_ref().and_then(|model| model.offering_id())
        || pane.has_active_view()
        || pane.composer.is_history_search_active()
        || clear_removed_images(state, pane)
    {
        return Some(SystemCell::info(
            "The model, session, or draft changed. Paste again to attach the image.",
        ));
    }
    let (part, label) = match event.result {
        Ok(image) => image,
        Err(error) => return Some(SystemCell::error(error)),
    };
    if pane.composer.draft_image_marker.is_none() {
        let marker = format!(
            "[Images {:012x}]",
            event.request_id.as_u128() & 0xffff_ffff_ffff
        );
        pane.handle_session_paste(&marker, &[]);
        pane.composer.draft_image_marker = Some(marker);
    }
    state.pending_image_parts.push(part);
    Some(SystemCell::info(format!(
        "{label} attached. Press Ctrl+C to discard the draft."
    )))
}

pub(crate) fn restore_unstarted_image_draft(
    state: &mut crate::cli::session::session_state::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
    submission_id: &str,
    text: String,
) -> bool {
    let Some(submission) = state
        .image_submission
        .take_if(|submission| submission.submission_id == submission_id)
    else {
        return false;
    };
    state.pending_image_parts = submission.parts;
    pane.restore_separate_draft(text);
    true
}

fn image_label(index: usize, image: &ClipboardImage) -> String {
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

fn unsupported_image_model_message(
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

    fn test_pane() -> crate::tui::bottom_pane::BottomPane {
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        pane.composer = crate::tui::bottom_pane::chat_composer::ChatComposer::new_ephemeral();
        pane
    }

    fn image() -> ClipboardImage {
        ClipboardImage {
            mime: "image/png",
            bytes: b"\x89PNG\r\n\x1a\n".to_vec(),
        }
    }

    #[tokio::test]
    async fn clipboard_is_read_before_a_catalog_request() {
        use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "items":[catalog_model("vision", "offer-1", true)], "next_cursor":null,
                "total":1, "limit":50, "catalog_revision":"r1"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        let auth = crate::cli::session::session_runtime::AdmittedAuth::new("test", None);
        let (part, _) = read_clipboard_image(
            (0, 0),
            Some("vision"),
            Some("offer-1"),
            None,
            &api,
            Some(&auth),
            async {
                assert!(server.received_requests().await.unwrap().is_empty());
                Ok(image())
            },
        )
        .await
        .unwrap();
        assert_eq!(part, image_part(&image()));
    }

    #[test]
    fn browsing_history_keeps_the_suspended_draft_and_its_images_together() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        pane.composer.set_text("earlier history");
        pane.handle_key(key(KeyCode::Enter));
        pane.composer.set_text("describe ");
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&mut state, &mut pane, event);
        let original = pane.composer.text();
        pane.handle_key(key(KeyCode::Up));
        assert_eq!(pane.composer.text(), "earlier history");
        assert!(
            pane.has_parked_draft_containing(pane.composer.draft_image_marker.as_deref().unwrap())
        );
        assert!(!clear_removed_images(&mut state, &mut pane));
        for code in [KeyCode::Down, KeyCode::Esc, KeyCode::Enter] {
            let action = pane.handle_key(key(code));
            if code == KeyCode::Enter {
                assert!(
                    matches!(action, crate::tui::bottom_pane::BottomPaneAction::SubmitInput(text) if text == "earlier history")
                );
            }
            assert_eq!(pane.composer.text(), original, "{code:?}");
            assert!(pane.composer.has_visible_images());
            assert_eq!(state.pending_image_parts, [image_part(&image())]);
            pane.handle_key(key(KeyCode::Up));
        }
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
        let label = image_label(0, &image());
        assert_eq!(label, "[Image #1 · image/png · 8 B]");
        assert!(!label.contains("base64"), "{label}");
    }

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

    fn read_event(pane: &mut crate::tui::bottom_pane::BottomPane) -> ClipboardImageReadEvent {
        ClipboardImageReadEvent {
            request_id: pane.composer.begin_image_read().unwrap(),
            session_id: None,
            attachment_epoch: 0,
            model_name: None,
            offering_id: None,
            result: Ok((image_part(&image()), "image".into())),
        }
    }

    #[test]
    fn image_only_draft_survives_preflight_and_is_bound_to_its_own_retry() {
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&mut state, &mut pane, event);
        let draft = pane.composer.clear_and_submit();
        assert_eq!(Some(&draft), pane.composer.draft_image_marker.as_ref());
        state.bind_image_submission_for_turn(Some("first"));
        let parts = state.image_parts_for_turn().to_vec();
        assert_eq!(
            parts,
            vec![
                json!({"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}})
            ]
        );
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
        assert_eq!(state.image_parts_for_turn(), parts);
    }

    #[test]
    fn pending_paste_allows_edits_and_holds_both_submit_actions_until_attached() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.composer.set_text("Describe");
        let event = read_event(&mut pane);
        assert!(pane.composer.begin_image_read().is_none());
        pane.composer.handle_paste(" this");
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        for key in [
            enter,
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
        ] {
            assert!(matches!(
                pane.handle_key_at(key, std::time::Instant::now()),
                BottomPaneAction::Consumed
            ));
            assert_eq!(pane.composer.text(), "Describe this");
        }
        let _ = apply_clipboard_image_read(&mut state, &mut pane, event);
        let BottomPaneAction::SubmitInput(text) =
            pane.handle_key_at(enter, std::time::Instant::now())
        else {
            panic!("completed paste must unblock submission");
        };
        assert!(text.contains("Describe this"));
        assert!(text.contains(pane.composer.draft_image_marker.as_deref().unwrap()));
        assert_eq!(state.pending_image_parts.len(), 1);
        pane.handle_key_at(
            KeyEvent::new(KeyCode::Up, KeyModifiers::NONE),
            std::time::Instant::now(),
        );
        assert_eq!(pane.composer.text(), "Describe this");
    }

    #[test]
    fn deleting_the_marker_while_pasting_does_not_reattach_images() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let first = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&mut state, &mut pane, first);
        let second = read_event(&mut pane);
        pane.handle_key_at(
            KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE),
            std::time::Instant::now(),
        );
        assert!(pane.composer.image_read_pending());
        let _ = apply_clipboard_image_read(&mut state, &mut pane, second);
        assert!(state.pending_image_parts.is_empty());
        assert!(pane.composer.draft_image_marker.is_none());
        assert!(!pane.composer.image_read_pending());
    }

    #[test]
    fn stale_read_cannot_attach_or_consume_a_newer_paste() {
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let stale = read_event(&mut pane);
        pane.composer.set_text("new draft");
        let current = read_event(&mut pane);
        assert!(apply_clipboard_image_read(&mut state, &mut pane, stale).is_none());
        assert!(pane.composer.image_read_pending());
        assert_eq!(pane.composer.text(), "new draft");
        state.model = Some("different".into());
        let _ = apply_clipboard_image_read(&mut state, &mut pane, current);
        assert!(!pane.composer.image_read_pending());
        state.model = None;
        let old_session = read_event(&mut pane);
        state.reset_for_new_session();
        let _ = apply_clipboard_image_read(&mut state, &mut pane, old_session);
        assert!(state.pending_image_parts.is_empty());
        assert!(pane.composer.draft_image_marker.is_none());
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
