use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::cli::clipboard::ClipboardImage;

pub(crate) const MAX_DRAFT_IMAGES: usize = astra_services::image_input::MAX_IMAGE_PARTS;

pub(crate) fn should_submit_image_only(
    key: crossterm::event::KeyEvent,
    composer_is_empty: bool,
    has_pending_images: bool,
    has_active_view: bool,
) -> bool {
    key.code == crossterm::event::KeyCode::Enter
        && key.modifiers.is_empty()
        && composer_is_empty
        && has_pending_images
        && !has_active_view
}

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
) -> bool {
    let selected_model = match current_offering_id {
        Some(offering_id) => catalog
            .iter()
            .find(|model| model.offering_id == offering_id),
        None => current_model.and_then(|name| catalog.iter().find(|model| model.name == name)),
    };
    selected_model.is_some_and(|model| model.supports_image_input)
}

pub(crate) async fn attach_clipboard_image(
    pending_parts: &mut Vec<Value>,
    current_model: Option<&str>,
    current_offering_id: Option<&str>,
    catalog: &[astra_services::ModelListItemResponse],
) -> Result<String, String> {
    let model_name = current_model.unwrap_or("default");
    let supports_images = model_supports_image_input(current_model, current_offering_id, catalog);
    if !supports_images {
        return Err(unsupported_image_model_message(model_name, catalog));
    }
    if pending_parts.len() >= MAX_DRAFT_IMAGES {
        return Err(format!(
            "A message can contain at most {MAX_DRAFT_IMAGES} images. Send or remove the current attachments first."
        ));
    }

    let image = crate::cli::clipboard::read_clipboard_image_async().await?;
    let label = image_label(pending_parts.len(), &image);
    pending_parts.push(image_part(&image));
    Ok(format!(
        "{label} attached · {} image(s) will be sent with your next message.",
        pending_parts.len()
    ))
}

pub(crate) fn apply_clipboard_image_read(
    state: &mut crate::cli::session::session_state::SessionState,
    draft_text: &str,
    event: crate::tui::event::ClipboardImageReadEvent,
) -> crate::tui::history_cell::system::SystemCell {
    if !event.is_current(
        state.session_id.as_deref(),
        state.session_attachment_epoch,
        draft_text,
        &state.pending_image_parts,
        state.clipboard_image_request_id.as_deref(),
    ) {
        return crate::tui::history_cell::system::SystemCell::info(
            "Clipboard image result discarded because the session or draft changed.",
        );
    }

    state.clipboard_image_request_id = None;
    match event.result {
        Ok((parts, message)) => {
            state.pending_image_parts = parts;
            crate::tui::history_cell::system::SystemCell::info(message)
        }
        Err(error) => crate::tui::history_cell::system::SystemCell::error(error),
    }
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
    fn offering_id_controls_default_and_effort_image_capability() {
        let catalog = vec![
            catalog_model("text-first", "offer-text", false),
            catalog_model("vision-second", "offer-vision", true),
        ];
        assert!(model_supports_image_input(
            Some("vision-second:max"),
            Some("offer-vision"),
            &catalog
        ));
        assert!(model_supports_image_input(
            Some("default"),
            Some("offer-vision"),
            &catalog
        ));
        assert!(!model_supports_image_input(None, None, &catalog));
    }

    #[test]
    fn image_only_enter_yields_to_an_active_picker() {
        let enter = crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::Enter,
            crossterm::event::KeyModifiers::NONE,
        );
        assert!(!should_submit_image_only(enter, true, true, true));
        assert!(should_submit_image_only(enter, true, true, false));
    }
}
