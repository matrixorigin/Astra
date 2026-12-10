use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::cli::clipboard::ClipboardImage;

pub(crate) const MAX_DRAFT_IMAGES: usize = 4;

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

pub(crate) async fn attach_clipboard_image(
    pending_parts: &mut Vec<Value>,
    current_model: Option<&str>,
    catalog: &[astra_services::ModelListItemResponse],
) -> Result<String, String> {
    let model_name = current_model.unwrap_or("default");
    let supports_images = match current_model {
        Some(name) => catalog
            .iter()
            .find(|model| model.name == name)
            .is_some_and(|model| model.supports_image_input),
        None => catalog
            .iter()
            .find(|model| model.is_active)
            .is_some_and(|model| model.supports_image_input),
    };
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
