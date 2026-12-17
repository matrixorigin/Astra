use astra_services::image_input::{
    MAX_IMAGE_PARTS, MAX_MESSAGE_IMAGE_BYTES, MESSAGE_IMAGE_LIMIT_NOTICE,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

use super::bottom_pane::BottomPane;
use super::bottom_pane::chat_composer::ComposerDraft;
use super::history_cell::system::SystemCell;
use crate::cli::clipboard::{ClipboardImage, read_clipboard_image_async, read_pasted_image_file};
use crate::cli::session::session_runtime::{self, AccessMiss, AdmittedAuth};
use crate::cli::session::session_state::is_initial_session_attachment;

pub(super) enum ImagePasteSource<'a> {
    Clipboard,
    File {
        path: PastedImagePath,
        text: &'a str,
    },
}

pub(super) fn report_busy_image_paste(widget: &mut super::chat_widget::ChatWidget) {
    // Rejecting a paste is a concurrent UI notice. A transcript boundary
    // would finalize the active answer and any tools still in flight.
    widget.commit_concurrent_system(SystemCell::info(
        "Paste the image after the current turn finishes.",
    ));
}

pub(super) struct PastedImagePath {
    path: PathBuf,
    shell_alternative: Option<PathBuf>,
}

impl PastedImagePath {
    async fn read(self) -> Result<ClipboardImage, String> {
        // Compare every distinct shell interpretation. Only infer a missing
        // literal from the escape conventions used by terminal path pastes.
        let path = if let Some(alternative) = self.shell_alternative {
            let literal = tokio::fs::symlink_metadata(&self.path).await;
            let decoded = tokio::fs::symlink_metadata(&alternative).await;
            match (literal, decoded) {
                (_, Err(e)) if e.kind() == std::io::ErrorKind::NotFound => self.path,
                (Err(e), Ok(_)) if e.kind() == std::io::ErrorKind::NotFound
                    && self.path.to_str().is_some_and(has_terminal_path_escapes) => alternative,
                _ => return Err("Ambiguous image path. Paste the exact path in single quotes or use a file:// URI.".into()),
            }
        } else {
            self.path
        };
        read_pasted_image_file(&path).await
    }
}

pub(super) fn composer_image_path(pane: &BottomPane, text: &str) -> Option<PastedImagePath> {
    if pane.has_active_view() || pane.composer.is_history_search_active() {
        return None;
    }
    let draft = pane.composer.expanded_raw_text();
    if super::slash_dispatch::parse_submission(&draft).is_command()
        || crate::cli::turn::turn_entry::shell_input_body(&draft).is_some()
    {
        return None;
    }
    pasted_image_path(text)
}

fn pasted_image_path(text: &str) -> Option<PastedImagePath> {
    let text = text.trim_matches(' ');
    // A shell lexer would silently discard an annotation after a space and '#'.
    // Never turn a paste containing commentary into an attachment.
    if text.contains(char::is_control) || has_path_comment(text) {
        return None;
    }
    let mut shell_alternative = None;
    let path = if let Some(uri) = text.strip_prefix("file://") {
        // Check the literal authority and path before URL normalization can
        // collapse file:////host/... into an ordinary local path.
        let (host, path) = uri.split_once('/')?;
        if !(host.is_empty() || host.eq_ignore_ascii_case("localhost"))
            || path.starts_with('/')
            || path.contains(['?', '#', '\\'])
            || path.contains(char::is_whitespace)
        {
            return None;
        }
        url::Url::parse(text).ok()?.to_file_path().ok()?
    } else if text.starts_with(['\'', '"']) {
        single_shell_path(text)?
    } else {
        // Other terminals send the literal filesystem path, spaces included.
        // Keep lists of paths and slash commands with arguments as text.
        let path = Path::new(text);
        if !path.is_absolute() {
            return None;
        }
        let mut words = text.split_ascii_whitespace();
        let first = words.next()?;
        if first != text
            && (crate::cli::command_registry::resolve_command_meta(first).is_some()
                || words.any(|word| {
                    let word = word.trim_start_matches(['\'', '"']);
                    word.starts_with('/') || word.starts_with("file://")
                }))
        {
            return None;
        }
        if text.starts_with('/') && text.contains(['\\', '\'', '"']) {
            shell_alternative = single_shell_path(text)
                .and_then(local_image_path)
                .filter(|decoded| decoded != path);
        }
        path.to_path_buf()
    };
    Some(PastedImagePath {
        path: local_image_path(path)?,
        shell_alternative,
    })
}

fn has_path_comment(text: &str) -> bool {
    if !text.contains(" #") {
        return false;
    }
    // Only a quoted paste opts into shell quoting. A quote in an ordinary
    // absolute path may just be part of a filename.
    if !text.starts_with(['\'', '"']) {
        return true;
    }
    let mut quote = None;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if quote != Some('\'') => {
                chars.next();
            }
            '\'' | '"' if quote.is_none() => quote = Some(c),
            _ if quote == Some(c) => quote = None,
            ' ' if quote.is_none() && chars.peek() == Some(&'#') => return true,
            _ => {}
        }
    }
    false
}

fn single_shell_path(text: &str) -> Option<PathBuf> {
    let [field]: [String; 1] = shell_words::split(text).ok()?.try_into().ok()?;
    Some(PathBuf::from(field))
}

fn has_terminal_path_escapes(text: &str) -> bool {
    let mut chars = text.chars();
    let mut escaped = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                // Terminals escape shell metacharacters, never arbitrary
                // letters. In particular, a literal "\b" is not an escape.
                if !chars.next().is_some_and(|next| {
                    matches!(
                        next,
                        ' ' | '\\'
                            | '\''
                            | '"'
                            | '$'
                            | '^'
                            | '!'
                            | '#'
                            | '`'
                            | '~'
                            | '&'
                            | ';'
                            | '|'
                            | '<'
                            | '>'
                            | '('
                            | ')'
                            | '{'
                            | '}'
                            | '['
                            | ']'
                            | '*'
                            | '?'
                    )
                }) {
                    return false;
                }
                escaped = true;
            }
            '\'' | '"' => return false,
            _ => {}
        }
    }
    escaped
}

fn local_image_path(path: PathBuf) -> Option<PathBuf> {
    let name = path.to_str()?;
    if !path.is_absolute() || name.starts_with("//") || name.contains(char::is_control) {
        return None;
    }
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    matches!(extension.as_str(), "png" | "jpg" | "jpeg" | "webp" | "gif").then_some(path)
}

pub(super) fn start_image_paste(
    source: ImagePasteSource<'_>,
    state: &crate::SessionState,
    pane: &mut BottomPane,
    api: &astra_thin_client::ThinClient,
    profile: Option<&str>,
    events: &tokio::sync::mpsc::Sender<ClipboardImageReadEvent>,
) -> Option<SystemCell> {
    if pane.has_parked_images() {
        return Some(SystemCell::info(
            "Another draft has images. Return to it before pasting more. If browsing history, press Down.",
        ));
    }
    let (path, pasted_text) = match source {
        ImagePasteSource::Clipboard => (None, None),
        ImagePasteSource::File { path, text } => (Some(path), Some(text)),
    };
    let Some((request_id, cancel)) = pane.composer.begin_image_read(pasted_text) else {
        return Some(SystemCell::info(
            "An image is still loading. Try again when the read finishes.",
        ));
    };
    let session_id = state.session_id.clone();
    let attachment_epoch = state.session_attachment_epoch;
    let image_usage = astra_services::image_input::message_image_usage(&pane.composer.images);
    let model_name = astra_core::model_override::normalize_model_override(state.model.as_deref())
        .map(str::to_owned);
    let offering_id = state
        .model
        .as_ref()
        .and_then(|model| model.offering_id())
        .map(str::to_owned);
    let cached_support = pane
        .loaded_model_catalog()
        .map(|catalog| check_image_support(model_name.as_deref(), offering_id.as_deref(), catalog));
    let auth = capture_image_catalog_auth(profile);
    let api = api.clone();
    let events = events.clone();
    tokio::spawn(cancel.run_until_cancelled_owned(async move {
        let read = async move {
            match path {
                None => read_clipboard_image_async().await,
                Some(path) => path.read().await,
            }
        };
        let result = prepare_pasted_image(
            image_usage,
            model_name.as_deref(),
            offering_id.as_deref(),
            cached_support,
            &api,
            auth.as_ref().map_err(|miss| *miss),
            read,
        )
        .await;
        let _ = events
            .send(ClipboardImageReadEvent {
                request_id,
                session_id,
                attachment_epoch,
                model_name,
                offering_id,
                result,
            })
            .await;
    }));
    None
}

#[derive(Debug)]
pub(crate) struct ClipboardImageReadEvent {
    pub(crate) request_id: uuid::Uuid,
    pub(crate) session_id: Option<String>,
    pub(crate) attachment_epoch: u64,
    pub(crate) model_name: Option<String>,
    pub(crate) offering_id: Option<String>,
    pub(crate) result: Result<(serde_json::Value, String), String>,
}

pub(super) fn journal_user_content(message: &Value) -> (String, usize) {
    let content = &message["content"];
    let image_count = match content.as_array() {
        Some(parts) => astra_services::image_input::image_parts(parts).count(),
        None => message["image_count"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0),
    };
    let text = astra_turn_core::prompt_facing::extract_text_content(message).unwrap_or_default();
    (text, image_count)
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

fn capture_image_catalog_auth(profile: Option<&str>) -> Result<AdmittedAuth, AccessMiss> {
    let owner = crate::cli::cli_config::cli_utils::try_presented_owner_auth_snapshot()?;
    if !owner.is_current() {
        return Err(AccessMiss::AccountChanged);
    }
    // /login can replace the native account after the workbench captured its
    // startup profile. The active native binding is the selected identity.
    let selected_profile = if owner.native_binding.is_some() {
        None
    } else {
        profile
    };
    session_runtime::capture_presented_auth(selected_profile, &owner).ok_or_else(|| {
        if !owner.is_current()
            || matches!((selected_profile, owner.profile_name.as_deref()), (Some(a), Some(b)) if a != b)
        {
            AccessMiss::AccountChanged
        } else {
            AccessMiss::NotLoggedIn
        }
    })
}

async fn prepare_pasted_image(
    (image_count, attached_bytes): (usize, usize),
    current_model: Option<&str>,
    offering_id: Option<&str>,
    cached_support: Option<Result<(), String>>,
    api: &astra_thin_client::ThinClient,
    auth: Result<&AdmittedAuth, AccessMiss>,
    read: impl Future<Output = Result<ClipboardImage, String>>,
) -> Result<(Value, String), String> {
    if image_count >= MAX_IMAGE_PARTS {
        return Err(format!(
            "A message can contain at most {MAX_IMAGE_PARTS} images. Send or remove the current attachments first."
        ));
    }
    let needs_catalog = cached_support.transpose()?.is_none();
    // Capture one immutable paste before waiting on the network. A later
    // copy or file change cannot substitute bytes after the read.
    let image = read.await?;
    if attached_bytes.saturating_add(image.bytes.len()) > MAX_MESSAGE_IMAGE_BYTES {
        return Err(MESSAGE_IMAGE_LIMIT_NOTICE.into());
    }
    if needs_catalog {
        let auth = auth.map_err(|miss| miss.user_warning().trim().to_owned())?;
        let catalog = tokio::time::timeout(
            astra_thin_client::MODEL_CATALOG_REQUEST_TIMEOUT,
            session_runtime::fetch_admitted_model_catalog(api, auth),
        )
        .await
        .map_err(|_| "Checking image support timed out. Try pasting again.")?
        .map_err(|error| match error {
            session_runtime::ModelCatalogError::Credential(miss) => {
                miss.user_warning().trim().to_owned()
            }
            error => format!("Could not check image support: {error}. Try pasting again."),
        })?;
        check_image_support(current_model, offering_id, &catalog)?;
    }
    Ok((image_part(&image), image_label(image_count, &image)))
}

pub(crate) fn bind_images(
    state: &mut crate::SessionState,
    submission_id: &str,
    draft: Option<ComposerDraft>,
) -> Option<String> {
    state.image_submission = None;
    let ComposerDraft {
        text,
        images: parts,
    } = draft?;
    state.image_submission = Some(crate::cli::session::session_state::ImageSubmission {
        submission_id: submission_id.to_owned(),
        parts,
    });
    Some(text)
}

pub(crate) fn apply_clipboard_image_read(
    state: &crate::SessionState,
    pane: &mut crate::tui::bottom_pane::BottomPane,
    event: ClipboardImageReadEvent,
    history: &[std::sync::Arc<dyn super::history_cell::HistoryCell>],
) -> Option<crate::tui::history_cell::system::SystemCell> {
    let (position, pasted_text) = pane.composer.finish_image_read(event.request_id)?;
    let same_attachment = event.session_id == state.session_id
        && event.attachment_epoch == state.session_attachment_epoch;
    // Work can assign the first session ID while this same draft is loading.
    if !same_attachment
        && !is_initial_session_attachment(
            event.session_id.as_deref(),
            event.attachment_epoch,
            state.session_id.as_deref(),
            state.session_attachment_epoch,
        )
    {
        return Some(SystemCell::info(
            "The session changed. Paste again to attach the image.",
        ));
    }
    if event.model_name.as_deref()
        != astra_core::model_override::normalize_model_override(state.model.as_deref())
        || event.offering_id.as_deref()
            != state.model.as_ref().and_then(|model| model.offering_id())
        || pane.has_active_view()
        || pane.composer.is_history_search_active()
    {
        if let Some(text) = pasted_text {
            pane.restore_image_paste(&text, position, history);
            return Some(SystemCell::info(
                "The model or view changed. Kept the paste as editable text.",
            ));
        }
        return Some(SystemCell::info(
            "The model or view changed. Paste again to attach the image.",
        ));
    }
    let (part, label) = match event.result {
        Ok(image) => image,
        Err(error) => {
            // Only the still-current composer can own this paste. Go straight
            // through text handling so a failed path cannot start another read.
            if let Some(text) = pasted_text {
                pane.restore_image_paste(&text, position, history);
                return Some(SystemCell::error(format!(
                    "{error} Kept the paste as editable text."
                )));
            }
            return Some(SystemCell::error(error));
        }
    };
    pane.attach_image(part);
    Some(SystemCell::info(format!(
        "{label} attached. Press Ctrl+X to remove images."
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
    pane.restore_separate_draft(ComposerDraft {
        text,
        images: submission.parts,
    });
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

    #[cfg(unix)]
    #[test]
    fn pasted_image_path_allows_quoted_hashes_but_preserves_comments() {
        for text in ["'/tmp/photo #1.png'", r#""/tmp/photo #1.png""#] {
            assert_eq!(
                pasted_image_path(text).unwrap().path,
                Path::new("/tmp/photo #1.png")
            );
        }
        assert!(pasted_image_path("'/tmp/photo #1.png' # note.png").is_none());
    }

    #[test]
    fn pasted_image_path_accepts_only_a_single_absolute_image_path() {
        let expected = Path::new("/tmp/saved image.PNG");
        for text in [
            "'/tmp/saved image.PNG' ",
            "/tmp/saved image.PNG",
            "file:///tmp/saved%20image.PNG",
            "file://localhost/tmp/saved%20image.PNG",
        ] {
            assert_eq!(pasted_image_path(text).unwrap().path, expected);
        }
        for text in [
            "Explain /tmp/screenshot.png",
            "/model example.png",
            "/tmp/screenshot.png # explain",
            "'/tmp/screenshot.png' # explain",
            r"/tmp/saved\ image.PNG # explain",
            "/tmp/screenshot.png # compare.png",
            "/tmp/first.png '/tmp/second.png'",
            "file:///tmp/first.png file:///tmp/second.png",
            "file://remote/tmp/a.png",
            "file:////remote/tmp/a.png",
            "file:///%2Fremote/tmp/a.png",
            "file://localhost//remote/tmp/a.png",
            "file:///tmp/a.png?download",
            "file:///tmp/a.png#fragment",
            "file:///tmp/a%0Aname.png",
            "/tmp/first.png /tmp/second.png",
            "/tmp/first.png\n/tmp/second.png",
            "screenshot.png",
            "/tmp/notes.txt",
            "https://example.com/screenshot.png",
        ] {
            assert!(pasted_image_path(text).is_none(), "{text}");
        }
    }

    fn test_pane() -> crate::tui::bottom_pane::BottomPane {
        let mut pane = crate::tui::bottom_pane::BottomPane::new();
        pane.composer = crate::tui::bottom_pane::chat_composer::ChatComposer::new_ephemeral();
        pane
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_paste_requires_a_choice_when_literal_and_shell_paths_both_exist() {
        let workspace = tempfile::tempdir().unwrap();
        let escaped = workspace.path().join(r"saved\ image.png");
        let decoded = workspace.path().join("saved image.png");
        let png = image().bytes;
        let gif = STANDARD
            .decode("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7")
            .unwrap();
        tokio::fs::write(&escaped, &gif).await.unwrap();
        tokio::fs::write(&decoded, &png).await.unwrap();

        let paste = || pasted_image_path(escaped.to_str().unwrap()).unwrap();
        assert!(paste().read().await.is_err());
        for (path, bytes) in [(&escaped, &gif), (&decoded, &png)] {
            let quoted = format!("'{}'", path.display());
            assert_eq!(
                &pasted_image_path(&quoted)
                    .unwrap()
                    .read()
                    .await
                    .unwrap()
                    .bytes,
                bytes
            );
        }
        tokio::fs::remove_file(&decoded).await.unwrap();
        assert_eq!(paste().read().await.unwrap().bytes, gif);
        tokio::fs::write(&decoded, &png).await.unwrap();
        tokio::fs::remove_file(&escaped).await.unwrap();
        assert_eq!(paste().read().await.unwrap().bytes, png);

        let decoded_unescaped_letter = workspace.path().join("ab.png");
        tokio::fs::write(decoded_unescaped_letter, &png)
            .await
            .unwrap();
        let literal = workspace.path().join(r"a\b.png");
        let suspicious_paste = pasted_image_path(literal.to_str().unwrap()).unwrap();
        assert!(suspicious_paste.read().await.is_err());
    }

    #[test]
    fn busy_image_paste_keeps_the_running_tool_live() {
        use crate::tui::chat_widget::{AppEvent, ChatWidget, WireEvent};

        let mut widget = ChatWidget::new("paste");
        widget.handle_event(AppEvent::wire(WireEvent::ToolStarted {
            name: "read_file".into(),
            description: "Reading".into(),
            tool_use_id: "read-1".into(),
            parent_tool_use_id: None,
        }));
        assert!(widget.has_live_tool_projection());
        report_busy_image_paste(&mut widget);
        assert!(widget.has_live_tool_projection());
    }

    #[test]
    fn a_second_image_paste_reports_the_pending_read_without_replacing_it() {
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        let (pending, cancel) = pane.composer.begin_image_read(None).unwrap();
        let api = astra_thin_client::ThinClient::new("http://127.0.0.1:1", None).unwrap();
        let (events, mut received) = tokio::sync::mpsc::channel(1);
        let notice = start_image_paste(
            ImagePasteSource::Clipboard,
            &state,
            &mut pane,
            &api,
            None,
            &events,
        )
        .expect("the blocked paste must be visible");
        assert_eq!(
            notice.message(),
            "An image is still loading. Try again when the read finishes."
        );
        assert!(received.try_recv().is_err());
        assert!(!cancel.is_cancelled());
        assert!(pane.composer.finish_image_read(pending).is_some());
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
        let (part, _) = prepare_pasted_image(
            (0, 0),
            Some("vision"),
            Some("offer-1"),
            None,
            &api,
            Ok(&auth),
            async {
                assert!(server.received_requests().await.unwrap().is_empty());
                Ok(image())
            },
        )
        .await
        .unwrap();
        assert_eq!(part, image_part(&image()));
    }

    #[cfg(unix)]
    #[serial_test::serial]
    #[tokio::test]
    async fn image_paste_checks_catalog_with_the_current_native_login() {
        use crate::cli::{cli_config::cli_utils, native_auth};
        use fs2::FileExt;
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{header, method, path},
        };

        let _credentials = crate::tests::isolate_credentials();
        let server = MockServer::start().await;
        let api = astra_thin_client::ThinClient::new(&server.uri(), None).unwrap();
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(header("authorization", "Bearer test-access-a"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "items": [catalog_model("vision", "offer-1", true)],
                "next_cursor": null, "total": 1, "limit": 50, "catalog_revision": "r1"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let root = tempfile::tempdir().unwrap();
        let store =
            astra_credentials::native::NativeStore::with_directory(root.path().join("auth"));
        let mut session = native_auth::test_session();
        session.environment.astra_url = server.uri();
        let (session, _) = store.publish(session).unwrap();
        let binding = native_auth::binding_for_test(store.clone(), session.clone());
        let _active = native_auth::install_active_for_test(binding.clone());
        let _identity = cli_utils::install_cli_profile_identity_for_test(
            &binding.profile_name(),
            Some(&session.astra_user_id),
        )
        .unwrap();
        let mut state = crate::SessionState::default();
        state.model = Some("vision".into());
        let path = root.path().join("fixture.png");
        tokio::fs::write(&path, &image().bytes).await.unwrap();
        let text = path.to_str().unwrap();
        let mut pane = test_pane();
        let (events, mut received) = tokio::sync::mpsc::channel(1);
        // /login can select a native identity after the workbench starts.
        let paste = |pane: &mut BottomPane| {
            assert!(
                start_image_paste(
                    ImagePasteSource::File {
                        path: pasted_image_path(text).unwrap(),
                        text
                    },
                    &state,
                    pane,
                    &api,
                    Some("prior-profile"),
                    &events,
                )
                .is_none()
            );
        };
        paste(&mut pane);
        let attachment = tokio::time::timeout(std::time::Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(attachment.result.is_ok(), "{:?}", attachment.result);
        let notice = apply_clipboard_image_read(&state, &mut pane, attachment, &[]).unwrap();
        assert!(
            notice.message().contains("attached."),
            "{}",
            notice.message()
        );
        assert!(pane.composer.has_visible_images());

        let lock = std::fs::File::open(store.directory().join("auth.lock")).unwrap();
        FileExt::lock_exclusive(&lock).unwrap();
        let mut pane = test_pane();
        paste(&mut pane);
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), received.recv())
            .await
            .unwrap()
            .unwrap()
            .result
            .unwrap_err();
        assert!(error.contains("temporarily busy"), "{error}");
        assert!(!error.contains("/login"), "{error}");
        drop(lock);
        server.verify().await;
    }

    #[test]
    fn browsing_history_keeps_the_suspended_draft_and_its_images_together() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        pane.composer.set_text("earlier history");
        pane.handle_key(key(KeyCode::Enter));
        pane.composer.set_text("describe ");
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        let original = pane.composer.text();
        pane.handle_key(key(KeyCode::Up));
        assert_eq!(pane.composer.text(), "earlier history");
        assert!(pane.has_parked_images());
        for code in [KeyCode::Down, KeyCode::Esc, KeyCode::Enter] {
            let action = pane.handle_key(key(code));
            if code == KeyCode::Enter {
                assert!(
                    matches!(action, crate::tui::bottom_pane::BottomPaneAction::SubmitInput(text) if text == "earlier history")
                );
            }
            assert_eq!(pane.composer.text(), original, "{code:?}");
            assert!(pane.composer.has_visible_images());
            for submit in [
                key(KeyCode::Enter),
                KeyEvent::new(KeyCode::Enter, KeyModifiers::CONTROL),
                KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
            ] {
                assert!(
                    matches!(pane.handle_key(submit), crate::tui::bottom_pane::BottomPaneAction::SubmitImage(text) if text == original)
                );
                assert_eq!(pane.composer.text(), original);
            }
            assert_eq!(pane.composer.images, [image_part(&image())]);
            pane.handle_key(key(KeyCode::Up));
        }
    }

    #[test]
    fn image_on_a_recalled_message_survives_navigation_and_preserves_prior_work() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.composer.set_text("previous");
        pane.handle_key(key(KeyCode::Enter));
        pane.composer.set_text("unfinished");
        pane.handle_key(key(KeyCode::Up));
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        pane.handle_key(key(KeyCode::Down));
        assert_eq!(pane.composer.text(), "previous");
        assert!(pane.composer.has_visible_images());
        pane.handle_paste(" edited");
        pane.handle_key(key(KeyCode::Up));
        assert_eq!(pane.composer.text(), "previous");
        assert!(!pane.composer.has_visible_images());
        pane.handle_key(key(KeyCode::Down));
        let BottomPaneAction::SubmitImage(text) = pane.handle_key(key(KeyCode::Enter)) else {
            panic!("attachment lost")
        };
        assert_eq!(text, "previous edited");
        bind_images(
            &mut state,
            "foreground",
            Some(pane.composer.take_image_submission(text)),
        )
        .unwrap();
        assert_eq!(state.image_parts_for_turn(), &[image_part(&image())]);
        pane.pre_draw_tick(std::time::Instant::now());
        assert_eq!(pane.composer.text(), "unfinished");
        assert!(!pane.composer.has_visible_images());
    }

    #[test]
    fn image_edits_never_put_attachment_metadata_in_text_or_the_kill_buffer() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let ctrl = |c| KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL);
        let mut pane = test_pane();
        pane.composer.set_text("describe this");
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&crate::SessionState::default(), &mut pane, event, &[]);
        for cut in ['u', 'w'] {
            pane.handle_key(ctrl(cut));
            assert!(pane.composer.has_visible_images());
            pane.handle_key(ctrl('y'));
            assert_eq!(pane.composer.text(), "describe this");
        }
        pane.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        pane.handle_paste("!");
        assert!(
            matches!(pane.handle_key(ctrl('q')), BottomPaneAction::SubmitImage(text) if text == "describe thi!s")
        );
        pane.handle_key(ctrl('x'));
        assert!(
            matches!(pane.handle_key(ctrl('q')), BottomPaneAction::QueueFollowUp(text) if text == "describe thi!s")
        );
    }

    #[test]
    fn pending_image_blocks_slash_submission_until_the_read_is_cancelled() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut pane = test_pane();
        pane.set_slash_items(vec![crate::tui::slash_menu::SlashItem::simple(
            "/help", "help",
        )]);
        pane.replace_composer_text("/help");
        assert!(pane.slash_menu_is_open());
        let (_, cancel) = pane.composer.begin_image_read(None).unwrap();
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        for key in [
            enter,
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
        ] {
            assert!(matches!(pane.handle_key(key), BottomPaneAction::Consumed));
            assert_eq!(pane.composer.text(), "/help");
            assert!(!cancel.is_cancelled());
        }
        pane.handle_key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::CONTROL));
        assert!(cancel.is_cancelled());
        assert!(
            matches!(pane.handle_key(enter), BottomPaneAction::SubmitInput(text) if text == "/help")
        );
    }

    #[test]
    fn image_draft_leaves_approval_shortcuts_and_replacement_edits_intact() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

        let state = crate::SessionState::default();
        let mut pane = test_pane();
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        let (tx, _rx) = tokio::sync::oneshot::channel();
        pane.enqueue_approval(
            "bash".into(),
            "Need approval".into(),
            None,
            "testing".into(),
            Value::Null,
            tx,
        );
        assert!(matches!(
            pane.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::CONTROL)),
            BottomPaneAction::ApprovalResolved { .. }
        ));
        assert!(pane.composer.has_visible_images());
        pane.replace_composer_text("replacement");
        assert!(pane.composer.has_visible_images());
        assert_eq!(pane.composer.text(), "replacement");
    }

    #[test]
    fn history_search_restores_a_parked_image_separately_from_edited_text() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        pane.composer.set_text("previous prompt");
        pane.handle_key(key(KeyCode::Enter));
        pane.composer.set_text("describe ");
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        let original = pane.composer.text();
        pane.handle_key(key(KeyCode::Up));
        pane.handle_paste(" with edits");
        pane.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL));
        pane.handle_paste("previous");
        pane.handle_key(key(KeyCode::Enter));
        assert_eq!(pane.composer.text(), "previous prompt");
        pane.handle_key(key(KeyCode::Enter));
        assert_eq!(pane.composer.text(), "previous prompt with edits");
        assert!(!pane.composer.has_visible_images());
        pane.handle_key(key(KeyCode::Esc));
        assert_eq!(pane.composer.text(), original);
        assert!(pane.composer.has_visible_images());
    }

    #[tokio::test]
    async fn replacing_a_draft_cancels_its_reader_and_a_new_paste_can_start() {
        let mut pane = test_pane();
        let (_, cancel) = pane.composer.begin_image_read(None).unwrap();
        let read = tokio::spawn(cancel.run_until_cancelled_owned(std::future::pending::<()>()));
        pane.composer.clear_draft();
        let (_, next) = pane.composer.begin_image_read(None).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), read)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(!next.is_cancelled());
        pane.composer.set_text("new draft");
        assert!(next.is_cancelled());
    }

    #[test]
    fn only_first_binding_keeps_images_from_an_unbound_draft() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        for restore in [false, true] {
            let mut state = crate::SessionState::default();
            let mut pane = test_pane();
            pane.set_session_attachment(None, state.session_attachment_epoch);
            let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
            pane.composer.set_text("/resume");
            pane.handle_key(key(KeyCode::Enter));
            pane.composer.set_text("unfinished");
            let event = read_event(&mut pane);
            let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
            assert!(pane.composer.has_visible_images());
            pane.handle_key(key(KeyCode::Up));
            assert!(pane.has_parked_images());
            if restore {
                state.reset_for_session_restore();
            }
            state.set_session_id("bound");
            pane.set_session_attachment(
                state.session_id.as_deref(),
                state.session_attachment_epoch,
            );
            pane.handle_key(key(KeyCode::Down));
            assert_eq!(pane.composer.text(), "unfinished");
            assert_eq!(pane.composer.has_visible_images(), !restore);
            assert!(!pane.has_parked_images());
        }
    }

    #[test]
    fn changing_session_discards_the_parked_image() {
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.set_session_attachment(Some("first"), 1);
        let event = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        pane.start_composer_draft("other text");
        pane.set_session_attachment(Some("second"), 2);
        pane.composer.clear_draft();
        pane.pre_draw_tick(std::time::Instant::now());
        assert!(pane.composer.is_empty());
        assert!(pane.composer.images.is_empty());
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
        read_event_for(pane, None)
    }

    fn read_event_for(pane: &mut BottomPane, pasted_text: Option<&str>) -> ClipboardImageReadEvent {
        ClipboardImageReadEvent {
            request_id: pane.composer.begin_image_read(pasted_text).unwrap().0,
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
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let crate::tui::bottom_pane::BottomPaneAction::SubmitImage(draft) =
            pane.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
        else {
            panic!("image-only submission")
        };
        assert!(draft.is_empty());
        assert!(bind_images(&mut state, "background", None).is_none());
        assert!(state.image_parts_for_turn().is_empty());
        let original = bind_images(
            &mut state,
            "first",
            Some(pane.composer.take_image_submission(draft.clone())),
        )
        .unwrap();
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
            original.clone()
        ));
        assert!(restore_unstarted_image_draft(
            &mut state, &mut pane, "first", original
        ));
        assert_eq!(pane.composer.text(), draft);
        bind_images(
            &mut state,
            "retry",
            Some(pane.composer.take_image_submission(draft)),
        )
        .unwrap();
        assert_eq!(state.image_parts_for_turn(), parts);
    }

    #[test]
    fn pending_paste_allows_edits_and_holds_both_submit_actions_until_attached() {
        use crate::tui::bottom_pane::BottomPaneAction;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.composer.set_text("Describe");
        let event = read_event(&mut pane);
        assert!(pane.composer.begin_image_read(None).is_none());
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
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        let BottomPaneAction::SubmitImage(text) =
            pane.handle_key_at(enter, std::time::Instant::now())
        else {
            panic!("completed paste must unblock submission");
        };
        assert_eq!(text, "Describe this");
        assert_eq!(pane.composer.images.len(), 1);
        let sent = pane.composer.take_image_submission(text);
        assert_eq!(sent.images, [image_part(&image())]);
        pane.handle_key_at(
            KeyEvent::new(KeyCode::Up, KeyModifiers::NONE),
            std::time::Instant::now(),
        );
        assert_eq!(pane.composer.text(), "Describe this");
    }

    #[test]
    fn removing_images_while_pasting_does_not_reattach_images() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.composer.set_text("keep this text");
        let first = read_event(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, first, &[]);
        let second = read_event(&mut pane);
        pane.handle_key_at(
            KeyEvent::new(KeyCode::Char('x'), KeyModifiers::CONTROL),
            std::time::Instant::now(),
        );
        assert_eq!(pane.composer.text(), "keep this text");
        assert!(pane.composer.images.is_empty());
        assert!(!pane.composer.image_read_pending());
        let _ = apply_clipboard_image_read(&state, &mut pane, second, &[]);
        assert!(pane.composer.images.is_empty());
        assert!(!pane.composer.image_read_pending());
    }

    #[test]
    fn failed_file_paste_precedes_later_text_and_preserves_the_cursor() {
        let mut pane = test_pane();
        pane.composer.set_text("A");
        let event = ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(&mut pane, Some("/tmp/a.png"))
        };
        pane.handle_paste("B");
        let _ = apply_clipboard_image_read(&crate::SessionState::default(), &mut pane, event, &[]);
        pane.handle_paste("C");
        assert_eq!(pane.composer.text(), "A/tmp/a.pngBC");
    }

    #[test]
    fn failed_file_paste_keeps_its_place_during_edits() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut pane = test_pane();
        pane.composer.set_text("原文");
        let event = ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(&mut pane, Some("/tmp/a.png compare b.png"))
        };
        pane.handle_paste("后续");
        pane.handle_key(KeyEvent::new(KeyCode::Home, KeyModifiers::NONE));
        pane.handle_paste("前缀:");
        pane.handle_key(KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE));
        let _ = apply_clipboard_image_read(&crate::SessionState::default(), &mut pane, event, &[]);
        assert_eq!(pane.composer.text(), "前缀原文/tmp/a.png compare b.png后续");
        assert_eq!(pane.composer.cursor_byte(), "前缀".len());
    }

    #[test]
    fn pending_file_paste_survives_reverse_history_search() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut pane = test_pane();
        pane.composer.set_text("draft: ");
        let event = ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(&mut pane, Some("/tmp/missing.png"))
        };
        pane.handle_paste(" later");
        pane.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL));
        assert!(pane.composer.is_history_search_active());
        let _ = apply_clipboard_image_read(&crate::SessionState::default(), &mut pane, event, &[]);
        assert!(pane.composer.is_history_search_active());
        pane.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(pane.composer.text(), "draft: /tmp/missing.png later");
    }

    #[test]
    fn pending_file_paste_survives_history_navigation() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut pane = test_pane();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        pane.composer.set_text("earlier message");
        pane.handle_key(key(KeyCode::Enter));
        pane.composer.set_text("draft: ");
        let event = ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(&mut pane, Some("/tmp/missing.png compare b.png"))
        };
        pane.handle_paste(" later");
        pane.handle_key(key(KeyCode::Up));
        assert_eq!(pane.composer.text(), "earlier message");
        pane.handle_key(key(KeyCode::Down));
        assert_eq!(
            pane.composer.text(),
            "draft: /tmp/missing.png compare b.png later"
        );
        let _ = apply_clipboard_image_read(&crate::SessionState::default(), &mut pane, event, &[]);
        assert_eq!(
            pane.composer.text(),
            "draft: /tmp/missing.png compare b.png later"
        );
        assert!(!pane.composer.has_visible_images());
    }

    #[test]
    fn pending_file_paste_survives_first_work_session_binding() {
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        pane.set_session_attachment(None, state.session_attachment_epoch);
        pane.composer.set_text("draft: ");
        let event = ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(
                &mut pane,
                Some("/tmp/missing.png is a diagram; compare expected.png"),
            )
        };
        pane.handle_paste(" later");

        state.set_session_id("work-session");
        pane.set_session_attachment(state.session_id.as_deref(), state.session_attachment_epoch);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        assert_eq!(
            pane.composer.text(),
            "draft: /tmp/missing.png is a diagram; compare expected.png later"
        );
    }

    #[test]
    fn pending_read_only_attaches_to_the_first_binding_of_its_draft() {
        for restore in [false, true] {
            let mut state = crate::SessionState::default();
            let mut pane = test_pane();
            pane.set_session_attachment(None, state.session_attachment_epoch);
            let event = read_event_for(&mut pane, Some("/tmp/image.png"));
            if restore {
                state.reset_for_session_restore();
            }
            state.set_session_id("bound");
            pane.set_session_attachment(
                state.session_id.as_deref(),
                state.session_attachment_epoch,
            );

            let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
            assert_eq!(pane.composer.has_visible_images(), !restore);
            assert!(pane.composer.text().is_empty());
        }
    }

    #[test]
    fn failed_file_paste_belongs_only_to_the_original_draft() {
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let failed = |pane: &mut BottomPane| ClipboardImageReadEvent {
            result: Err("Invalid image".into()),
            ..read_event_for(pane, Some("  '/tmp/not an image.png'  "))
        };
        pane.composer.set_text("原文");
        let event = failed(&mut pane);
        let _ = apply_clipboard_image_read(&state, &mut pane, event, &[]);
        assert_eq!(pane.composer.text(), "原文  '/tmp/not an image.png'  ");
        let cancelled = failed(&mut pane);
        pane.composer.set_text("fresh");
        let _ = apply_clipboard_image_read(&state, &mut pane, cancelled, &[]);
        assert_eq!(pane.composer.text(), "fresh");
        let stale = failed(&mut pane);
        state.reset_for_new_session();
        let _ = apply_clipboard_image_read(&state, &mut pane, stale, &[]);
        assert_eq!(pane.composer.text(), "fresh");
        assert!(pane.composer.images.is_empty());
    }

    #[test]
    fn stale_read_cannot_attach_or_consume_a_newer_paste() {
        let mut state = crate::SessionState::default();
        let mut pane = test_pane();
        let stale = read_event(&mut pane);
        pane.composer.set_text("new draft");
        let current = read_event(&mut pane);
        assert!(apply_clipboard_image_read(&state, &mut pane, stale, &[]).is_none());
        assert!(pane.composer.image_read_pending());
        assert_eq!(pane.composer.text(), "new draft");
        state.model = Some("different".into());
        let _ = apply_clipboard_image_read(&state, &mut pane, current, &[]);
        assert!(!pane.composer.image_read_pending());
        state.model = None;
        let old_session = read_event(&mut pane);
        state.reset_for_new_session();
        let _ = apply_clipboard_image_read(&state, &mut pane, old_session, &[]);
        assert!(pane.composer.images.is_empty());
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
