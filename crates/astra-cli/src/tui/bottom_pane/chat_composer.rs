use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use nucleo_matcher::{Matcher, Utf32Str};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Style},
    text::{Line, Span},
    widgets::Widget,
};
use std::cell::Cell;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::tui::history_cell::{HistoryCell, user::UserCell};

use super::textarea::{TextArea, TextAreaAction};
use crate::tui::file_writer::TuiFileWriter;

/// Cap on the on-disk history so `~/.astra/history` doesn't grow
/// unbounded. The oldest entries are dropped when the file is
/// rewritten after an append crosses this threshold.
const HISTORY_MAX_ENTRIES: usize = 500;
const HISTORY_SEARCH_MAX_TRANSCRIPT_CELLS: usize = 4096;
const HISTORY_SUGGESTION_SCAN_BYTES: usize = 256 * 1024;
const HISTORY_FUZZY_QUERY_BYTES: usize = 128;
const HISTORY_SUGGESTION_ROWS: u16 = 4;
const HISTORY_SUGGESTION_LIMIT: usize = 8;

/// Duration the `·` prefix glows after the user submits a message.
/// Short enough to feel instantaneous, long enough to be noticed at a
/// glance even when the next frame arrives quickly.
const SUBMIT_FLASH_DURATION: Duration = Duration::from_millis(180);

#[derive(Debug)]
struct HistorySearch {
    // Inline suggestions use the main editor as their query.
    query: Option<TextArea>,
    entries: Vec<HistoryEntry>,
    match_index: Option<usize>,
    /// Indices and fingerprints of earlier matches for the current Ctrl+R query.
    previous_matches: Vec<(usize, u64)>,
    /// Whether each candidate showed some of its text in the last frame.
    painted: Cell<[bool; HISTORY_SUGGESTION_LIMIT]>,
}

#[derive(Clone, Debug)]
enum HistoryEntry {
    Session(Arc<dyn HistoryCell>),
    Local(usize),
}

/// A suspended draft owns its attachments. Only text enters the editor or history.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ComposerDraft {
    pub(crate) text: String,
    pub(crate) images: Vec<serde_json::Value>,
}

impl ComposerDraft {
    fn is_empty(&self) -> bool {
        self.text.is_empty() && self.images.is_empty()
    }
}

#[derive(Debug)]
struct PendingImageRead {
    id: uuid::Uuid,
    _cancel: tokio_util::sync::DropGuard,
    pasted_text: Option<String>,
}

#[derive(Debug)]
pub(crate) struct ChatComposer {
    textarea: TextArea,
    history: Vec<String>,
    history_entry: Option<HistoryEntry>,
    history_search: Option<HistorySearch>,
    draft: Option<ComposerDraft>,
    /// The outer layout can yield the decorative frame to live content on
    /// short terminals without changing the editing model.
    frame_allowed: bool,
    /// Width available to text after the frame and prompt are drawn.
    rendered_text_width: Cell<u16>,
    /// Pasted blobs hidden behind short `[Pasted #N · M lines]`
    /// placeholders inside the textarea. On submit, placeholders are
    /// expanded back to the original text. Keeps the composer visually
    /// compact when users paste files, logs, or stack traces.
    pasted_blobs: Vec<(String, String)>,
    paste_counter: u32,
    /// Wall-clock instant of the most recent submit. When within
    /// `SUBMIT_FLASH_DURATION`, the `·` prefix renders in an accent
    /// color so the user gets instant visual feedback that the message
    /// was accepted.
    last_submit_at: Option<Instant>,
    /// The draft owns the original file paste even if the read task is cancelled.
    pending_image_read: Option<PendingImageRead>,
    pub(crate) images: Vec<serde_json::Value>,
    /// On-disk history file. `None` when the home dir is undetermined
    /// (keeps the struct usable in tests without touching the FS).
    history_path: Option<PathBuf>,
    file_writer: Option<TuiFileWriter>,
}

/// Multi-line pastes above this threshold are swapped for a placeholder.
/// Single-line pastes are inserted literally regardless of length — users
/// expect URLs and one-liners to appear verbatim.
const PASTE_INLINE_MAX_CHARS: usize = 800;
const PASTE_INLINE_MAX_LINES: usize = 2;
// Two edges, a two-cell prompt and room for one full-width character.
const MIN_FRAME_WIDTH: u16 = 6;
const COMPOSER_PLACEHOLDER: &str = "Message Astra · / for commands";

impl ChatComposer {
    pub fn new() -> Self {
        let (history, hist_path) = load_history();
        Self::build(history, hist_path)
    }

    /// In-memory-only composer for unit tests that shouldn't touch
    /// `~/.astra/history`. Avoids cross-test contamination when the
    /// suite runs in parallel with real users' history files.
    #[cfg(test)]
    pub(crate) fn new_ephemeral() -> Self {
        Self::build(Vec::new(), None)
    }

    fn build(history: Vec<String>, history_path: Option<PathBuf>) -> Self {
        Self {
            textarea: TextArea::new(),
            history,
            history_entry: None,
            history_search: None,
            draft: None,
            frame_allowed: true,
            // Before the first render, only explicit newlines split rows.
            rendered_text_width: Cell::new(u16::MAX),
            pasted_blobs: Vec::new(),
            paste_counter: 0,
            last_submit_at: None,
            pending_image_read: None,
            images: Vec::new(),
            history_path,
            file_writer: None,
        }
    }

    pub(crate) fn set_file_writer(&mut self, writer: TuiFileWriter) {
        self.file_writer = Some(writer);
    }

    /// True while the submit-flash animation should paint the prefix in
    /// the accent color. Callers (tests + render) should treat this as
    /// a monotonically-decaying flag based on wall clock.
    pub fn is_flashing(&self) -> bool {
        self.is_flashing_at(Instant::now())
    }

    fn is_flashing_at(&self, now: Instant) -> bool {
        match self.last_submit_at {
            Some(t) => now.duration_since(t) < SUBMIT_FLASH_DURATION,
            None => false,
        }
    }

    pub(super) fn draft_text(&self) -> &str {
        self.textarea.text()
    }

    pub fn text(&self) -> String {
        self.textarea.text().to_string()
    }

    /// Command-aware input with presentation-only paste placeholders expanded.
    /// Reading it never consumes pending paste or editing/history state.
    pub(crate) fn expanded_raw_text(&self) -> std::borrow::Cow<'_, str> {
        self.expand_pastes(self.textarea.text())
    }

    pub fn is_empty(&self) -> bool {
        !self.is_history_search_active()
            && self.textarea.is_empty()
            && !self.paste_burst_active()
            && !self.image_read_pending()
            && !self.has_visible_images()
    }

    pub(crate) fn paste_burst_active(&self) -> bool {
        self.active_input().paste_burst_active()
    }

    pub(super) fn was_buffering_at(&self, received_at: Instant) -> bool {
        self.active_input().was_buffering_at(received_at)
    }

    fn active_input(&self) -> &TextArea {
        self.history_search
            .as_ref()
            .and_then(|search| search.query.as_ref())
            .unwrap_or(&self.textarea)
    }

    fn active_input_mut(&mut self) -> &mut TextArea {
        self.history_search
            .as_mut()
            .and_then(|search| search.query.as_mut())
            .unwrap_or(&mut self.textarea)
    }

    /// True when the user is browsing history (Up/Down navigation).
    /// Callers use this to suppress popup menus that would capture
    /// arrow keys and block further history traversal.
    pub fn is_browsing_history(&self) -> bool {
        self.draft.is_some() || self.is_history_search_active()
    }

    pub fn is_history_search_active(&self) -> bool {
        self.history_search
            .as_ref()
            .is_some_and(|search| search.query.is_some())
    }

    pub(crate) fn has_visible_images(&self) -> bool {
        !self.images.is_empty()
    }

    pub(super) fn suspended_images(&self) -> bool {
        self.draft
            .as_ref()
            .is_some_and(|draft| !draft.images.is_empty())
    }

    pub(super) fn discard_images(&mut self) {
        self.pending_image_read = None;
        self.images.clear();
        if let Some(draft) = &mut self.draft {
            draft.images.clear();
        }
    }

    /// Attaching to a recalled message makes it a new, editable draft.
    /// Preserve any previous draft independently of the history cursor.
    pub(super) fn attach_image(&mut self, part: serde_json::Value) -> Option<ComposerDraft> {
        self.history_search = None;
        self.history_entry = None;
        self.images.push(part);
        self.take_suspended_draft()
    }

    fn take_suspended_draft(&mut self) -> Option<ComposerDraft> {
        let mut draft = self.draft.take().filter(|draft| !draft.is_empty())?;
        if let std::borrow::Cow::Owned(text) = self.expand_pastes(&draft.text) {
            draft.text = text;
        }
        Some(draft)
    }

    pub(crate) fn begin_image_read(
        &mut self,
        pasted_text: Option<&str>,
    ) -> Option<(uuid::Uuid, tokio_util::sync::CancellationToken)> {
        if self.pending_image_read.is_some() {
            return None;
        }
        let id = uuid::Uuid::now_v7();
        let cancel = tokio_util::sync::CancellationToken::new();
        self.dismiss_history_suggestions();
        self.textarea.mark_paste_position();
        self.pending_image_read = Some(PendingImageRead {
            id,
            _cancel: cancel.clone().drop_guard(),
            pasted_text: pasted_text.map(str::to_owned),
        });
        Some((id, cancel))
    }

    pub(crate) fn finish_image_read(&mut self, id: uuid::Uuid) -> Option<(usize, Option<String>)> {
        let pending = self
            .pending_image_read
            .take_if(|pending| pending.id == id)?;
        Some((self.textarea.take_paste_position()?, pending.pasted_text))
    }

    /// Cancel attachment conversion and put the original paste back into its draft.
    fn cancel_image_read_preserving_text(&mut self) -> bool {
        let Some(pending) = self.pending_image_read.take() else {
            return false;
        };
        if let (Some(position), Some(text)) =
            (self.textarea.take_paste_position(), pending.pasted_text)
        {
            self.insert_paste(&text, Some(position));
            return true;
        }
        false
    }

    pub(crate) fn image_read_pending(&self) -> bool {
        self.pending_image_read.is_some()
    }

    pub fn clear_and_submit(&mut self) -> String {
        let expanded = self.expanded_raw_text().into_owned();
        // Submission is a semantic boundary, not just a key event. Keep
        // whitespace-only drafts out of the event loop and preserve them so
        // an accidental Enter cannot erase what the user typed.
        if expanded.trim().is_empty() {
            return String::new();
        }
        self.finish_submission(&expanded);
        expanded
    }

    /// Record the command actually selected, rather than its possibly ambiguous draft.
    pub(super) fn submit_completion_at(&mut self, entry: &str, now: Instant) {
        self.cancel_history_search_at(now);
        self.textarea.cancel_pending_paste_at(now);
        self.finish_submission(entry);
    }

    pub(crate) fn take_image_submission(&mut self, text: String) -> ComposerDraft {
        let images = std::mem::take(&mut self.images);
        self.finish_submission(&text);
        ComposerDraft { text, images }
    }

    fn finish_submission(&mut self, entry: &str) {
        if !entry.trim().is_empty() && self.history.last().map(String::as_str) != Some(entry) {
            self.history.push(entry.to_owned());
            self.persist_entry(entry);
        }
        self.history_search = None;
        self.finish_visible_draft();
        self.last_submit_at = Some(Instant::now());
    }

    /// Transfer all unsent editing content before clearing its history/paste
    /// state. An unchanged recalled entry remains available in history.
    pub(crate) fn take_recoverable_drafts(&mut self) -> Vec<ComposerDraft> {
        self.cancel_history_search();
        self.cancel_image_read_preserving_text();
        let mut drafts = Vec::with_capacity(2);
        if let Some(draft) = self.take_visible_draft() {
            drafts.push(draft);
        }
        if let Some(draft) = self.take_suspended_draft()
            && !drafts.contains(&draft)
        {
            drafts.push(draft);
        }
        self.history_entry = None;
        self.pasted_blobs.clear();
        drafts
    }

    fn take_visible_draft(&mut self) -> Option<ComposerDraft> {
        let raw = self.textarea.take_text();
        let text = self.expand_pastes(&raw).into_owned();
        (self.has_visible_images() || (!text.is_empty() && !self.matches_recalled_entry(&text)))
            .then(|| ComposerDraft {
                text,
                images: std::mem::take(&mut self.images),
            })
    }

    pub fn clear_draft(&mut self) {
        self.clear_draft_at(Instant::now());
    }

    pub(super) fn clear_draft_at(&mut self, now: Instant) {
        self.cancel_history_search_at(now);
        self.textarea.cancel_pending_paste_at(now);
        self.finish_visible_draft();
    }

    fn finish_visible_draft(&mut self) {
        self.pending_image_read = None;
        self.history_entry = None;
        self.images.clear();
        if let Some(draft) = self.draft.take().filter(|draft| !draft.is_empty()) {
            self.textarea.set_text(&draft.text);
            self.images = draft.images;
        } else {
            self.textarea.clear();
            self.pasted_blobs.clear();
        }
    }

    /// Handle a bracketed-paste event. Multi-line pastes are collapsed to
    /// a `[Pasted #N · M lines]` placeholder; short pastes go in verbatim.
    /// Returns `true` when a placeholder was inserted.
    pub fn handle_paste(&mut self, text: &str) -> bool {
        if self.is_history_search_active() {
            // Keep the query byte-for-byte intact for substring matching. The
            // renderer folds line breaks without changing search semantics.
            self.active_input_mut().insert_str(text);
            self.refresh_history_search();
            return false;
        }
        self.insert_paste(text, None)
    }

    pub(super) fn insert_paste(&mut self, text: &str, position: Option<usize>) -> bool {
        // Count line breaks: \r\n counts as one break, lone \r or \n also one.
        let mut line_breaks = 0usize;
        self.history_search = None;
        let bytes = text.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'\r' {
                line_breaks += 1;
                if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                    i += 1;
                }
            } else if bytes[i] == b'\n' {
                line_breaks += 1;
            }
            i += 1;
        }
        let line_count = if text.is_empty() { 0 } else { line_breaks + 1 };
        let char_count = text.chars().count();
        let is_small = char_count <= PASTE_INLINE_MAX_CHARS && line_count <= PASTE_INLINE_MAX_LINES;
        let placeholder;
        let visible = if is_small {
            text
        } else {
            self.paste_counter += 1;
            placeholder = format!("[Pasted #{} · {} lines]", self.paste_counter, line_count);
            self.pasted_blobs
                .push((placeholder.clone(), text.to_string()));
            &placeholder
        };
        if let Some(position) = position {
            self.textarea.insert_at(position, visible);
        } else {
            self.textarea.insert_str(visible);
        }
        !is_small
    }

    /// Replace every placeholder in `text` with its stored blob.
    fn expand_pastes<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        if self.pasted_blobs.is_empty() {
            return std::borrow::Cow::Borrowed(text);
        }
        let mut out = text.to_string();
        for (placeholder, blob) in &self.pasted_blobs {
            out = out.replace(placeholder, blob);
        }
        std::borrow::Cow::Owned(out)
    }

    #[cfg(test)]
    pub(crate) fn pasted_blob_count(&self) -> usize {
        self.pasted_blobs.len()
    }

    /// Append the submitted line to the on-disk history. Multi-line
    /// entries are encoded with a `\n` escape so each file line holds
    /// exactly one entry — the same convention rustyline uses, making
    /// the format interchangeable with the non-TUI REPL.
    fn persist_entry(&self, entry: &str) {
        let Some(ref path) = self.history_path else {
            return;
        };
        let encoded = encode_entry(entry);
        if let Some(writer) = self.file_writer.as_ref() {
            if self.history.len() <= HISTORY_MAX_ENTRIES {
                writer.append_line("composer history", path.clone(), encoded);
            } else {
                let keep = &self.history[self.history.len() - HISTORY_MAX_ENTRIES..];
                writer.rewrite_lines(
                    "composer history",
                    path.clone(),
                    keep.iter().map(|line| encode_entry(line)).collect(),
                );
            }
            return;
        }
        // Append-only for the common case; rotate the whole file only
        // when the in-memory cache grows past the cap, to keep the
        // amortised cost O(1) per submit.
        if self.history.len() <= HISTORY_MAX_ENTRIES {
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(mut f) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
            {
                let _ = writeln!(f, "{encoded}");
            }
            return;
        }
        // Over budget: rewrite with only the newest `HISTORY_MAX_ENTRIES`.
        let keep = &self.history[self.history.len() - HISTORY_MAX_ENTRIES..];
        if let Ok(mut f) = std::fs::File::create(path) {
            for line in keep {
                let _ = writeln!(f, "{}", encode_entry(line));
            }
        }
    }
}

fn history_file_path() -> Option<PathBuf> {
    Some(astra_runtime_env::local_state_root().join("history"))
}

fn load_history() -> (Vec<String>, Option<PathBuf>) {
    let Some(path) = history_file_path() else {
        return (Vec::new(), None);
    };
    let file = match std::fs::File::open(&path) {
        Ok(f) => f,
        Err(_) => return (Vec::new(), Some(path)),
    };
    let mut out: Vec<String> = Vec::new();
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if line.is_empty() {
            continue;
        }
        out.push(decode_entry(&line));
    }
    // Drop ancient entries so the in-memory cache stays bounded even
    // if the file on disk grew outside our control.
    if out.len() > HISTORY_MAX_ENTRIES {
        let drop = out.len() - HISTORY_MAX_ENTRIES;
        out.drain(0..drop);
    }
    (out, Some(path))
}

/// Encode a history entry for single-line storage. Newlines become
/// `\\n`, backslashes `\\\\` — lossless and readable by `decode_entry`.
fn encode_entry(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

fn decode_entry(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.peek() {
                Some('n') => {
                    chars.next();
                    out.push('\n');
                }
                Some('r') => {
                    chars.next();
                    out.push('\r');
                }
                Some('\\') => {
                    chars.next();
                    out.push('\\');
                }
                _ => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

impl ChatComposer {
    #[cfg(test)]
    pub(crate) fn mark_submit_at_for_test(&mut self, t: Instant) {
        self.last_submit_at = Some(t);
    }

    #[cfg(test)]
    pub(crate) fn is_flashing_at_for_test(&self, now: Instant) -> bool {
        self.is_flashing_at(now)
    }

    pub fn set_text(&mut self, text: &str) {
        self.pending_image_read = None;
        self.cancel_history_search();
        self.textarea.set_text(text);
    }

    /// Current cursor byte offset within `text()`.
    pub fn cursor_byte(&self) -> usize {
        self.textarea.cursor_byte()
    }

    fn prefix_display_width(&self) -> u16 {
        crate::tui::glyphs::current().prompt.width() as u16
    }

    pub(crate) fn consume_guarded_enter_at(&mut self, now: Instant) -> bool {
        let consumed = self.active_input_mut().consume_guarded_enter_at(now);
        if consumed && self.history_search.is_some() {
            self.refresh_history_search();
        }
        consumed
    }

    pub(super) fn consume_guarded_tab_at(&mut self, now: Instant) -> bool {
        let before = self.active_input().text().len();
        let consumed = self.active_input_mut().consume_guarded_tab_at(now);
        if consumed && self.history_search.is_some() && self.active_input().text().len() != before {
            self.refresh_history_search();
        }
        consumed
    }

    pub(super) fn paste_input_pending_at(&mut self, now: Instant) -> bool {
        self.active_input_mut().paste_input_pending_at(now)
    }

    pub(super) fn plain_paste_input_at(
        &mut self,
        now: Instant,
    ) -> Option<super::paste_burst::GuardedInput> {
        self.active_input_mut().plain_paste_input_at(now)
    }

    pub(super) fn release_paste_focus_at(&mut self, now: Instant) -> bool {
        let changed = self.flush_pending_paste_at(now);
        self.active_input_mut().release_paste_focus();
        changed
    }

    pub(super) fn discard_paste_tail_at(
        &mut self,
        now: Instant,
        tail: super::paste_burst::PasteTail,
    ) {
        self.flush_pending_paste_at(now);
        self.active_input_mut().discard_paste_tail(tail);
    }

    pub(super) fn flush_paste_burst_at(&mut self, now: Instant) -> bool {
        let changed = self.active_input_mut().flush_paste_burst_at(now);
        if changed && self.history_search.is_some() {
            self.refresh_history_search();
        }
        changed
    }

    pub(super) fn flush_pending_paste_at(&mut self, now: Instant) -> bool {
        let changed = self.active_input_mut().flush_pending_paste_at(now);
        if changed && self.history_search.is_some() {
            self.refresh_history_search();
        }
        changed
    }

    #[cfg(test)]
    pub(crate) fn force_pending_paste_burst_for_test(
        &mut self,
        text: &str,
        now: std::time::Instant,
    ) {
        self.textarea.force_pending_paste_burst_for_test(text, now);
    }

    pub(crate) fn set_frame_allowed(&mut self, allowed: bool) {
        self.frame_allowed = allowed;
    }

    pub fn desired_height(&self, width: u16) -> u16 {
        if width == 0 {
            return 0;
        }
        let framed = self.frame_allowed && width >= MIN_FRAME_WIDTH;
        let horizontal_chrome = if framed { 2 } else { 0 };
        let vertical_chrome = horizontal_chrome;
        if self.is_history_search_active() {
            return vertical_chrome + 1;
        }
        let inner_w = width.saturating_sub(horizontal_chrome + self.prefix_display_width());
        self.textarea
            .desired_height(inner_w)
            .saturating_add(vertical_chrome)
            .clamp(vertical_chrome + 1, if framed { 6 } else { 4 })
    }

    fn can_submit(&self) -> bool {
        !self.image_read_pending()
            && (self.has_visible_images() || !self.textarea.text().trim().is_empty())
    }

    pub(super) fn is_explicit_followup_key(key: KeyEvent) -> bool {
        matches!(key.code, crossterm::event::KeyCode::Char('q' | 'Q'))
            && key
                .modifiers
                .contains(crossterm::event::KeyModifiers::CONTROL)
    }

    fn session_user(cell: &dyn HistoryCell) -> Option<&UserCell> {
        cell.as_any_ref().downcast_ref::<UserCell>()
    }

    fn session_message(cell: &dyn HistoryCell) -> Option<&str> {
        let user = Self::session_user(cell)?;
        Some(user.command_input().unwrap_or_else(|| user.text()))
    }

    fn history_entry_text<'a>(&'a self, entry: &'a HistoryEntry) -> Option<&'a str> {
        match entry {
            HistoryEntry::Session(cell) => Self::session_message(cell.as_ref()),
            HistoryEntry::Local(index) => self.history.get(*index).map(String::as_str),
        }
    }

    fn recalled_entry_text<'a>(
        &'a self,
        entry: &'a HistoryEntry,
    ) -> Option<std::borrow::Cow<'a, str>> {
        Some(match entry {
            HistoryEntry::Session(cell) => {
                let user = Self::session_user(cell.as_ref())?;
                match user.command_input() {
                    Some(command) => std::borrow::Cow::Borrowed(command),
                    None => crate::tui::slash_dispatch::conversation_for_composer(user.text()),
                }
            }
            HistoryEntry::Local(index) => {
                std::borrow::Cow::Borrowed(self.history.get(*index)?.as_str())
            }
        })
    }

    fn matches_recalled_entry(&self, visible: &str) -> bool {
        self.history_entry
            .as_ref()
            .and_then(|entry| self.recalled_entry_text(entry))
            .is_some_and(|text| text == visible)
    }

    fn history_match_identity(&self, index: usize) -> Option<(usize, u64)> {
        let search = self.history_search.as_ref()?;
        let recalled = self.recalled_entry_text(search.entries.get(index)?)?;
        Some((index, history_match_hash(&recalled)))
    }

    fn find_history_match(&self, current: Option<(usize, u64)>) -> Option<usize> {
        let search = self.history_search.as_ref()?;
        let query = search.query.as_ref()?.text();
        if query.is_empty() {
            return None;
        }

        let matches_query = |entry: &HistoryEntry| {
            let Some(text) = self.history_entry_text(entry) else {
                return false;
            };
            let literal_session = match entry {
                HistoryEntry::Session(cell) => Self::session_user(cell.as_ref())
                    .is_some_and(|user| user.command_input().is_none()),
                HistoryEntry::Local(_) => false,
            };
            // A semantic conversation slash gains one slash when recalled;
            // a known command input keeps its original spelling.
            let escaped_match = literal_session
                && text.starts_with('/')
                && query
                    .strip_prefix('/')
                    .is_some_and(|suffix| text.starts_with(suffix));
            if !escaped_match && !text.contains(query) {
                return false;
            }
            if literal_session {
                let trimmed = text.trim_start();
                // The composer cannot recall these literally as conversation.
                if crate::cli::turn::turn_entry::shell_input_body(trimmed).is_some()
                    || (trimmed.starts_with('/') && trimmed != text)
                {
                    return false;
                }
            }
            true
        };
        search
            .entries
            .iter()
            .enumerate()
            .skip(current.map_or(0, |(index, _)| index + 1))
            .filter(|(_, entry)| matches_query(entry))
            .find_map(|(index, entry)| {
                if current.is_none() {
                    return Some(index);
                }
                let recalled = self.recalled_entry_text(entry)?;
                let fingerprint = history_match_hash(&recalled);
                // Compare the original text when a fingerprint matches.
                let duplicate = search.previous_matches.iter().copied().chain(current).any(
                    |(previous, hash)| {
                        hash == fingerprint
                            && self
                                .recalled_entry_text(&search.entries[previous])
                                .is_some_and(|previous| previous == recalled)
                    },
                );
                (!duplicate).then_some(index)
            })
    }

    fn recent_session_history(
        history: &[Arc<dyn HistoryCell>],
    ) -> impl Iterator<Item = (&Arc<dyn HistoryCell>, &str)> {
        history
            .iter()
            .rev()
            .take(HISTORY_SEARCH_MAX_TRANSCRIPT_CELLS)
            .filter_map(|cell| Some((cell, Self::session_message(cell.as_ref())?)))
            .take(HISTORY_MAX_ENTRIES)
    }

    fn recent_local_history(&self) -> impl Iterator<Item = (usize, &str)> {
        self.history
            .iter()
            .enumerate()
            .rev()
            .take(HISTORY_MAX_ENTRIES)
            .map(|(index, text)| (index, text.as_str()))
    }

    fn suggestion_entries(
        &self,
        history: &[Arc<dyn HistoryCell>],
        query: &str,
    ) -> Vec<HistoryEntry> {
        let mut prefix_bytes = HISTORY_SUGGESTION_SCAN_BYTES;
        let mut fuzzy_bytes = if query.len() <= HISTORY_FUZZY_QUERY_BYTES {
            HISTORY_SUGGESTION_SCAN_BYTES / query.len().div_ceil(8).max(1)
        } else {
            0
        };
        let mut matcher = None;
        let mut score = |text: &str| {
            // Charge full text only when deduplication will inspect it.
            if text.len() <= prefix_bytes
                && let Some(prefix) = text.get(..query.len())
            {
                if prefix.eq_ignore_ascii_case(query) {
                    prefix_bytes -= text.len();
                    return Some((text.len() == query.len(), true, 0));
                }
                prefix_bytes -= query.len();
            }
            if fuzzy_bytes == 0 || text.len() > fuzzy_bytes {
                return None;
            }
            fuzzy_bytes -= text.len();
            if text.trim_start().starts_with(['/', '!', '$']) {
                return None;
            }
            let (atom, matcher, buffer) = matcher.get_or_insert_with(|| {
                (
                    crate::tui::slash_menu::menu::fuzzy_atom(query),
                    Matcher::default(),
                    Vec::new(),
                )
            });
            atom.score(Utf32Str::new(text, buffer), matcher)
                .map(|rank| (false, false, rank))
        };
        let mut seen = HashSet::new();
        let mut entries = Vec::new();
        for (cell, text) in Self::recent_session_history(history) {
            if let Some(rank) = score(text)
                && seen.insert(text)
            {
                entries.push((rank, HistoryEntry::Session(Arc::clone(cell))));
            }
        }
        for (index, text) in self.recent_local_history() {
            if let Some(rank) = score(text)
                && seen.insert(text)
            {
                entries.push((rank, HistoryEntry::Local(index)));
            }
        }
        // Stable sort preserves the source order among equally ranked matches.
        entries.sort_by_key(|&(rank, _)| std::cmp::Reverse(rank));
        entries
            .into_iter()
            .take(HISTORY_SUGGESTION_LIMIT)
            .map(|(_, entry)| entry)
            .collect()
    }

    pub(super) fn start_history_search(&mut self, now: Instant, history: &[Arc<dyn HistoryCell>]) {
        self.textarea.flush_pending_paste_at(now);
        if self
            .pending_image_read
            .as_ref()
            .is_some_and(|read| read.pasted_text.is_some())
        {
            self.cancel_image_read_preserving_text();
        }
        let mut query = TextArea::new();
        self.textarea.swap_paste_burst(&mut query);
        let entries = Self::recent_session_history(history)
            .map(|(cell, _)| HistoryEntry::Session(Arc::clone(cell)))
            .chain(
                self.recent_local_history()
                    .map(|(index, _)| HistoryEntry::Local(index)),
            )
            .collect();
        self.history_search = Some(HistorySearch {
            query: Some(query),
            entries,
            match_index: None,
            previous_matches: Vec::new(),
            painted: Cell::default(),
        });
    }

    pub(super) fn refresh_history_suggestions(&mut self, history: &[Arc<dyn HistoryCell>]) {
        if self.is_history_search_active() {
            return;
        }
        let input = self.textarea.text();
        if self.image_read_pending() || input.len() >= HISTORY_SUGGESTION_SCAN_BYTES {
            self.history_search = None;
            return;
        }
        let query = input.trim();
        self.history_search = if !self.has_visible_images()
            && self.pasted_blobs.is_empty()
            && !query.is_empty()
            && !query.starts_with(['/', '!', '$'])
            && !input.contains(['\n', '\r', '\t'])
            && !(self.draft.is_some() && self.matches_recalled_entry(input))
        {
            let entries = self.suggestion_entries(history, query);
            (!entries.is_empty()).then_some(HistorySearch {
                query: None,
                entries,
                match_index: Some(0),
                previous_matches: Vec::new(),
                painted: Cell::default(),
            })
        } else {
            None
        };
    }

    pub(super) fn dismiss_history_suggestions(&mut self) -> bool {
        if !self.is_history_search_active() {
            return self.history_search.take().is_some();
        }
        false
    }

    fn refresh_history_search(&mut self) {
        if !self.is_history_search_active() {
            self.history_search = None;
            return;
        }
        let match_index = self.find_history_match(None);
        if let Some(search) = &mut self.history_search {
            search.match_index = match_index;
            search.previous_matches.clear();
        }
    }

    fn accept_history_match(&mut self) -> Option<Vec<ComposerDraft>> {
        let search = self.history_search.as_ref()?;
        let index = search.match_index?;
        let entry = search.entries.get(index)?.clone();
        let text = self.recalled_entry_text(&entry)?.into_owned();
        let search = self.history_search.take().expect("matched history");
        let drafts = if let Some(mut query) = search.query {
            self.textarea.swap_paste_burst(&mut query);
            self.take_recoverable_drafts()
        } else {
            // Complete the visible query and keep any draft suspended by
            // Up/Down history navigation available for later editing.
            self.take_suspended_draft().into_iter().collect()
        };
        self.pending_image_read = None;
        self.textarea.set_text(&text);
        self.history_entry = Some(entry);
        Some(drafts)
    }

    pub(super) fn cancel_history_search(&mut self) -> bool {
        self.cancel_history_search_at(Instant::now())
    }

    pub(super) fn cancel_history_search_at(&mut self, now: Instant) -> bool {
        let Some(mut query) = self.history_search.take().and_then(|search| search.query) else {
            return false;
        };
        query.cancel_pending_paste_at(now);
        query.clear();
        self.textarea.swap_paste_burst(&mut query);
        true
    }

    pub(super) fn handle_key_at(&mut self, key: KeyEvent, now: Instant) -> ComposerAction {
        if key.code == KeyCode::Char('r') && key.modifiers == KeyModifiers::CONTROL {
            if let Some(search) = &mut self.history_search
                && let Some(query) = &mut search.query
                && !query.paste_input_pending_at(now)
                && search
                    .match_index
                    .is_none_or(|index| index + 1 < search.entries.len())
            {
                let current = search
                    .match_index
                    .and_then(|index| self.history_match_identity(index));
                if let Some(next) = self.find_history_match(current) {
                    let search = self.history_search.as_mut().expect("active search");
                    search.previous_matches.extend(current);
                    search.match_index = Some(next);
                }
            }
            return ComposerAction::Consumed;
        }
        if self.is_history_search_active() {
            match key.code {
                KeyCode::Enter
                    if key
                        .modifiers
                        .intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) =>
                {
                    self.active_input_mut().handle_key_at(key, now);
                    self.refresh_history_search();
                }
                KeyCode::Enter if key.modifiers.is_empty() => {
                    if !self.consume_guarded_enter_at(now)
                        && let Some(drafts) = self.accept_history_match()
                    {
                        return ComposerAction::Recall(drafts);
                    }
                }
                KeyCode::Esc => {
                    self.cancel_history_search_at(now);
                }
                KeyCode::Tab if key.modifiers.is_empty() => {
                    if self.active_input_mut().insert_key_char_at('\t', now) {
                        self.refresh_history_search();
                    }
                }
                KeyCode::Char(c)
                    if !c.is_control()
                        && !key
                            .modifiers
                            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                {
                    if self.active_input_mut().insert_key_char_at(c, now) {
                        self.refresh_history_search();
                    }
                }
                KeyCode::Char('y')
                    if key.modifiers == KeyModifiers::CONTROL
                        && self.active_input_mut().paste_input_pending_at(now) =>
                {
                    // Yank normally releases the paste guard. Keep that
                    // guard with bytes still arriving in this input gesture.
                }
                code if code == KeyCode::Backspace
                    || matches!(code, KeyCode::Char('u' | 'w' | 'k' | 'y'))
                        && key.modifiers == KeyModifiers::CONTROL =>
                {
                    self.active_input_mut().handle_key_at(key, now);
                    self.refresh_history_search();
                }
                _ => {}
            }
            return ComposerAction::Consumed;
        }
        if key.modifiers.is_empty() && matches!(key.code, KeyCode::Up | KeyCode::Down) {
            let flushed = self.textarea.flush_pending_paste_at(now);
            let width = self.rendered_text_width.get();
            if self.textarea.desired_height(width) > 1 {
                let down = key.code == KeyCode::Down;
                let before = self.textarea.cursor_byte();
                self.textarea.move_vertical(down, width);
                if flushed || self.textarea.cursor_byte() != before {
                    self.history_search = None;
                    return ComposerAction::Edited;
                }
                // Only an unchanged history entry can continue browsing at
                // the end of visual movement. A draft stays put at either edge.
                let boundary = if down { self.textarea.text().len() } else { 0 };
                if before != boundary
                    || self.browsed_history_index().is_none()
                    || !self.matches_recalled_entry(self.textarea.text())
                {
                    return ComposerAction::Consumed;
                }
            }
        }
        if key.modifiers.is_empty()
            && let Some(search) = &mut self.history_search
            && let Some(index) = search.match_index
        {
            let painted = search.painted.get();
            match key.code {
                KeyCode::Up if painted.contains(&true) => {
                    search.match_index = Some((index + 1).min(search.entries.len() - 1));
                    return ComposerAction::Consumed;
                }
                KeyCode::Down if painted.contains(&true) => {
                    search.match_index = Some(index.saturating_sub(1));
                    return ComposerAction::Consumed;
                }
                KeyCode::Tab if painted[index] => {
                    if let Some(drafts) = self.accept_history_match() {
                        return ComposerAction::Recall(drafts);
                    }
                }
                _ => {}
            }
        }
        if Self::is_explicit_followup_key(key) {
            // Never clear a draft while part of a non-bracketed paste is
            // still buffered. A due burst can join this submission; an
            // ongoing burst stays in the composer for a later keypress.
            self.flush_paste_burst_at(now);
            return if self.textarea.paste_burst_active() || !self.can_submit() {
                ComposerAction::Consumed
            } else {
                ComposerAction::QueueFollowUp
            };
        }
        if key.code == crossterm::event::KeyCode::Char('e')
            && key.modifiers.contains(crossterm::event::KeyModifiers::ALT)
            && !key
                .modifiers
                .contains(crossterm::event::KeyModifiers::CONTROL)
        {
            self.textarea.flush_pending_paste_at(now);
            self.cancel_image_read_preserving_text();
            return ComposerAction::OpenExternalEditor;
        }
        if key.code == KeyCode::Char('x')
            && key.modifiers == KeyModifiers::CONTROL
            && (self.has_visible_images() || self.image_read_pending())
        {
            self.cancel_image_read_preserving_text();
            self.images.clear();
            return ComposerAction::Edited;
        }
        let before = (self.textarea.text().len(), self.textarea.cursor_byte());
        match self.textarea.handle_key_at(key, now) {
            TextAreaAction::Submit => {
                if !self.can_submit() {
                    ComposerAction::Consumed
                } else {
                    ComposerAction::Submit
                }
            }
            TextAreaAction::Cancel => {
                if !self.is_empty() {
                    self.clear_draft_at(now);
                    ComposerAction::Consumed
                } else {
                    ComposerAction::Interrupt
                }
            }
            TextAreaAction::Quit => ComposerAction::Quit,
            TextAreaAction::HistoryPrev => self
                .navigate_history_prev()
                .map_or(ComposerAction::Consumed, |draft| {
                    ComposerAction::Recall(vec![draft])
                }),
            TextAreaAction::HistoryNext => self
                .navigate_history_next()
                .map_or(ComposerAction::Consumed, |draft| {
                    ComposerAction::Recall(vec![draft])
                }),
            TextAreaAction::Changed => {
                // This editor inserts, removes, or moves the cursor. A
                // boundary key that does none must keep the selected match.
                if before == (self.textarea.text().len(), self.textarea.cursor_byte()) {
                    return ComposerAction::Consumed;
                }
                self.history_search = None;
                ComposerAction::Edited
            }
            TextAreaAction::Consumed => ComposerAction::Consumed,
            TextAreaAction::Unhandled => ComposerAction::Unhandled,
        }
    }

    fn browsed_history_index(&self) -> Option<usize> {
        match self.history_entry {
            Some(HistoryEntry::Local(index)) if self.draft.is_some() => Some(index),
            _ => None,
        }
    }

    fn navigate_history_prev(&mut self) -> Option<ComposerDraft> {
        let latest = self.history.len().checked_sub(1)?;
        let browsing = self.browsed_history_index();
        let index = match browsing {
            Some(index) => index.checked_sub(1)?,
            None => latest,
        };
        let restored = self.cancel_image_read_preserving_text();
        let parked = if browsing.is_none() {
            // Keep the original draft with its attachments while recalling history.
            let raw = self.textarea.take_text();
            self.draft = Some(ComposerDraft {
                text: if self.matches_recalled_entry(&raw) {
                    String::new()
                } else {
                    raw
                },
                images: std::mem::take(&mut self.images),
            });
            None
        } else if restored {
            // A paste made into a recalled entry belongs to that edited draft.
            self.take_visible_draft()
        } else {
            None
        };
        self.history_search = None;
        self.history_entry = Some(HistoryEntry::Local(index));
        self.textarea.set_text(&self.history[index]);
        parked
    }

    fn navigate_history_next(&mut self) -> Option<ComposerDraft> {
        let index = self.browsed_history_index()? + 1;
        let parked = if self.cancel_image_read_preserving_text() {
            self.take_visible_draft()
        } else {
            None
        };
        if let Some(text) = self.history.get(index) {
            self.history_entry = Some(HistoryEntry::Local(index));
            self.textarea.set_text(text);
        } else {
            self.history_entry = None;
            let draft = self
                .draft
                .take()
                .expect("draft suspended during history navigation");
            self.textarea.set_text(&draft.text);
            self.images = draft.images;
        }
        parked
    }

    fn history_search_line(
        &self,
        width: u16,
        panel_bg: Color,
        include_preview: bool,
    ) -> Option<(Line<'static>, usize)> {
        let search = self.history_search.as_ref()?;
        let query_text = search.query.as_ref()?.text();
        let theme = crate::tui::theme::current();
        let label = if search.match_index.is_some() || query_text.is_empty() {
            "(reverse-i-search)"
        } else {
            "(failed reverse-i-search)"
        };
        let width = usize::from(width);
        let start = query_text
            .grapheme_indices(true)
            .rev()
            .nth(width)
            .map_or(0, |(index, grapheme)| index + grapheme.len());
        let display_query = format!(
            "{}{}",
            if start > 0 { "…" } else { "" },
            history_search_display(&query_text[start..])
        );
        let has_preview = search.match_index.is_some();
        let long_opening = format!("{label}`");
        let opening = if width
            >= long_opening.width()
                + display_query.width().min(8)
                + 3
                + usize::from(has_preview) * 4
        {
            long_opening
        } else if search.match_index.is_some() || query_text.is_empty() {
            "? ".to_owned()
        } else {
            "! ".to_owned()
        };
        let separator = if width >= opening.width() + 3 {
            "': "
        } else {
            ""
        };
        let available = width.saturating_sub(opening.width() + separator.width());
        let preview_reserve = if has_preview {
            (available / 2).min(8)
        } else {
            0
        };
        let display_query =
            truncate_start(&display_query, available.saturating_sub(preview_reserve));
        let preview_width = available.saturating_sub(display_query.width());
        let preview = search
            .match_index
            .filter(|_| include_preview)
            .and_then(|index| search.entries.get(index))
            .and_then(|entry| self.recalled_entry_text(entry))
            .map(|entry| input_preview(&entry, preview_width))
            .unwrap_or_default();
        let cursor = opening.width() + display_query.width();
        let dim = Style::default().fg(theme.dim).bg(panel_bg);
        let query = Style::default().fg(theme.accent).bg(panel_bg).bold();
        let result = Style::default().fg(theme.fg).bg(panel_bg);
        Some((
            Line::from(vec![
                Span::styled(opening, dim),
                Span::styled(display_query, query),
                Span::styled(separator, dim),
                Span::styled(preview, result),
            ]),
            cursor,
        ))
    }

    fn render_history_search(&self, area: Rect, buf: &mut Buffer, panel_bg: Color) {
        if let Some((line, _)) = self.history_search_line(area.width, panel_bg, true) {
            Widget::render(line, Rect::new(area.x, area.y, area.width, 1), buf);
        }
    }

    pub fn render(&self, area: Rect, buf: &mut Buffer, queueing: bool, tip: Option<&str>) {
        if area.height == 0 || area.width == 0 {
            return;
        }

        let theme = crate::tui::theme::current();
        let panel = crate::tui::style::composer_surface_style();
        let panel_bg = panel.bg.unwrap_or(Color::Reset);
        let active_color = if queueing || self.is_flashing() {
            theme.accent
        } else {
            theme.accent_dim()
        };
        fill_area(buf, area, panel);
        if self.frame_allowed && composer_has_frame(area) {
            render_composer_frame(buf, area, Style::default().fg(active_color).bg(panel_bg));
        }
        let content_area = composer_content_area(area, self.frame_allowed);
        if self.is_history_search_active() {
            self.render_history_search(content_area, buf, panel_bg);
            return;
        }

        // Pending input feedback keeps its existing semantic glyph and adds a
        // matching frame accent. Neither changes Enter routing or queue state.
        let prefix_style = Style::default().fg(active_color).bg(panel_bg);
        let glyphs = crate::tui::glyphs::current();
        let prefix_str = if queueing {
            glyphs.queued_prompt
        } else {
            glyphs.prompt
        };
        let prefix = Span::styled(prefix_str, prefix_style);
        // Measure the same prefix that is emitted so the cursor remains anchored
        // to the text edge for every queueing state.
        let prefix_width = (prefix_str.width() as u16).min(content_area.width).max(1);
        let prefix_area = Rect::new(
            content_area.x,
            content_area.y,
            prefix_width.min(content_area.width),
            1,
        );
        Widget::render(Line::from(prefix), prefix_area, buf);
        // Continuations stay aligned under the input for explicit newlines,
        // wrapping and paste. The guide is never part of the submitted text.
        let continuation = Span::styled(
            crate::tui::glyphs::current().live_gutter.to_string(),
            Style::default().fg(theme.dim).bg(panel_bg),
        );
        let visible_rows = self
            .textarea
            .desired_height(content_area.width.saturating_sub(prefix_width))
            .min(content_area.height);
        for y in content_area.y.saturating_add(1)..content_area.y + visible_rows {
            Widget::render(
                Line::from(continuation.clone()),
                Rect::new(content_area.x, y, prefix_area.width, 1),
                buf,
            );
        }

        let text_area = Rect::new(
            content_area.x + prefix_width.min(content_area.width),
            content_area.y,
            content_area.width.saturating_sub(prefix_width),
            content_area.height.max(1),
        );

        self.rendered_text_width.set(text_area.width.max(1));
        if self.textarea.is_empty() {
            const TIP_LABEL: &str = " · Tip  ";
            let style = Style::default().fg(theme.dim).bg(panel_bg);
            let width = usize::from(text_area.width);
            let mut placeholder = Line::styled(truncate_end(COMPOSER_PLACEHOLDER, width), style);
            // The hint shares the input row so it cannot become an extra
            // physical line when a terminal reflows the inline viewport.
            if let Some(tip) = tip
                && COMPOSER_PLACEHOLDER.width() + TIP_LABEL.width() + tip.width() <= width
            {
                placeholder
                    .spans
                    .push(Span::styled(TIP_LABEL, style.bold()));
                placeholder.spans.push(Span::styled(tip, style));
            }
            Widget::render(
                placeholder,
                Rect::new(text_area.x, text_area.y, text_area.width, 1),
                buf,
            );
        } else {
            self.textarea.render(text_area, buf);
        }
    }

    fn history_suggestions(&self) -> Option<(&HistorySearch, usize)> {
        let search = self.history_search.as_ref()?;
        if search.query.is_some() || self.textarea.paste_burst_active() {
            return None;
        }
        Some((search, search.match_index?))
    }

    pub(super) fn clear_painted_history_suggestions(&self) {
        if let Some(search) = &self.history_search {
            search.painted.set([false; HISTORY_SUGGESTION_LIMIT]);
        }
    }

    pub(super) fn history_suggestions_height(&self) -> u16 {
        self.history_suggestions().map_or(0, |(search, _)| {
            (search.entries.len() as u16).min(HISTORY_SUGGESTION_ROWS) + 1
        })
    }

    pub(super) fn render_history_suggestions(&self, area: Rect, buf: &mut Buffer) {
        let Some((search, selected)) = self.history_suggestions() else {
            return;
        };
        if area.height == 0 || area.width <= 2 {
            return;
        }
        let theme = crate::tui::theme::current();
        let rows = usize::from(area.height.min(HISTORY_SUGGESTION_ROWS)).min(search.entries.len());
        let first = (selected + 1).saturating_sub(rows);
        let width = usize::from(area.width - 2);
        let mut painted = [false; HISTORY_SUGGESTION_LIMIT];
        for (row, index) in (first..first + rows).rev().enumerate() {
            let Some(preview) = self
                .history_entry_text(&search.entries[index])
                .and_then(|text| suggestion_preview(text, width))
            else {
                continue;
            };
            let y = area.y + row as u16;
            let (marker, style) = if index == selected {
                let selected = Style::default().bg(theme.selected_bg);
                buf.set_style(Rect::new(area.x, y, area.width, 1), selected);
                ("› ", selected.fg(theme.selected_fg).bold())
            } else {
                ("  ", Style::default().fg(theme.fg))
            };
            let line = Line::styled(format!("{marker}{preview}"), style);
            buf.set_line(area.x, y, &line, area.width);
            painted[index] = true;
        }
        search.painted.set(painted);
        if painted.contains(&true) && area.height > rows as u16 {
            let hint = Line::styled(
                if self.textarea.desired_height(self.rendered_text_width.get()) > 1 {
                    "  History · Tab insert"
                } else {
                    "  History · ↑↓ select · Tab insert"
                },
                Style::default().fg(theme.dim),
            );
            buf.set_line(area.x, area.y + rows as u16, &hint, area.width);
        }
    }

    /// Preserve a preview when the terminal has no row for the list.
    pub(super) fn render_compact_history_suggestion(&self, area: Rect, buf: &mut Buffer) {
        if self.textarea.cursor_byte() != self.textarea.text().len() {
            return;
        }
        let Some((search, selected)) = self.history_suggestions() else {
            return;
        };
        let Some(text) = self.history_entry_text(&search.entries[selected]) else {
            return;
        };
        if let Some((x, y)) = self.cursor_position(area) {
            let right = composer_content_area(area, self.frame_allowed).right();
            let width = usize::from(right.saturating_sub(x));
            // A clamped cursor may occupy the last cell of the typed text.
            if width <= 1 {
                return;
            }
            let (marker, text) = match text.strip_prefix(self.textarea.text()) {
                Some(suffix) => ("", suffix),
                None => (" → ", text),
            };
            let Some(preview) = suggestion_preview(text, width.saturating_sub(marker.width()))
            else {
                return;
            };
            let dim = Style::default().fg(crate::tui::theme::current().dim);
            buf.set_stringn(x, y, format!("{marker}{preview}"), width, dim);
            let mut painted = [false; HISTORY_SUGGESTION_LIMIT];
            painted[selected] = true;
            search.painted.set(painted);
        }
    }

    pub fn cursor_position(&self, area: Rect) -> Option<(u16, u16)> {
        if area.width == 0 || area.height == 0 {
            return None;
        }
        let content_area = composer_content_area(area, self.frame_allowed);
        if let Some((_, cursor)) = self.history_search_line(content_area.width, Color::Reset, false)
        {
            let x = content_area
                .x
                .saturating_add(cursor as u16)
                .min(content_area.right().saturating_sub(1));
            return Some((x, content_area.y));
        }
        let prefix_width = self.prefix_display_width();
        let text_area = Rect::new(
            content_area.x + prefix_width.min(content_area.width),
            content_area.y,
            content_area.width.saturating_sub(prefix_width),
            content_area.height.max(1),
        );
        self.textarea.cursor_position(text_area)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ComposerAction {
    Recall(Vec<ComposerDraft>),
    Edited,
    Submit,
    QueueFollowUp,
    OpenExternalEditor,
    Interrupt,
    Quit,
    Consumed,
    Unhandled,
}

fn history_match_hash(text: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

fn suggestion_preview(text: &str, width: usize) -> Option<String> {
    let preview = input_preview(text, width);
    let visible = preview.trim_matches(|ch: char| ch.is_whitespace() || ch == '…');
    (visible.width() > 0).then_some(preview)
}

pub(super) fn input_preview(text: &str, width: usize) -> String {
    // Only the visible prefix is needed; a message can be large.
    let prefix: String = text.graphemes(true).take(width.saturating_add(1)).collect();
    truncate_end(&history_search_display(&prefix), width)
}

fn history_search_display(text: &str) -> String {
    let mut display = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                display.push_str(" ↩ ");
            }
            '\n' => display.push_str(" ↩ "),
            ch if ch.is_control() => display.push(' '),
            ch => display.push(ch),
        }
    }
    display
}

fn composer_has_frame(area: Rect) -> bool {
    area.width >= MIN_FRAME_WIDTH && area.height >= 3
}

/// The only source of composer insets. Rendering and cursor placement must use
/// the same geometry, especially when a small terminal suppresses the frame.
fn composer_content_area(area: Rect, frame_allowed: bool) -> Rect {
    if frame_allowed && composer_has_frame(area) {
        Rect::new(area.x + 1, area.y + 1, area.width - 2, area.height - 2)
    } else {
        area
    }
}

fn render_composer_frame(buf: &mut Buffer, area: Rect, style: Style) {
    let horizontal = "─".repeat(area.width as usize - 2);
    buf.set_string(area.x, area.y, format!("╭{horizontal}╮"), style);
    for y in area.y + 1..area.y + area.height - 1 {
        buf.set_string(area.x, y, "│", style);
        buf.set_string(area.x + area.width - 1, y, "│", style);
    }
    buf.set_string(
        area.x,
        area.y + area.height - 1,
        format!("╰{horizontal}╯"),
        style,
    );
}

fn fill_area(buf: &mut Buffer, area: Rect, style: Style) {
    for y in area.y..area.y + area.height {
        buf.set_string(area.x, y, " ".repeat(area.width as usize), style);
    }
}

fn truncate_end(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let width = text.width();
    if width <= max_width {
        return text.to_string();
    }
    if max_width <= 1 {
        return "…".to_string();
    }
    let keep = max_width - 1;
    let mut out = String::new();
    let mut used = 0usize;
    for grapheme in text.graphemes(true) {
        let w = grapheme.width();
        if used + w > keep {
            break;
        }
        out.push_str(grapheme);
        used += w;
    }
    out.push('…');
    out
}

fn truncate_start(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    if text.width() <= max_width {
        return text.to_owned();
    }
    if max_width == 1 {
        return text
            .graphemes(true)
            .next_back()
            .filter(|grapheme| grapheme.width() == 1)
            .unwrap_or("…")
            .to_owned();
    }
    let mut start = text.len();
    let mut used = 0;
    for (index, grapheme) in text.grapheme_indices(true).rev() {
        let width = grapheme.width();
        if used + width >= max_width {
            break;
        }
        used += width;
        start = index;
    }
    format!("…{}", &text[start..])
}

#[cfg(test)]
mod paste_tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyModifiers};

    #[test]
    fn multiline_input_uses_a_visual_continuation_guide_without_editing_the_draft() {
        let mut composer = ChatComposer::new_ephemeral();
        composer.set_text("你好ab\n  z");
        let area = Rect::new(0, 0, 10, 4);
        let mut buffer = Buffer::empty(area);
        composer.render(area, &mut buffer, false, None);
        assert_eq!(buffer[(0, 0)].symbol(), "╭");
        assert_eq!(buffer[(1, 1)].symbol(), "›");
        assert_eq!(
            buffer[(1, 2)].symbol(),
            crate::tui::glyphs::current().live_gutter.to_string()
        );
        assert_eq!(buffer[(5, 2)].symbol(), "z");
        assert_eq!(composer.cursor_position(area), Some((6, 2)));
        assert_eq!(composer.text(), "你好ab\n  z");
    }

    #[test]
    fn short_paste_is_inserted_verbatim() {
        let mut c = ChatComposer::new_ephemeral();
        let placeholder_used = c.handle_paste("one liner");
        assert!(!placeholder_used);
        assert_eq!(c.text(), "one liner");
        assert_eq!(c.pasted_blob_count(), 0);
    }

    #[test]
    fn two_line_paste_still_verbatim() {
        // Only real multi-line pastes get folded; 2-line is still short.
        let mut c = ChatComposer::new_ephemeral();
        c.handle_paste("a\nb");
        assert_eq!(c.text(), "a\nb");
        assert_eq!(c.pasted_blob_count(), 0);
    }

    #[test]
    fn big_paste_becomes_placeholder_and_expands_on_submit() {
        let mut c = ChatComposer::new_ephemeral();
        let blob = "line1\nline2\nline3\nline4\nline5";
        let used = c.handle_paste(blob);
        assert!(used, "4+ line paste should trigger the placeholder");
        let visible = c.text();
        assert!(
            visible.starts_with("[Pasted #1 · 5 lines]"),
            "composer text should show placeholder, got {visible:?}"
        );

        let submitted = c.clear_and_submit();
        assert_eq!(submitted, blob, "submit must expand back to original");
        assert_eq!(c.pasted_blob_count(), 0, "blob table cleared on submit");
    }

    #[test]
    fn multiple_big_pastes_get_unique_placeholders_and_both_expand() {
        let mut c = ChatComposer::new_ephemeral();
        c.handle_paste("a1\na2\na3\na4");
        c.set_text(&format!("{} prefix ", c.text())); // sanity: can edit around placeholder
        c.handle_paste("b1\nb2\nb3\nb4\nb5");

        let submitted = c.clear_and_submit();
        assert!(submitted.contains("a1\na2\na3\na4"));
        assert!(submitted.contains("b1\nb2\nb3\nb4\nb5"));
        // Placeholders must not leak into the submitted payload.
        assert!(!submitted.contains("[Pasted"));
    }

    #[test]
    fn submit_triggers_flash_then_decays() {
        let mut c = ChatComposer::new_ephemeral();
        assert!(!c.is_flashing(), "fresh composer never flashes");

        c.set_text("hello");
        let _ = c.clear_and_submit();

        let t0 = c.last_submit_at.expect("submit should stamp an instant");
        assert!(
            c.is_flashing_at_for_test(t0),
            "flash is on immediately after submit"
        );
        assert!(
            c.is_flashing_at_for_test(t0 + SUBMIT_FLASH_DURATION / 2),
            "still flashing halfway through"
        );
        assert!(
            !c.is_flashing_at_for_test(t0 + SUBMIT_FLASH_DURATION),
            "flash has decayed at SUBMIT_FLASH_DURATION"
        );
        assert!(
            !c.is_flashing_at_for_test(t0 + SUBMIT_FLASH_DURATION + Duration::from_millis(50)),
            "flash is off well after the window"
        );
    }

    #[test]
    fn empty_submit_does_not_flash() {
        let mut c = ChatComposer::new_ephemeral();
        // Empty textarea → clear_and_submit returns empty and should not
        // arm the flash (BottomPane also guards this upstream, but we
        // belt-and-suspenders it so accidental empty submits stay quiet).
        let out = c.clear_and_submit();
        assert!(out.is_empty());
        assert!(!c.is_flashing());
    }

    #[test]
    fn whitespace_submit_is_consumed_without_clearing_the_draft() {
        let mut c = ChatComposer::new_ephemeral();
        c.set_text("  \n\t");

        assert_eq!(
            c.handle_key_at(
                KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                Instant::now()
            ),
            ComposerAction::Consumed
        );
        assert_eq!(c.text(), "  \n\t");
        assert!(!c.is_flashing());
    }

    #[test]
    fn explicit_followup_flushes_due_paste_and_keeps_an_ongoing_burst() {
        let key = KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL);
        let mut composer = ChatComposer::new_ephemeral();
        composer.set_text("prefix ");
        composer.force_pending_paste_burst_for_test("pasted suffix", Instant::now());
        assert_eq!(
            composer.handle_key_at(key, Instant::now()),
            ComposerAction::QueueFollowUp
        );
        assert_eq!(composer.clear_and_submit(), "prefix pasted suffix");

        composer.set_text("another prefix ");
        // Keep the simulated burst fresh for this keypress, without sleeps.
        composer.force_pending_paste_burst_for_test(
            "still buffered",
            Instant::now() + Duration::from_secs(1),
        );
        assert_eq!(
            composer.handle_key_at(key, Instant::now()),
            ComposerAction::Consumed
        );
        assert_eq!(composer.text(), "another prefix ");
        assert!(composer.textarea.paste_burst_active());
    }

    #[tokio::test]
    async fn submitted_history_uses_ordered_writer_and_flushes_exact_entries() {
        let dir = crate::tests::test_temp_dir();
        let path = dir.path().join("history");
        let (writer, runtime, mut errors) = crate::tui::file_writer::spawn();
        let mut composer = ChatComposer::build(Vec::new(), Some(path.clone()));
        composer.set_file_writer(writer.clone());

        composer.set_text("first");
        assert_eq!(composer.clear_and_submit(), "first");
        composer.set_text("second\nline");
        assert_eq!(composer.clear_and_submit(), "second\nline");
        composer.set_text("/m");
        composer.submit_completion_at("/model", Instant::now());
        assert!(composer.is_empty());
        writer.flush().await.unwrap();

        assert_eq!(
            tokio::fs::read_to_string(path).await.unwrap(),
            "first\nsecond\\nline\n/model\n"
        );
        assert!(errors.try_recv().is_err());
        runtime.shutdown().await.unwrap();
    }

    #[test]
    fn encode_decode_roundtrip_multiline() {
        let entry = "line1\nline2\\with\\backslashes\n";
        let encoded = encode_entry(entry);
        assert!(
            !encoded.contains('\n'),
            "encoded form must be single-line for file storage, got {encoded:?}"
        );
        assert_eq!(decode_entry(&encoded), entry);
    }

    #[test]
    fn arrows_follow_the_painted_wrap_width() {
        let mut composer = ChatComposer::build(vec!["history".into()], None);
        composer.set_frame_allowed(false);
        composer.set_text("abcdefghijklmno");
        let area = Rect::new(0, 0, 7 + composer.prefix_display_width(), 4);
        composer.render(area, &mut Buffer::empty(area), false, None);
        for (key, byte) in [
            (KeyCode::Up, 8),
            (KeyCode::Up, 1),
            (KeyCode::Up, 1),
            (KeyCode::Down, 8),
            (KeyCode::Down, 15),
            (KeyCode::Down, 15),
        ] {
            composer.handle_key_at(KeyEvent::new(key, KeyModifiers::NONE), Instant::now());
            assert_eq!(composer.cursor_byte(), byte);
            assert_eq!(composer.text(), "abcdefghijklmno");
        }
    }

    #[serial_test::serial]
    #[test]
    #[serial_test::serial]
    fn history_persists_and_reloads() {
        let _home = crate::tests::HomeGuard::temp();

        {
            let mut c = ChatComposer::new();
            c.set_text("first command");
            let _ = c.clear_and_submit();
            c.set_text("second command\nwith newline");
            let _ = c.clear_and_submit();
        }

        // Reload — a fresh composer should pick up both entries from disk.
        let c2 = ChatComposer::new();
        assert_eq!(c2.history.len(), 2);
        assert_eq!(c2.history[0], "first command");
        assert_eq!(c2.history[1], "second command\nwith newline");
    }

    #[serial_test::serial]
    #[test]
    #[serial_test::serial]
    fn duplicate_consecutive_submits_are_deduped() {
        let _home = crate::tests::HomeGuard::temp();

        let mut c = ChatComposer::new();
        c.set_text("hi");
        let _ = c.clear_and_submit();
        c.set_text("hi");
        let _ = c.clear_and_submit();
        assert_eq!(c.history.len(), 1);
    }

    #[test]
    fn clear_draft_drops_blobs() {
        let mut c = ChatComposer::new_ephemeral();
        c.handle_paste("1\n2\n3\n4\n5\n");
        assert_eq!(c.pasted_blob_count(), 1);
        c.clear_draft();
        assert_eq!(c.pasted_blob_count(), 0);
        assert!(c.text().is_empty());
    }

    #[test]
    fn idle_placeholder_exposes_command_discovery_without_key_clutter() {
        assert!(COMPOSER_PLACEHOLDER.contains("Message Astra"));
        assert!(COMPOSER_PLACEHOLDER.contains("/ for commands"));
        assert!(!COMPOSER_PLACEHOLDER.contains("Ctrl+E"));
    }

    #[test]
    fn composer_grows_around_multiline_input() {
        let mut composer = ChatComposer::new_ephemeral();
        assert_eq!(composer.desired_height(80), 3);

        composer.set_text("first\nsecond\nthird");
        assert_eq!(composer.desired_height(80), 5);
        assert_eq!(composer.desired_height(0), 0);
    }

    #[test]
    fn framed_composer_shares_render_and_cursor_geometry() {
        let composer = ChatComposer::new_ephemeral();
        let area = Rect::new(2, 3, 42, 3);
        let mut buffer = Buffer::empty(Rect::new(0, 0, 48, 8));
        composer.render(area, &mut buffer, false, None);

        assert_eq!(buffer[(2, 3)].symbol(), "╭");
        assert_eq!(buffer[(43, 3)].symbol(), "╮");
        assert_eq!(buffer[(2, 5)].symbol(), "╰");
        assert_eq!(buffer[(43, 5)].symbol(), "╯");
        assert_eq!(composer.cursor_position(area), Some((5, 4)));
    }

    #[test]
    fn compact_composer_drops_the_frame_before_the_editing_row() {
        let composer = ChatComposer::new_ephemeral();
        let area = Rect::new(0, 0, 3, 2);
        let mut buffer = Buffer::empty(area);
        composer.render(area, &mut buffer, false, None);

        assert_eq!(buffer[(0, 0)].symbol(), "›");
        assert!(
            composer
                .cursor_position(area)
                .is_some_and(|(x, y)| x < area.width && y < area.height)
        );
        assert!(
            !buffer
                .content
                .iter()
                .any(|cell| matches!(cell.symbol(), "╭" | "╮" | "╰" | "╯"))
        );
    }

    #[test]
    fn buffered_search_keys_preserve_selection_until_paste_flush() {
        let mut composer = ChatComposer::new_ephemeral();
        for entry in ["ab older", "abcx\tnewer"] {
            composer.set_text(entry);
            composer.clear_and_submit();
        }

        let now = Instant::now();
        composer.start_history_search(now, &[]);
        composer.handle_paste("ab");
        composer.handle_key_at(
            KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL),
            now,
        );
        assert_eq!(
            composer.history_search.as_ref().unwrap().match_index,
            Some(1)
        );

        composer
            .active_input_mut()
            .force_pending_paste_burst_for_test("c", now);
        for code in [KeyCode::Char('x'), KeyCode::Tab] {
            composer.handle_key_at(KeyEvent::new(code, KeyModifiers::NONE), now);
            assert_eq!(composer.active_input().text(), "ab");
            assert_eq!(
                composer.history_search.as_ref().unwrap().match_index,
                Some(1)
            );
        }

        assert!(composer.flush_pending_paste_at(now));
        assert_eq!(composer.active_input().text(), "abcx\t");
        assert_eq!(
            composer.handle_key_at(
                KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                now + Duration::from_secs(1)
            ),
            ComposerAction::Recall(Vec::new())
        );
        assert_eq!(composer.text(), "abcx\tnewer");
    }
}
