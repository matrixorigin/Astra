use std::cell::RefCell;
use std::ops::Range;
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::{buffer::Buffer, layout::Rect, style::Style};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use super::paste_burst::{BurstDecision, GuardedInput, PasteBurstDetector, PasteTail};

const WORD_SEPARATORS: &str = "`~!@#$%^&*()-=+[{]}\\|;:'\",.<>/?";

// ─── TextArea ───────────────────────────────────────────────────────────────

#[derive(Debug)]
pub(crate) struct TextArea {
    text: String,
    cursor_pos: usize,
    paste_anchor: Option<usize>,
    preferred_col: Option<usize>,
    wrap_cache: RefCell<Option<WrapCache>>,
    kill_buffer: String,
    scroll: u16,
    paste_burst: PasteBurstDetector,
}

#[derive(Debug)]
struct WrapCache {
    width: u16,
    lines: Vec<Range<usize>>,
}

impl TextArea {
    pub fn new() -> Self {
        Self {
            text: String::new(),
            cursor_pos: 0,
            paste_anchor: None,
            preferred_col: None,
            wrap_cache: RefCell::new(None),
            kill_buffer: String::new(),
            scroll: 0,
            paste_burst: PasteBurstDetector::new(),
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.paste_anchor = None;
        self.cursor_pos = 0;
        self.preferred_col = None;
        self.paste_burst.reset_preserving_enter_guard();
        self.invalidate_wrap();
    }

    pub fn set_text(&mut self, text: &str) {
        self.text = text.to_string();
        self.paste_anchor = None;
        self.cursor_pos = self.text.len();
        self.preferred_col = None;
        self.paste_burst.reset_preserving_enter_guard();
        self.invalidate_wrap();
    }

    pub fn take_text(&mut self) -> String {
        self.flush_pending_paste();
        let text = std::mem::take(&mut self.text);
        self.set_text("");
        text
    }

    pub(super) fn flush_pending_paste(&mut self) -> bool {
        self.flush_pending_paste_at(Instant::now())
    }

    pub(super) fn flush_pending_paste_at(&mut self, now: Instant) -> bool {
        if let Some(pending) = self.paste_burst.flush(now) {
            self.insert_str_raw(&pending);
            true
        } else {
            false
        }
    }

    /// Release recomputable layout and excess capacity when an editor is parked.
    pub(super) fn prepare_for_parking(&mut self) -> usize {
        self.flush_pending_paste();
        self.wrap_cache.get_mut().take();
        self.text.shrink_to_fit();
        self.kill_buffer.shrink_to_fit();
        self.paste_burst.shrink_buffer();
        self.text.capacity() + self.kill_buffer.capacity()
    }

    /// Current cursor byte offset within `text()`.
    pub fn cursor_byte(&self) -> usize {
        self.cursor_pos
    }

    pub(super) fn move_to_document_boundary(&mut self, end: bool) {
        self.cursor_pos = if end { self.text.len() } else { 0 };
        self.preferred_col = None;
    }

    pub fn desired_height(&self, width: u16) -> u16 {
        const MAX_ROWS: u16 = 6;
        if let Some(cache) = self
            .wrap_cache
            .borrow()
            .as_ref()
            .filter(|c| c.width == width)
        {
            return cache.lines.len().min(usize::from(MAX_ROWS)) as u16;
        }
        // The frame fit check may measure a width that will never be drawn.
        let mut rows = 0;
        walk_wrap_ranges(&self.text, width, |_| {
            rows += 1;
            rows < MAX_ROWS
        });
        rows
    }

    // ─── Input handling ─────────────────────────────────────────────────

    pub(super) fn flush_paste_burst_at(&mut self, now: Instant) -> bool {
        if let Some(text) = self.paste_burst.flush_if_due(now) {
            self.insert_str_raw(&text);
            true
        } else {
            false
        }
    }

    pub fn paste_burst_active(&self) -> bool {
        self.paste_burst.is_active()
    }

    pub(super) fn was_buffering_at(&self, received_at: Instant) -> bool {
        self.paste_burst.was_buffering_at(received_at)
    }

    pub(super) fn swap_paste_burst(&mut self, other: &mut Self) {
        std::mem::swap(&mut self.paste_burst, &mut other.paste_burst);
    }

    pub(super) fn cancel_pending_paste_at(&mut self, now: Instant) {
        self.paste_burst.cancel(now);
    }

    pub fn paste_burst_tick_ms() -> u64 {
        PasteBurstDetector::recommended_tick_ms()
    }

    #[cfg(test)]
    pub(super) fn force_pending_paste_burst_for_test(&mut self, text: &str, now: Instant) {
        self.paste_burst.force_due_buffer_for_test(text, now);
    }

    /// Stop a stale paste Enter before submission, popup or approval routing.
    pub(super) fn consume_guarded_enter_at(&mut self, now: Instant) -> bool {
        match self.paste_burst.guarded_input(now) {
            Some(GuardedInput::Insert) => {
                let was_active = self.paste_burst.is_active();
                self.flush_pending_paste_at(now);
                // A submitted/cancelled paste has no remaining draft. Its tail must
                // not manufacture one and block an already accepted FIFO handoff.
                if !self.is_empty() || was_active {
                    self.insert_char('\n');
                }
                self.paste_burst
                    .note_guarded_control(now, GuardedInput::Insert);
                true
            }
            Some(GuardedInput::Discard) => {
                self.paste_burst
                    .note_guarded_control(now, GuardedInput::Discard);
                true
            }
            None => false,
        }
    }

    pub(super) fn consume_guarded_tab_at(&mut self, now: Instant) -> bool {
        match self.paste_burst.guarded_input(now) {
            Some(GuardedInput::Insert) => {
                let was_active = self.paste_burst.is_active();
                self.flush_pending_paste_at(now);
                if !self.is_empty() || was_active {
                    self.insert_char('\t');
                }
                self.paste_burst
                    .note_guarded_control(now, GuardedInput::Insert);
                true
            }
            Some(GuardedInput::Discard) => {
                self.paste_burst
                    .note_guarded_control(now, GuardedInput::Discard);
                true
            }
            None => false,
        }
    }

    pub(super) fn paste_input_pending_at(&mut self, now: Instant) -> bool {
        self.paste_burst.guarded_input(now).is_some()
    }

    pub(super) fn plain_paste_input_at(&mut self, now: Instant) -> Option<GuardedInput> {
        self.paste_burst.plain_input(now)
    }

    pub(super) fn release_paste_focus(&mut self) {
        self.paste_burst.release_focus();
    }

    pub(super) fn pending_paste_tail_at(&mut self, now: Instant) -> Option<PasteTail> {
        self.paste_burst.pending_tail(now)
    }

    pub(super) fn discard_paste_tail(&mut self, tail: PasteTail) {
        self.paste_burst.discard_tail(tail);
    }

    /// Report whether the character changed the visible text immediately.
    pub(super) fn insert_key_char_at(&mut self, ch: char, now: Instant) -> bool {
        if matches!(self.paste_burst.on_char(ch, now), BurstDecision::Normal) {
            self.insert_char(ch);
            true
        } else {
            false
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> TextAreaAction {
        self.handle_key_at(key, Instant::now())
    }

    pub(super) fn handle_key_at(&mut self, key: KeyEvent, now: Instant) -> TextAreaAction {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        let alt = key.modifiers.contains(KeyModifiers::ALT);

        let cancel = key.code == KeyCode::Esc || (ctrl && key.code == KeyCode::Char('c'));
        if !cancel
            && (!matches!(key.code, KeyCode::Enter | KeyCode::Char(_))
                || matches!(key.code, KeyCode::Char(c) if ctrl || alt || c.is_control()))
        {
            self.flush_pending_paste_at(now);
        }

        match key.code {
            KeyCode::Enter if shift || alt => {
                self.flush_pending_paste_at(now);
                self.insert_char('\n');
                TextAreaAction::Changed
            }
            KeyCode::Enter => {
                if self.consume_guarded_enter_at(now) {
                    TextAreaAction::Changed
                } else {
                    TextAreaAction::Submit
                }
            }
            KeyCode::Tab if !ctrl && !alt && self.consume_guarded_tab_at(now) => {
                TextAreaAction::Changed
            }

            // Emacs keybindings
            KeyCode::Char('c') if ctrl => TextAreaAction::Cancel,
            KeyCode::Char('d') if ctrl => {
                if self.is_empty() {
                    TextAreaAction::Quit
                } else {
                    self.delete_forward();
                    TextAreaAction::Changed
                }
            }
            KeyCode::Char('a') if ctrl => {
                self.move_to_line_start();
                TextAreaAction::Changed
            }
            KeyCode::Char('e') if ctrl => {
                self.move_to_line_end();
                TextAreaAction::Changed
            }
            KeyCode::Char('k') if ctrl => {
                self.kill_to_end_of_line();
                TextAreaAction::Changed
            }
            KeyCode::Char('u') if ctrl => {
                // Readline convention: kill from cursor back to the
                // start of the current line. Captured into kill_buffer
                // so Ctrl+Y yanks it back.
                self.kill_to_start_of_line();
                TextAreaAction::Changed
            }
            KeyCode::Char('y') if ctrl => {
                self.yank();
                TextAreaAction::Changed
            }
            KeyCode::Char('w') if ctrl => {
                self.delete_backward_word();
                TextAreaAction::Changed
            }

            // Word movement
            KeyCode::Left if ctrl || alt => {
                self.move_word_left();
                TextAreaAction::Changed
            }
            KeyCode::Right if ctrl || alt => {
                self.move_word_right();
                TextAreaAction::Changed
            }
            KeyCode::Char('b') if alt => {
                self.move_word_left();
                TextAreaAction::Changed
            }
            KeyCode::Char('f') if alt => {
                self.move_word_right();
                TextAreaAction::Changed
            }

            KeyCode::Char(c) if c.is_control() => TextAreaAction::Unhandled,

            // Basic editing — route through paste burst detector
            KeyCode::Char(c) if !ctrl && !alt => {
                if self.insert_key_char_at(c, now) {
                    TextAreaAction::Changed
                } else {
                    TextAreaAction::Consumed
                }
            }
            KeyCode::Char(_) => TextAreaAction::Unhandled,
            KeyCode::Backspace => {
                self.delete_backward();
                TextAreaAction::Changed
            }
            KeyCode::Delete => {
                self.delete_forward();
                TextAreaAction::Changed
            }

            // Cursor movement
            KeyCode::Left => {
                self.move_left();
                TextAreaAction::Changed
            }
            KeyCode::Right => {
                self.move_right();
                TextAreaAction::Changed
            }
            KeyCode::Up => TextAreaAction::HistoryPrev,
            KeyCode::Down => TextAreaAction::HistoryNext,
            KeyCode::Home => {
                self.move_to_line_start();
                TextAreaAction::Changed
            }
            KeyCode::End => {
                self.move_to_line_end();
                TextAreaAction::Changed
            }
            _ => TextAreaAction::Unhandled,
        }
    }

    // ─── Text mutation ──────────────────────────────────────────────────

    /// Keep a deferred paste before subsequent input at the same position.
    pub(super) fn mark_paste_position(&mut self) {
        self.flush_pending_paste();
        self.paste_burst.release_focus();
        self.paste_anchor = Some(self.cursor_pos);
    }

    pub(super) fn take_paste_position(&mut self) -> Option<usize> {
        self.paste_anchor.take()
    }

    fn insert_char(&mut self, c: char) {
        self.insert_str_raw(c.encode_utf8(&mut [0; 4]));
    }

    pub(super) fn insert_str(&mut self, s: &str) {
        self.flush_pending_paste();
        // Explicit text insertion (bracketed paste or yank) starts a new
        // input gesture; it cannot be the tail of earlier unbracketed keys.
        self.paste_burst.release_focus();
        self.insert_str_raw(s);
    }

    fn insert_str_raw(&mut self, s: &str) {
        self.insert_at(self.cursor_pos, s);
    }

    pub(super) fn insert_at(&mut self, position: usize, s: &str) {
        self.text.insert_str(position, s);
        if let Some(anchor) = &mut self.paste_anchor
            && position < *anchor
        {
            *anchor += s.len();
        }
        if position <= self.cursor_pos {
            self.cursor_pos += s.len();
        }
        self.preferred_col = None;
        self.invalidate_wrap();
    }

    fn delete_backward(&mut self) {
        if self.cursor_pos == 0 {
            return;
        }
        let prev = self.prev_grapheme_boundary(self.cursor_pos);
        self.delete_range(prev..self.cursor_pos);
    }

    fn delete_forward(&mut self) {
        if self.cursor_pos >= self.text.len() {
            return;
        }
        let next = self.next_grapheme_boundary(self.cursor_pos);
        self.delete_range(self.cursor_pos..next);
    }

    fn delete_range(&mut self, range: Range<usize>) {
        self.cursor_pos = range.start;
        if let Some(anchor) = &mut self.paste_anchor {
            *anchor -= anchor.saturating_sub(range.start).min(range.len());
        }
        self.text.drain(range);
        self.preferred_col = None;
        self.invalidate_wrap();
    }

    fn kill_to_start_of_line(&mut self) {
        let line_start = self.text[..self.cursor_pos]
            .rfind('\n')
            .map(|i| i + 1)
            .unwrap_or(0);
        if line_start == self.cursor_pos {
            return;
        }
        self.kill_buffer = self.text[line_start..self.cursor_pos].to_string();
        self.delete_range(line_start..self.cursor_pos);
    }

    fn kill_to_end_of_line(&mut self) {
        let line_end = self.text[self.cursor_pos..]
            .find('\n')
            .map(|i| self.cursor_pos + i)
            .unwrap_or(self.text.len());

        // At EOL kill the newline as well.
        let end = if line_end == self.cursor_pos && line_end < self.text.len() {
            line_end + 1
        } else {
            line_end
        };
        self.kill_buffer = self.text[self.cursor_pos..end].to_string();
        self.delete_range(self.cursor_pos..end);
    }

    fn yank(&mut self) {
        if self.kill_buffer.is_empty() {
            return;
        }
        let kb = self.kill_buffer.clone();
        self.insert_str(&kb);
    }

    fn delete_backward_word(&mut self) {
        if self.cursor_pos == 0 {
            return;
        }
        let target = self.beginning_of_previous_word();
        self.kill_buffer = self.text[target..self.cursor_pos].to_string();
        self.delete_range(target..self.cursor_pos);
    }

    // ─── Cursor movement ────────────────────────────────────────────────

    fn move_left(&mut self) {
        if self.cursor_pos > 0 {
            self.cursor_pos = self.prev_grapheme_boundary(self.cursor_pos);
            self.preferred_col = None;
        }
    }

    fn move_right(&mut self) {
        if self.cursor_pos < self.text.len() {
            self.cursor_pos = self.next_grapheme_boundary(self.cursor_pos);
            self.preferred_col = None;
        }
    }

    fn move_to_line_start(&mut self) {
        let line_start = self.text[..self.cursor_pos]
            .rfind('\n')
            .map(|i| i + 1)
            .unwrap_or(0);
        self.cursor_pos = line_start;
        self.preferred_col = None;
    }

    fn move_to_line_end(&mut self) {
        let line_end = self.text[self.cursor_pos..]
            .find('\n')
            .map(|i| self.cursor_pos + i)
            .unwrap_or(self.text.len());
        self.cursor_pos = line_end;
        self.preferred_col = None;
    }

    fn move_word_left(&mut self) {
        self.cursor_pos = self.beginning_of_previous_word();
        self.preferred_col = None;
    }

    fn move_word_right(&mut self) {
        self.cursor_pos = self.end_of_next_word();
        self.preferred_col = None;
    }

    // ─── Word boundary helpers ──────────────────────────────────────────

    fn beginning_of_previous_word(&self) -> usize {
        if self.cursor_pos == 0 {
            return 0;
        }
        let before = &self.text[..self.cursor_pos];
        // Skip trailing whitespace
        let trimmed_end = before
            .char_indices()
            .rev()
            .find(|(_, c)| !c.is_whitespace())
            .map(|(i, _)| {
                i + self.text[i..]
                    .chars()
                    .next()
                    .map(|c| c.len_utf8())
                    .unwrap_or(0)
            })
            .unwrap_or(0);

        if trimmed_end == 0 {
            return 0;
        }

        let search_slice = &self.text[..trimmed_end];
        // Find start of word (scan backward for whitespace or separator boundary)
        let mut pos = trimmed_end;
        let last_char = search_slice.chars().last().unwrap_or(' ');
        let is_sep = WORD_SEPARATORS.contains(last_char);

        for (i, c) in search_slice.char_indices().rev() {
            if c.is_whitespace() {
                pos = i + c.len_utf8();
                break;
            }
            if is_sep != WORD_SEPARATORS.contains(c) {
                pos = i + c.len_utf8();
                break;
            }
            pos = i;
        }
        pos
    }

    fn end_of_next_word(&self) -> usize {
        if self.cursor_pos >= self.text.len() {
            return self.text.len();
        }
        let after = &self.text[self.cursor_pos..];
        // Skip leading whitespace
        let skip_ws = after
            .char_indices()
            .find(|(_, c)| !c.is_whitespace())
            .map(|(i, _)| i)
            .unwrap_or(after.len());

        let search_start = self.cursor_pos + skip_ws;
        if search_start >= self.text.len() {
            return self.text.len();
        }

        let search_slice = &self.text[search_start..];
        let first_char = search_slice.chars().next().unwrap_or(' ');
        let is_sep = WORD_SEPARATORS.contains(first_char);

        for (i, c) in search_slice.char_indices().skip(1) {
            if c.is_whitespace() {
                return search_start + i;
            }
            if is_sep != WORD_SEPARATORS.contains(c) {
                return search_start + i;
            }
        }
        self.text.len()
    }

    // ─── Grapheme boundary helpers ──────────────────────────────────────

    fn prev_grapheme_boundary(&self, pos: usize) -> usize {
        let before = &self.text[..pos];
        before
            .grapheme_indices(true)
            .next_back()
            .map(|(i, _)| i)
            .unwrap_or(0)
    }

    fn next_grapheme_boundary(&self, pos: usize) -> usize {
        let after = &self.text[pos..];
        after
            .grapheme_indices(true)
            .nth(1)
            .map(|(i, _)| pos + i)
            .unwrap_or(self.text.len())
    }

    // ─── Wrap cache ─────────────────────────────────────────────────────

    fn invalidate_wrap(&self) {
        *self.wrap_cache.borrow_mut() = None;
    }

    fn wrapped_lines(&self, width: u16) -> Vec<Range<usize>> {
        {
            let cache = self.wrap_cache.borrow();
            if let Some(ref c) = *cache {
                if c.width == width {
                    return c.lines.clone();
                }
            }
        }

        let mut lines = Vec::new();
        walk_wrap_ranges(&self.text, width, |range| {
            lines.push(range);
            true
        });

        *self.wrap_cache.borrow_mut() = Some(WrapCache {
            width,
            lines: lines.clone(),
        });

        lines
    }

    fn wrapped_line_index(&self, lines: &[Range<usize>], byte_pos: usize) -> usize {
        for (i, range) in lines.iter().enumerate() {
            if byte_pos < range.end
                || (byte_pos == range.end
                    && lines.get(i + 1).is_none_or(|next| next.start > range.end))
                || i + 1 == lines.len()
            {
                return i;
            }
        }
        0
    }

    /// Move the caret to an adjacent displayed row, preserving its preferred column.
    pub(super) fn move_vertical(&mut self, down: bool, width: u16) {
        let width = width.max(1);
        let lines = self.wrapped_lines(width);
        let (current, current_column) = self.cursor_visual_position(&lines, width);
        let target = if down {
            current.checked_add(1).filter(|index| *index < lines.len())
        } else {
            current.checked_sub(1)
        };
        let Some(target) = target else { return };
        let column = self.preferred_col.unwrap_or(current_column);
        self.preferred_col = Some(column);
        let range = &lines[target];
        let mut used = 0;
        self.cursor_pos = range.start;
        for (offset, grapheme) in self.text[range.clone()].grapheme_indices(true) {
            used += grapheme_width(grapheme, used, usize::from(width));
            if used > column {
                break;
            }
            self.cursor_pos = range.start + offset + grapheme.len();
        }
        // A soft-wrap boundary belongs to the following displayed row.
        if self.cursor_pos == range.end
            && lines
                .get(target + 1)
                .is_some_and(|next| next.start == range.end)
        {
            self.cursor_pos = self.prev_grapheme_boundary(self.cursor_pos);
        }
    }

    // ─── Rendering ──────────────────────────────────────────────────────

    pub fn render(&self, area: Rect, buf: &mut Buffer) {
        if area.width == 0 || area.height == 0 {
            return;
        }

        let lines = self.wrapped_lines(area.width);
        let max_rows = area.height as usize;

        let (cursor_line, _) = self.cursor_visual_position(&lines, area.width);
        let scroll = if cursor_line >= self.scroll as usize + max_rows {
            cursor_line - max_rows + 1
        } else if (self.scroll as usize) > cursor_line {
            cursor_line
        } else {
            self.scroll as usize
        };

        for (row, line_idx) in (scroll..lines.len()).enumerate() {
            if row >= max_rows {
                break;
            }
            let range = &lines[line_idx];
            let end = range.end.min(self.text.len());
            let slice = &self.text[range.start..end];
            let y = area.y + row as u16;
            let mut display = String::new();
            let mut column = 0;
            for grapheme in slice.graphemes(true) {
                let cells = grapheme_width(grapheme, column, usize::from(area.width));
                if grapheme == "\t" {
                    display.push_str(&" ".repeat(cells));
                } else {
                    display.push_str(grapheme);
                }
                column += cells;
            }
            buf.set_stringn(
                area.x,
                y,
                display,
                usize::from(area.width),
                Style::default(),
            );
        }
    }

    pub fn cursor_position(&self, area: Rect) -> Option<(u16, u16)> {
        if area.width == 0 || area.height == 0 {
            return None;
        }

        let lines = self.wrapped_lines(area.width);
        let max_rows = area.height as usize;

        let (cursor_line, display_col) = self.cursor_visual_position(&lines, area.width);
        let scroll = if cursor_line >= self.scroll as usize + max_rows {
            cursor_line - max_rows + 1
        } else if (self.scroll as usize) > cursor_line {
            cursor_line
        } else {
            self.scroll as usize
        };

        let visible_row = cursor_line.checked_sub(scroll)?;
        if visible_row >= max_rows {
            return None;
        }

        Some((area.x + display_col as u16, area.y + visible_row as u16))
    }

    fn cursor_visual_position(&self, lines: &[Range<usize>], width: u16) -> (usize, usize) {
        let line = self.wrapped_line_index(lines, self.cursor_pos);
        let mut column = 0;
        for grapheme in self.text[lines[line].start..self.cursor_pos].graphemes(true) {
            column += grapheme_width(grapheme, column, usize::from(width));
        }
        if column >= usize::from(width) {
            if lines
                .get(line + 1)
                .is_some_and(|next| next.start == lines[line].end)
            {
                return (line + 1, 0);
            }
            column = usize::from(width).saturating_sub(1);
        }
        (line, column)
    }
}

// ─── Wrap computation ───────────────────────────────────────────────────────

fn walk_wrap_ranges(text: &str, width: u16, mut visit: impl FnMut(Range<usize>) -> bool) {
    let width = usize::from(width);
    if width == 0 {
        visit(0..text.len());
        return;
    }

    let mut line_start = 0;
    for logical_line in text.split('\n') {
        let mut row_start = line_start;
        let mut column = 0;
        for (offset, grapheme) in logical_line.grapheme_indices(true) {
            let end = line_start + offset;
            let mut cells = grapheme_width(grapheme, column, width);
            if column + cells > width && column > 0 {
                if !visit(row_start..end) {
                    return;
                }
                row_start = end;
                column = 0;
                cells = grapheme_width(grapheme, column, width);
            }
            column += cells;
        }
        let end = line_start + logical_line.len();
        if !visit(row_start..end) {
            return;
        }
        // A caret after a full visual row still needs an insertion point,
        // including just before a hard newline.
        if column >= width && !visit(end..end) {
            return;
        }
        line_start = end + 1;
    }
}

fn grapheme_width(grapheme: &str, column: usize, width: usize) -> usize {
    if grapheme == "\t" {
        (8 - column % 8).min(width)
    } else {
        UnicodeWidthStr::width(grapheme)
    }
}

// ─── Actions ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextAreaAction {
    Changed,
    Submit,
    Cancel,
    Quit,
    HistoryPrev,
    HistoryNext,
    Consumed,
    Unhandled,
}

#[cfg(test)]
mod tests {
    #[test]
    fn vertical_editor_navigation_preserves_columns_and_graphemes() {
        let mut area = super::TextArea::new();
        area.set_text("abcd\n你\nabcdef");
        area.move_vertical(false, 80);
        assert_eq!(area.cursor_byte(), "abcd\n你".len());
        area.move_vertical(false, 80);
        assert_eq!(area.cursor_byte(), 4);
        area.move_vertical(true, 80);
        area.move_vertical(true, 80);
        assert_eq!(area.cursor_byte(), area.text().len());
        area.set_text("abcdef");
        area.move_vertical(false, 3);
        assert_eq!(area.cursor_byte(), 3);
        assert!(area.text().is_char_boundary(area.cursor_byte()));
        assert_eq!(
            area.handle_key(crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Up,
                crossterm::event::KeyModifiers::NONE,
            )),
            super::TextAreaAction::HistoryPrev
        );
    }
    use super::*;

    #[test]
    fn measuring_an_alternate_width_keeps_the_painted_wrap_cache() {
        let mut area = TextArea::new();
        area.set_text(&"draft with tabs\t and wide glyphs 数据\r\n".repeat(100));
        let lines = area.wrapped_lines(78);
        assert!(lines.len() > 6);
        assert_eq!(area.desired_height(76), 6);
        assert_eq!(area.wrap_cache.borrow().as_ref().unwrap().width, 78);
        assert_eq!(area.wrapped_lines(78), lines);
    }

    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use std::time::Duration;

    #[test]
    fn full_width_caret_wraps_and_tracks_resize_without_changing_text() {
        let mut textarea = TextArea::new();
        textarea.set_text("你好ab");
        let rect = Rect::new(2, 0, 6, 2);
        assert_eq!(textarea.desired_height(rect.width), 2);
        assert_eq!(textarea.cursor_position(rect), Some((2, 1)));
        let mut buffer = Buffer::empty(Rect::new(0, 0, 8, 2));
        textarea.render(rect, &mut buffer);
        assert_eq!(buffer[(2, 0)].symbol(), "你");
        assert_eq!(buffer[(4, 0)].symbol(), "好");
        assert_eq!(buffer[(7, 0)].symbol(), "b");
        textarea.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        assert_eq!(textarea.cursor_position(rect), Some((7, 0)));
        textarea.handle_key(KeyEvent::new(KeyCode::Right, KeyModifiers::NONE));
        assert_eq!(
            textarea.cursor_position(Rect::new(2, 0, 7, 2)),
            Some((8, 0))
        );
        assert_eq!(
            textarea.cursor_position(Rect::new(2, 0, 6, 1)),
            Some((2, 0))
        );
        assert_eq!(textarea.cursor_position(Rect::new(0, 0, 6, 0)), None);
        assert_eq!(textarea.text(), "你好ab");
    }

    #[test]
    fn pasted_tabs_are_visible_and_keep_the_original_bytes() {
        let mut textarea = TextArea::new();
        textarea.set_text("a\tb");
        let rect = Rect::new(0, 0, 12, 2);
        let mut buffer = Buffer::empty(rect);
        textarea.render(rect, &mut buffer);
        assert_eq!(buffer[(0, 0)].symbol(), "a");
        assert_eq!(buffer[(8, 0)].symbol(), "b");
        assert_eq!(textarea.cursor_position(rect), Some((9, 0)));
        assert_eq!(textarea.take_text(), "a\tb");
    }

    #[test]
    fn full_hard_line_end_and_next_line_start_are_distinct_cursor_positions() {
        let mut textarea = TextArea::new();
        textarea.set_text("abc\ndef");
        textarea.handle_key(KeyEvent::new(KeyCode::Home, KeyModifiers::NONE));
        let area = Rect::new(0, 0, 3, 4);
        assert_eq!(textarea.cursor_byte(), 4);
        assert_eq!(textarea.cursor_position(area), Some((0, 2)));
        textarea.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        assert_eq!(textarea.cursor_byte(), 3);
        assert_eq!(textarea.cursor_position(area), Some((0, 1)));
        assert_eq!(
            textarea.cursor_position(Rect::new(0, 0, 4, 4)),
            Some((3, 0))
        );
        textarea.handle_key(KeyEvent::new(KeyCode::Right, KeyModifiers::NONE));
        assert_eq!(textarea.cursor_position(area), Some((0, 2)));
        assert_eq!(
            textarea.cursor_position(Rect::new(0, 0, 4, 4)),
            Some((0, 1))
        );
        textarea.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        textarea.insert_str("X");
        assert_eq!(textarea.text(), "abcX\ndef");
    }

    #[test]
    fn parking_flushes_buffered_paste_without_changing_the_editor() {
        let mut textarea = TextArea::new();
        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("中文", Instant::now());
        let bytes = textarea.prepare_for_parking();
        assert_eq!(textarea.text(), "start中文");
        assert_eq!(textarea.cursor_byte(), textarea.text().len());
        assert!(bytes >= textarea.text().len());
        assert!(!textarea.paste_burst_active());
    }

    #[test]
    fn guarded_enter_consumes_empty_tails_and_preserves_real_drafts() {
        for (draft, active, expected) in [
            ("", false, ""),
            (" ", false, " \n"),
            ("\n", false, "\n\n"),
            ("recovered", false, "recovered\n"),
            ("", true, "pending\n"),
        ] {
            let mut textarea = TextArea::new();
            textarea.set_text(draft);
            textarea.force_pending_paste_burst_for_test("pending", Instant::now());
            if !active {
                textarea.paste_burst.reset_preserving_enter_guard();
            }
            assert!(textarea.consume_guarded_enter_at(Instant::now()));
            assert_eq!(textarea.text(), expected);
            assert!(!textarea.paste_burst_active());
        }
        let mut textarea = TextArea::new();
        textarea.force_pending_paste_burst_for_test("accepted", Instant::now());
        textarea.clear();
        assert!(textarea.consume_guarded_enter_at(Instant::now()));
        assert_eq!(textarea.text(), "");
        textarea.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT));
        assert_eq!(
            textarea.text(),
            "\n",
            "explicit newline remains a real draft"
        );

        // Expiration resumes the original Enter path, without sleeps.
        let expired = Instant::now() - Duration::from_secs(1);
        textarea.force_pending_paste_burst_for_test("past", expired);
        textarea.paste_burst.flush(expired);
        textarea.set_text("fresh draft");
        assert_eq!(
            textarea.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            TextAreaAction::Submit
        );
        assert_eq!(textarea.text(), "fresh draft");
    }

    #[test]
    fn buffered_paste_precedes_newline_cursor_movement_and_next_paste() {
        let mut textarea = TextArea::new();
        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("中文", Instant::now());
        assert_eq!(
            textarea.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            TextAreaAction::Changed
        );
        textarea.flush_pending_paste();
        assert_eq!(textarea.text(), "start中文\n");

        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("中文", Instant::now());
        textarea.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT));
        assert_eq!(textarea.text(), "start中文\n");

        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("ab", Instant::now());
        textarea.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::NONE));
        textarea.insert_str("X");
        textarea.flush_pending_paste();
        assert_eq!(textarea.text(), "startaXb");

        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("ab", Instant::now());
        textarea.handle_key(KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE));
        assert_eq!(textarea.text(), "starta");

        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("first", Instant::now());
        textarea.insert_str("second");
        textarea.flush_pending_paste();
        assert_eq!(textarea.text(), "startfirstsecond");

        textarea.set_text("start");
        textarea.force_pending_paste_burst_for_test("first", Instant::now());
        textarea.handle_key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));
        assert_eq!(textarea.text(), "start");
        textarea.flush_pending_paste();
        assert_eq!(textarea.text(), "startfirstx");
    }

    #[test]
    fn clear_resets_pending_paste_burst_state() {
        let mut textarea = TextArea::new();
        let t0 = Instant::now();
        textarea.paste_burst.on_char('a', t0);
        textarea
            .paste_burst
            .on_char('b', t0 + Duration::from_millis(2));
        textarea
            .paste_burst
            .on_char('c', t0 + Duration::from_millis(4));
        assert!(textarea.paste_burst_active());

        textarea.clear();

        assert!(!textarea.paste_burst_active());
        assert!(!textarea.flush_paste_burst_at(Instant::now()));
        assert_eq!(textarea.text(), "");
    }

    #[test]
    fn raw_control_chars_are_not_inserted_into_text() {
        let mut textarea = TextArea::new();
        let action = textarea.handle_key(KeyEvent::new(KeyCode::Char('\u{3}'), KeyModifiers::NONE));

        assert_eq!(action, TextAreaAction::Unhandled);
        assert_eq!(textarea.text(), "");
    }

    #[test]
    fn ctrl_e_keeps_its_composer_line_end_contract() {
        let mut textarea = TextArea::new();
        textarea.set_text("first line\nsecond line");

        textarea.handle_key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::CONTROL));
        assert_eq!(textarea.cursor_byte(), "first line\n".len());

        assert_eq!(
            textarea.handle_key(KeyEvent::new(KeyCode::Char('e'), KeyModifiers::CONTROL)),
            TextAreaAction::Changed
        );
        assert_eq!(textarea.cursor_byte(), "first line\nsecond line".len());
    }
}
