use std::collections::VecDeque;
use std::io::{self, IsTerminal, Stdout, stdout};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::markdown_render::MarkdownRow;
use crossterm::{
    SynchronizedUpdate, cursor,
    event::{
        DisableBracketedPaste, EnableBracketedPaste, KeyboardEnhancementFlags,
        PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
    },
    execute, queue,
    style::Print,
    terminal::{
        EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
        is_raw_mode_enabled,
    },
};
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::text::Line;
use std::io::Write;
use std::time::{Duration, Instant};

use super::custom_terminal;
use super::event::TuiEventStream;
use super::frame_requester::FrameRequester;
use super::history_cell::{HistoryCell, assistant::AssistantCell};
use super::render::line_utils::{history_cell_rows_for_terminal, sanitize_lines_for_terminal};

pub(crate) type CustomTerminal = custom_terminal::Terminal<CrosstermBackend<Stdout>>;

/// Only disambiguates otherwise-plain-Enter-shaped combinations (e.g.
/// Shift+Enter, Ctrl+Enter) instead of the fuller Kitty flag set. The
/// composer's own key handling already expects modifiers on Enter
/// (`bottom_pane/textarea.rs`); a legacy terminal simply never reports them
/// without this. Deliberately avoids `REPORT_EVENT_TYPES` and
/// `REPORT_ALTERNATE_KEYS`, which would also start delivering key-release
/// events and shifted-character codepoints the rest of the input pipeline
/// does not expect.
const KEYBOARD_ENHANCEMENT_FLAGS: KeyboardEnhancementFlags =
    KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES;

/// OSC 0 updates both the terminal tab and window title. Control characters
/// are removed so a display name cannot inject terminal escape sequences.
fn write_session_title(writer: &mut impl Write, name: Option<&str>) -> io::Result<()> {
    let title: String = name
        .unwrap_or_default()
        .chars()
        .filter(|character| !character.is_control())
        .collect();
    writer.write_all(format!("\x1b]0;{title}\x1b\\").as_bytes())?;
    writer.flush()
}

static SESSION_TITLE_OWNED: AtomicBool = AtomicBool::new(false);

/// Preserve a pre-existing title until Astra writes a named session title.
/// Once owned, clearing the name also clears the title; releasing an already
/// unowned title is deliberately a no-op.
fn update_session_title(
    writer: &mut impl Write,
    name: Option<&str>,
    owned: &mut bool,
) -> io::Result<()> {
    match name {
        Some(_) => {
            write_session_title(writer, name)?;
            *owned = true;
        }
        None if *owned => {
            write_session_title(writer, None)?;
            *owned = false;
        }
        None => {}
    }
    Ok(())
}

/// Update the title only for an interactive terminal. Redirected stdout must
/// remain free of terminal control sequences.
pub(crate) fn set_session_title(name: Option<&str>) {
    let mut output = stdout();
    if !output.is_terminal() {
        return;
    }
    let mut owned = SESSION_TITLE_OWNED.load(Ordering::Acquire);
    let result = update_session_title(&mut output, name, &mut owned);
    SESSION_TITLE_OWNED.store(owned, Ordering::Release);
    if let Err(error) = result {
        tracing::debug!(%error, "failed to update terminal session title");
    }
}

fn release_session_title() {
    set_session_title(None);
}

/// Whether Astra currently owns an outstanding `PushKeyboardEnhancementFlags`
/// entry -- a fact distinct from whether the terminal *supports* the
/// protocol at all. The Kitty protocol's push/pop is a stack, not an
/// idempotent toggle like bracketed paste: a parent program (tmux, an outer
/// shell) may already have its own entry pushed before Astra starts, and
/// popping when Astra never pushed -- or popping twice for one push --
/// removes that entry instead of being a no-op. Every push/pop site in this
/// file goes through `push_keyboard_enhancement`/
/// `pop_keyboard_enhancement_if_owned` so ownership is consumed exactly
/// once no matter which cleanup path runs first: the panic hook, the early
/// `RawModeGuard`, `with_restored`, or the final `Drop`.
static KEYBOARD_ENHANCEMENT_PUSHED: AtomicBool = AtomicBool::new(false);

fn push_keyboard_enhancement() -> io::Result<()> {
    execute!(
        stdout(),
        PushKeyboardEnhancementFlags(KEYBOARD_ENHANCEMENT_FLAGS)
    )?;
    // Only mark ownership after the write actually succeeds, so a failed
    // push (e.g. a broken pipe) never causes an unpaired pop later.
    KEYBOARD_ENHANCEMENT_PUSHED.store(true, Ordering::Release);
    Ok(())
}

/// Unlike `DisableBracketedPaste`, this only ever writes the escape sequence
/// if Astra's own push is still outstanding; the `swap` ensures a
/// concurrent/repeated call consumes it exactly once. Propagates the write's
/// own error for callers in a normal fallible path (`with_restored`) that
/// already propagate the surrounding raw-mode/bracketed-paste calls instead
/// of swallowing them.
fn pop_keyboard_enhancement_if_owned_fallible() -> io::Result<()> {
    if KEYBOARD_ENHANCEMENT_PUSHED.swap(false, Ordering::AcqRel) {
        execute!(stdout(), PopKeyboardEnhancementFlags)?;
    }
    Ok(())
}

/// Best-effort wrapper for cleanup paths (Drop, the panic hook, the early
/// `RawModeGuard`) that cannot propagate an error and already treat the rest
/// of their own terminal-mode teardown the same way.
fn pop_keyboard_enhancement_if_owned() {
    let _ = pop_keyboard_enhancement_if_owned_fallible();
}

pub(crate) struct TerminalGuard {
    pub terminal: CustomTerminal,
    pending_history: VecDeque<PendingHistory>,
    workspace: Option<WorkspaceScreen>,
    is_zellij: bool,
    tmux_min_width: Option<u16>,
    pub(crate) resize_pending: Arc<AtomicBool>,
    pub(crate) alternate_screen: Arc<AtomicBool>,
    clear_viewport_from: Option<u16>,
    clipped_reflow_below_cursor: Option<u16>,
    unreconciled_width: bool,
    inline_recovery_deadline: Option<Instant>,
    /// Scrollback is deliberately drained over several frames for very long
    /// replies. This keeps terminal writes from monopolising the same event
    /// loop that owns keyboard input and the composer.
    history_drain_requester: Option<FrameRequester>,
    /// Set once from the startup capability query and never changed. Gates
    /// every `PushKeyboardEnhancementFlags` call; `Pop` is issued best-effort
    /// regardless, matching how `DisableBracketedPaste` is already handled
    /// in this file.
    keyboard_enhancement_supported: bool,
}

struct WorkspaceScreen {
    inline: custom_terminal::InlineScreen,
    resized: bool,
}

// A terminal write can block on a slow terminal emulator or remote PTY. Keep
// each interactive draw intentionally small; the frame requester drains the
// rest without requiring a keypress.
const MAX_HISTORY_LINES_PER_DRAW: usize = 16;
const MAX_HISTORY_CHARS_PER_DRAW: usize = 4 * 1024;
const MAX_LAZY_ASSISTANT_LINES_PER_BATCH: usize = 8;

enum PendingHistory {
    Lines {
        lines: VecDeque<MarkdownRow>,
        trusted_links: bool,
    },
    Assistant(QueuedAssistantHistory),
}

struct QueuedAssistantHistory {
    cell: Arc<dyn HistoryCell>,
    width: u16,
    next_line: usize,
    /// Final Markdown layout runs on the blocking pool. Until it is ready the
    /// queue remains ordered but must not make the input/render loop wait.
    layout_preparing: Arc<AtomicBool>,
    rendered_complete: bool,
    pending_separators: usize,
    ready: VecDeque<MarkdownRow>,
}

/// Guarantees that a completed blocking layout cannot leave the ordered
/// scrollback queue permanently waiting, including if the renderer panics.
struct LayoutPreparationWake {
    preparing: Arc<AtomicBool>,
    requester: Option<FrameRequester>,
}

impl Drop for LayoutPreparationWake {
    fn drop(&mut self) {
        self.preparing.store(false, Ordering::Release);
        if let Some(requester) = self.requester.as_ref() {
            requester.schedule_frame();
        }
    }
}

struct RawModeGuard;
impl Drop for RawModeGuard {
    fn drop(&mut self) {
        pop_keyboard_enhancement_if_owned();
        let _ = disable_raw_mode();
        let _ = execute!(stdout(), DisableBracketedPaste, cursor::Show);
    }
}

impl TerminalGuard {
    pub fn init(keyboard_enhancement_supported: bool) -> io::Result<Self> {
        static PANIC_HOOK_INSTALLED: std::sync::Once = std::sync::Once::new();
        PANIC_HOOK_INSTALLED.call_once(|| {
            let original_hook = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |panic_info| {
                pop_keyboard_enhancement_if_owned();
                let _ = disable_raw_mode();
                let _ = execute!(stdout(), DisableBracketedPaste, cursor::Show);
                original_hook(panic_info);
            }));
        });

        enable_raw_mode()?;
        // Construct the rollback guard before the push, not after: if the
        // push succeeds but the very next fallible write (bracketed paste)
        // does not, returning via `?` below must still run RawModeGuard's
        // Drop so that successful push is not left unpaired forever.
        let early_guard = RawModeGuard;
        if keyboard_enhancement_supported {
            push_keyboard_enhancement()?;
        }
        execute!(stdout(), EnableBracketedPaste)?;

        let backend = CrosstermBackend::new(stdout());
        let mut terminal = CustomTerminal::with_options(backend)?;
        // Startup diagnostics and the banner are printed before the TUI takes
        // ownership of the terminal.  A terminal that reports its cursor at
        // the origin cannot safely preserve that inline output: the first
        // viewport would overwrite only changed cells and leave stale
        // characters behind.  Clear that ambiguous origin case once, while
        // retaining the normal inline banner for terminals that report a
        // non-zero cursor row.
        if terminal.viewport_area.top() == 0 {
            terminal.clear_visible_screen()?;
        }

        let is_zellij = std::env::var("ZELLIJ_SESSION_NAME").is_ok();
        let guard = Self {
            terminal,
            pending_history: VecDeque::new(),
            workspace: None,
            is_zellij,
            tmux_min_width: None,
            resize_pending: Arc::new(AtomicBool::new(false)),
            alternate_screen: Arc::new(AtomicBool::new(false)),
            clear_viewport_from: None,
            clipped_reflow_below_cursor: None,
            unreconciled_width: false,
            inline_recovery_deadline: None,
            history_drain_requester: None,
            keyboard_enhancement_supported,
        };
        // Tell display_sixel the TUI owns the terminal, so it queues images for
        // the event loop to blit on a paused screen instead of writing bytes the
        // render loop would paint over. Cleared in Drop.
        astra_tools::display_sixel::set_tui_active(true);
        // Startup queried DA1 together with terminal colors through crossterm.
        // Do not open another reader here: it could consume keys or late OSC replies.
        std::mem::forget(early_guard);
        Ok(guard)
    }

    /// Restore the TUI input contract if a slash fallback, tool path, or
    /// platform quirk left the terminal in cooked mode. Without this,
    /// subsequent `/` and Ctrl-C keystrokes are echoed by the terminal
    /// driver instead of reaching crossterm as key events.
    pub fn ensure_tui_modes(&mut self) -> io::Result<()> {
        let raw = is_raw_mode_enabled()?;
        if !raw {
            enable_raw_mode()?;
            if self.keyboard_enhancement_supported {
                push_keyboard_enhancement()?;
            }
            execute!(stdout(), EnableBracketedPaste)?;
        }
        Ok(())
    }

    pub fn queue_history_lines(&mut self, lines: Vec<Line<'static>>) {
        let lines = sanitize_lines_for_terminal(lines);
        if !lines.is_empty() {
            self.pending_history.push_back(PendingHistory::Lines {
                lines: lines.into_iter().map(MarkdownRow::from).collect(),
                trusted_links: false,
            });
        }
    }

    /// Queue committed cells without eagerly expanding a final assistant
    /// response. The cell remains immutable in `ChatWidget`; this queue only
    /// owns presentation progress and can yield back to keyboard handling
    /// between small scrollback batches.
    pub fn queue_history_cells(&mut self, cells: Vec<Arc<dyn HistoryCell>>, width: u16) {
        for (index, cell) in cells.iter().enumerate() {
            let next = cells.get(index + 1).map(|next| next.as_ref());
            let separators = super::history_cell::separator_rows_after(cell.as_ref(), next);
            if let Some(assistant) = cell.as_any_ref().downcast_ref::<AssistantCell>()
                && !cell.is_live()
            {
                let layout_preparing = self.prepare_assistant_history_layout(
                    Arc::clone(cell),
                    assistant.has_scrollback_layout(width),
                    width,
                );
                self.pending_history
                    .push_back(PendingHistory::Assistant(QueuedAssistantHistory {
                        cell: Arc::clone(cell),
                        width,
                        next_line: 0,
                        layout_preparing,
                        rendered_complete: false,
                        pending_separators: separators,
                        ready: VecDeque::new(),
                    }));
                continue;
            }

            let trusted_links = cell
                .as_any_ref()
                .is::<super::history_cell::system::SystemCell>();
            let mut lines = history_cell_rows_for_terminal(cell.as_ref(), width);
            lines.extend(std::iter::repeat_n(
                MarkdownRow::from(Line::default()),
                separators,
            ));
            if !lines.is_empty() {
                self.pending_history.push_back(PendingHistory::Lines {
                    lines: lines.into(),
                    trusted_links,
                });
            }
        }
    }

    pub fn set_history_drain_requester(&mut self, requester: FrameRequester) {
        self.history_drain_requester = Some(requester);
    }

    fn prepare_assistant_history_layout(
        &self,
        cell: Arc<dyn HistoryCell>,
        layout_is_ready: bool,
        width: u16,
    ) -> Arc<AtomicBool> {
        let preparing = Arc::new(AtomicBool::new(false));
        if layout_is_ready {
            return preparing;
        }
        let Some(handle) = tokio::runtime::Handle::try_current().ok() else {
            // Non-interactive callers and narrowly-scoped tests do not always
            // own a Tokio runtime. They retain the correct synchronous path;
            // the interactive TUI always has one and never reaches it.
            return preparing;
        };
        let requester = self.history_drain_requester.clone();
        preparing.store(true, Ordering::Release);
        let completion = LayoutPreparationWake {
            preparing: Arc::clone(&preparing),
            requester,
        };
        handle.spawn_blocking(move || {
            let _completion = completion;
            if let Some(assistant) = cell.as_any_ref().downcast_ref::<AssistantCell>() {
                assistant.prepare_scrollback_layout(width);
            }
        });
        preparing
    }

    pub fn reconcile_resize(
        &mut self,
        cursor: Option<(u16, u16)>,
        queried_size: (u16, u16),
        interrupted: bool,
    ) -> io::Result<()> {
        let size = self.terminal.size()?;
        if let Some(workspace) = &mut self.workspace {
            let geometry_changed = size != self.terminal.last_known_screen_size;
            workspace.resized |= geometry_changed;
            let pending = interrupted || (size.width, size.height) != queried_size;
            self.resize_pending.store(pending, Ordering::Release);
            if !pending && geometry_changed {
                // The workspace is always anchored at the top of its own screen.
                // SIGWINCH and the size watchdog can reconcile the same geometry
                // more than once; do not clear an already-reconciled frame again.
                self.clear_viewport_from = Some(0);
                self.terminal.resize(size)?;
            }
            return Ok(());
        }
        // Treat out-of-screen replies as missing, never as scroll distances.
        let cursor = cursor.filter(|&(x, y)| x < queried_size.0 && y < queried_size.1);
        self.unreconciled_width |= size.width != self.terminal.last_known_screen_size.width
            || queried_size.0 != self.terminal.last_known_screen_size.width;
        let superseded = interrupted || (size.width, size.height) != queried_size;
        let needs_anchor = self.unreconciled_width && cursor.is_none();
        if !superseded {
            let append_pending =
                self.terminal.viewport_area.top() >= self.terminal.last_known_screen_size.height;
            let timed_out = needs_anchor && {
                let now = Instant::now();
                let deadline = self
                    .inline_recovery_deadline
                    .get_or_insert(now + Duration::from_millis(500));
                now >= *deadline
            };
            if append_pending || timed_out {
                // The reader keeps the unanswered cursor request quarantined.
                // Clear relative to the physical cursor. Its absolute row is
                // unknown, so never clear from the previous screen origin.
                if !append_pending && self.terminal.viewport_area.height > 0 {
                    let (before, after) = self.terminal.viewport_reflow_rows(size);
                    let up = self
                        .terminal
                        .last_known_cursor_pos
                        .y
                        .saturating_sub(self.terminal.viewport_area.top())
                        .saturating_add(before)
                        .saturating_add(after);
                    let backend = self.terminal.backend_mut();
                    if up > 0 {
                        queue!(backend, cursor::MoveUp(up))?;
                    }
                    execute!(
                        backend,
                        cursor::MoveToColumn(0),
                        crossterm::terminal::Clear(crossterm::terminal::ClearType::FromCursorDown)
                    )?;
                }
                // Reflow may have moved committed rows into the old frame's
                // footprint. Allocate fresh rows after the physical bottom.
                self.terminal.set_viewport_area(ratatui::layout::Rect::new(
                    0,
                    size.height,
                    size.width,
                    0,
                ));
                self.terminal.resize(size)?;
                self.clear_viewport_from = None;
                self.clipped_reflow_below_cursor = None;
                self.unreconciled_width = false;
                self.inline_recovery_deadline = None;
                self.resize_pending.store(false, Ordering::Release);
                return Ok(());
            }
        }
        self.resize_pending
            .store(superseded || needs_anchor, Ordering::Release);
        if self.resize_pending.load(Ordering::Acquire) {
            // xterm can discard the footer's newly wrapped rows below a
            // bottom-clamped cursor before a narrow/wide round trip settles.
            // The cursor retains that displacement even after the cells have
            // disappeared, so remember it while deferring the actual repaint.
            if cursor.is_some_and(|(_, y)| y == queried_size.1.saturating_sub(1)) {
                let queried = ratatui::layout::Size::new(queried_size.0, queried_size.1);
                self.clipped_reflow_below_cursor
                    .get_or_insert(self.terminal.viewport_reflow_rows(queried).1);
            }
            return Ok(());
        }
        self.inline_recovery_deadline = None;
        let unreconciled_width = std::mem::take(&mut self.unreconciled_width);
        if !unreconciled_width
            && self.clipped_reflow_below_cursor.is_none()
            && size == self.terminal.last_known_screen_size
            && cursor.is_none_or(|(_, y)| y == self.terminal.last_known_cursor_pos.y)
        {
            // Coalesced resize events can return to the original dimensions
            // after the emulator discarded cells below the cursor.
            self.terminal.invalidate_viewport();
            return Ok(());
        }
        // With no CPR support, at least account for cursor clamping on a
        // height shrink. Never erase unrelated history to guess at reflow.
        let y = cursor.map(|(_, y)| y).unwrap_or_else(|| {
            self.terminal
                .last_known_cursor_pos
                .y
                .min(size.height.saturating_sub(1))
        });
        let reflow_rows = if cursor.is_some() {
            let (before, after) = self.terminal.viewport_reflow_rows(size);
            before.saturating_add(self.clipped_reflow_below_cursor.take().unwrap_or(after))
        } else {
            self.clipped_reflow_below_cursor = None;
            0
        };
        let offset = i32::from(y)
            - i32::from(self.terminal.last_known_cursor_pos.y)
            - i32::from(reflow_rows);
        let mut area = self.terminal.viewport_area;
        // tmux wraps the transient rows before it delivers SIGWINCH.
        // Size the next frame for a return to the narrowest observed width.
        if unreconciled_width && super::background_shortcut::is_tmux_session() {
            self.tmux_min_width = Some(
                self.tmux_min_width
                    .unwrap_or(area.width)
                    .min(size.width)
                    .max(1),
            );
        }
        area.y =
            (i32::from(area.y) + offset).clamp(0, i32::from(size.height.saturating_sub(1))) as u16;
        // A coalesced resize can return to the last drawn dimensions while
        // leaving the old frame at its original rows. If the cursor moved down,
        // clearing only from the recovered origin would leave that frame above
        // the repaint. On an actual width change, the old origin can now hold
        // reflowed history, so keep clearing from the recovered origin there.
        let clear_y = if size == self.terminal.last_known_screen_size {
            self.terminal.viewport_area.y.min(area.y)
        } else {
            area.y
        };
        // Repaint together with the clear. A second SIGWINCH can defer the
        // draw below without leaving the user staring at an erased screen.
        self.terminal.set_viewport_area(area);
        self.clear_viewport_from = Some(clear_y);
        self.terminal.resize(size)?;
        Ok(())
    }

    fn defer_draw_for_resize(&self) -> io::Result<bool> {
        if self.terminal.size()? != self.terminal.last_known_screen_size {
            self.resize_pending.store(true, Ordering::Release);
        }
        Ok(self.resize_pending.load(Ordering::Acquire))
    }

    /// Draw a focused workspace without moving or clearing the inline chat.
    /// Committed lines stay in the normal history queue until chat is visible.
    pub(crate) fn draw_workspace(
        &mut self,
        draw_fn: impl FnOnce(&mut custom_terminal::Frame),
    ) -> io::Result<()> {
        if self.defer_draw_for_resize()? {
            return Ok(());
        }
        stdout().sync_update(|_| {
            if self.workspace.is_none() {
                // Leave only scrollback on the normal screen. Its cursor then
                // tracks the start of the footer across native terminal reflow.
                // The composer draft itself stays in the pane.
                let size = self.terminal.last_known_screen_size;
                let top = self.terminal.viewport_area.top();
                if top >= size.height {
                    let bottom = size.height.saturating_sub(1);
                    execute!(
                        self.terminal.backend_mut(),
                        cursor::MoveTo(0, bottom),
                        Print("\r\n")
                    )?;
                    self.terminal
                        .set_viewport_area(ratatui::layout::Rect::new(0, bottom, size.width, 0));
                }
                let top = self.terminal.viewport_area.top();
                let clear_from = self.clear_viewport_from.take().map_or(top, |y| y.min(top));
                self.terminal
                    .clear_after_position(ratatui::layout::Position::new(0, clear_from))?;
                if clear_from != top {
                    self.terminal
                        .set_cursor_position(ratatui::layout::Position::new(0, top))?;
                }
                pop_keyboard_enhancement_if_owned_fallible()?;
                execute!(self.terminal.backend_mut(), EnterAlternateScreen)?;
                self.alternate_screen.store(true, Ordering::Release);
                self.workspace = Some(WorkspaceScreen {
                    inline: self.terminal.take_inline_screen(),
                    resized: false,
                });
                if self.keyboard_enhancement_supported {
                    push_keyboard_enhancement()?;
                }
            }
            let terminal = &mut self.terminal;
            let size = terminal.last_known_screen_size;
            let area = ratatui::layout::Rect::new(0, 0, size.width, size.height);
            if self.clear_viewport_from.take().is_some() || terminal.viewport_area != area {
                terminal.clear_after_position(ratatui::layout::Position::ORIGIN)?;
                terminal.set_viewport_area(area);
            }
            terminal.draw(draw_fn)
        })?
    }

    fn restore_inline_screen(&mut self) -> io::Result<()> {
        if self.workspace.is_none() {
            return Ok(());
        }
        pop_keyboard_enhancement_if_owned_fallible()?;
        execute!(self.terminal.backend_mut(), LeaveAlternateScreen)?;
        self.alternate_screen.store(false, Ordering::Release);
        let workspace = self
            .workspace
            .take()
            .expect("workspace owns alternate screen");
        self.terminal.restore_inline_screen(workspace.inline);
        self.clear_viewport_from = None;
        self.clipped_reflow_below_cursor = None;
        self.unreconciled_width = false;
        self.inline_recovery_deadline = None;
        if workspace.resized {
            // A cursor report from the alternate screen cannot locate the
            // resized inline composer. Ask the existing input owner for one.
            self.resize_pending.store(true, Ordering::Release);
        }
        if self.keyboard_enhancement_supported {
            push_keyboard_enhancement()?;
        }
        Ok(())
    }

    /// Clear the old inline footprint, insert committed history above the
    /// viewport, then repaint the live content in one synchronized update.
    pub fn draw(
        &mut self,
        height: u16,
        draw_fn: impl FnOnce(&mut custom_terminal::Frame),
    ) -> io::Result<()> {
        // A runtime overlay may arrive while the input owner is still reading
        // a workspace cursor report. Keep that report on its own screen.
        if self.defer_draw_for_resize()? {
            return Ok(());
        }
        self.restore_inline_screen()?;
        if self.defer_draw_for_resize()? {
            return Ok(());
        }
        stdout().sync_update(|_| {
            // Keep reflow space inside the live frame only. New committed
            // output must always start directly below the previous result.
            if !self.pending_history.is_empty() {
                self.tmux_min_width = None;
            }
            let size = self.terminal.last_known_screen_size;
            let padding = self.tmux_min_width.map_or(0, |cols| {
                // Allow one more wrap if the drag crosses the previous minimum.
                height
                    .saturating_mul(size.width.div_ceil(cols))
                    .min(size.height / 2)
                    .min(size.height.saturating_sub(height))
                    .saturating_sub(self.terminal.viewport_area.top())
            });
            Self::update_inline_viewport(
                &mut self.terminal,
                height + padding,
                self.clear_viewport_from.take(),
            )?;
            self.flush_ready_history()?;
            self.terminal.draw(draw_fn)
        })??;
        Ok(())
    }

    /// Use spare rows before scrolling history. A shorter inline frame
    /// keeps its origin so the composer stays next to the conversation.
    fn update_inline_viewport<B: Backend + Write>(
        terminal: &mut custom_terminal::Terminal<B>,
        height: u16,
        clear_from: Option<u16>,
    ) -> io::Result<()> {
        let size = terminal.last_known_screen_size;
        let old = terminal.viewport_area;
        let height = height.min(size.height);
        let requested_bottom = old.top().saturating_add(height);
        let bottom = requested_bottom.min(size.height);
        let area = ratatui::layout::Rect::new(0, bottom - height, size.width, height);
        // The recovered resize origin already covers the old viewport.
        // Clear it once, before allocating any rows for the new layout.
        if let Some(y) = clear_from {
            terminal.clear_after_position(ratatui::layout::Position::new(0, y))?;
        } else if area != old {
            terminal.clear()?;
        }
        if area == old {
            return Ok(());
        }
        let scroll_by = requested_bottom.saturating_sub(size.height);
        if scroll_by > 0 {
            queue!(terminal.backend_mut(), cursor::MoveTo(0, size.height - 1))?;
            for _ in 0..scroll_by {
                queue!(terminal.backend_mut(), Print("\n"))?;
            }
        }
        terminal.set_viewport_area(area);
        Ok(())
    }

    fn flush_pending_history<B: Backend + Write>(
        terminal: &mut custom_terminal::Terminal<B>,
        pending: &mut VecDeque<PendingHistory>,
        is_zellij: bool,
    ) -> io::Result<bool> {
        if pending.is_empty() {
            return Ok(false);
        }

        let (lines, trusted_links) = take_pending_history_batch(pending);
        super::insert_history::insert_history_lines_with_terminal(
            terminal,
            &lines,
            trusted_links,
            is_zellij,
        )
    }

    /// Flush at most one bounded batch. Ready work schedules another frame.
    /// A pending layout wakes the renderer when its worker finishes.
    fn flush_ready_history(&mut self) -> io::Result<()> {
        let flushed = if pending_history_has_ready_lines(&mut self.pending_history) {
            Self::flush_pending_history(
                &mut self.terminal,
                &mut self.pending_history,
                self.is_zellij,
            )?
        } else {
            false
        };
        if flushed {
            self.terminal.invalidate_viewport();
        }
        if pending_history_has_ready_lines(&mut self.pending_history)
            && let Some(requester) = self.history_drain_requester.as_ref()
        {
            requester.schedule_frame();
        }
        Ok(())
    }

    /// Take input ownership for an external command or final scrollback drain.
    pub(crate) async fn prepare_inline_handoff(
        &mut self,
        input: &mut TuiEventStream,
    ) -> io::Result<()> {
        input.pause_for_handoff().await?;
        self.restore_inline_screen()?;
        if self.defer_draw_for_resize()? {
            let (size, cursor, interrupted) =
                tokio::task::spawn_blocking(super::event::read_resize_cursor).await??;
            self.reconcile_resize(cursor, size, interrupted)?;
        }
        if !self.defer_draw_for_resize()? {
            self.flush_ready_history()?;
        }
        Ok(())
    }

    /// Return the inline footer's origin when its geometry is known. If a
    /// cursor report is unavailable, callers can append past the bottom row.
    fn clear_inline_footer(&mut self) -> io::Result<Option<u16>> {
        self.restore_inline_screen()?;
        if self.defer_draw_for_resize()? {
            return Ok(None);
        }
        let top = self
            .clear_viewport_from
            .take()
            .unwrap_or(self.terminal.viewport_area.top());
        if top < self.terminal.last_known_screen_size.height {
            self.terminal
                .clear_after_position(ratatui::layout::Position::new(0, top))?;
            Ok(Some(top))
        } else {
            Ok(None)
        }
    }

    /// Temporarily leave TUI mode for an external interactive process, then
    /// restore. Workbench slash actions must not use this transition.
    pub async fn with_restored<F, Fut, T>(
        &mut self,
        input: &mut TuiEventStream,
        f: F,
    ) -> io::Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        self.prepare_inline_handoff(input).await?;
        let top = match self.clear_inline_footer()? {
            Some(top) => top,
            None => {
                // An unanchored footer must not clear reflowed history.
                let size = self.terminal.size()?;
                let bottom = size.height.saturating_sub(1);
                execute!(stdout(), cursor::MoveTo(0, bottom), Print("\r\n"))?;
                self.terminal
                    .set_viewport_area(ratatui::layout::Rect::new(0, bottom, size.width, 0));
                self.terminal
                    .set_cursor_position(ratatui::layout::Position::new(0, bottom))?;
                self.terminal.resize(size)?;
                self.resize_pending.store(false, Ordering::Release);
                self.unreconciled_width = false;
                self.clipped_reflow_below_cursor = None;
                self.inline_recovery_deadline = None;
                bottom
            }
        };
        execute!(stdout(), cursor::MoveTo(0, top), cursor::Show)?;

        // Leave TUI modes. Pop while still in the raw-mode session that
        // pushed it, mirroring the enable/disable ordering below. Consumes
        // ownership rather than gating on `keyboard_enhancement_supported`:
        // that flag only says the terminal understands the protocol, not
        // that Astra's own push is still outstanding right now.
        pop_keyboard_enhancement_if_owned_fallible()?;
        disable_raw_mode()?;
        execute!(stdout(), DisableBracketedPaste)?;

        // Run the user's closure
        let result = f().await;

        // Restore TUI modes
        self.ensure_tui_modes()?;

        // Flush stale terminal input
        #[cfg(unix)]
        {
            use std::io::IsTerminal;
            use std::os::unix::io::AsRawFd;
            let stdin = std::io::stdin();
            if stdin.is_terminal() {
                let rc = unsafe { nix::libc::tcflush(stdin.as_raw_fd(), nix::libc::TCIFLUSH) };
                if rc != 0 {
                    tracing::warn!(
                        error = %std::io::Error::last_os_error(),
                        "failed to flush stale terminal input"
                    );
                }
            }
        }

        // Clear the screen area where the slash command output was,
        // then force full repaint. The viewport position may have shifted
        // due to slash output scrolling the terminal.
        self.terminal.clear()?;
        self.terminal.invalidate_viewport();

        Ok(result)
    }
}

fn pending_history_has_ready_lines(pending: &mut VecDeque<PendingHistory>) -> bool {
    loop {
        let Some(front) = pending.front() else {
            return false;
        };
        let exhausted = match front {
            PendingHistory::Lines { lines, .. } => lines.is_empty(),
            PendingHistory::Assistant(queued) => {
                if queued.layout_preparing.load(Ordering::Acquire) {
                    return false;
                }
                queued.ready.is_empty()
                    && queued.rendered_complete
                    && queued.pending_separators == 0
            }
        };
        if !exhausted {
            return true;
        }
        pending.pop_front();
    }
}

fn pending_line_chars(line: &Line<'static>) -> usize {
    line.spans.iter().map(|span| span.content.len()).sum()
}

enum PendingHistoryLine {
    Ready {
        line: MarkdownRow,
        trusted_links: bool,
    },
    Waiting,
    Exhausted,
}

fn take_next_pending_history_line(pending: &mut VecDeque<PendingHistory>) -> PendingHistoryLine {
    loop {
        let Some(front) = pending.front_mut() else {
            return PendingHistoryLine::Exhausted;
        };
        let next = match front {
            PendingHistory::Lines {
                lines,
                trusted_links,
            } => lines.pop_front().map(|line| PendingHistoryLine::Ready {
                line,
                trusted_links: *trusted_links,
            }),
            PendingHistory::Assistant(queued) => {
                if queued.layout_preparing.load(Ordering::Acquire) {
                    return PendingHistoryLine::Waiting;
                }
                if queued.ready.is_empty() && !queued.rendered_complete {
                    let assistant = queued
                        .cell
                        .as_any_ref()
                        .downcast_ref::<AssistantCell>()
                        .expect("only final assistant cells enter the lazy history queue");
                    let (lines, next_line, complete) = assistant.scrollback_rows_chunk(
                        queued.width,
                        queued.next_line,
                        MAX_LAZY_ASSISTANT_LINES_PER_BATCH,
                    );
                    queued.ready.extend(lines.into_iter().map(|mut row| {
                        row.line = super::render::line_utils::sanitize_line_for_terminal_with_links(
                            &row.line,
                        );
                        row
                    }));
                    queued.next_line = next_line;
                    queued.rendered_complete = complete;
                }
                queued
                    .ready
                    .pop_front()
                    .map(|line| PendingHistoryLine::Ready {
                        line,
                        trusted_links: true,
                    })
                    .or_else(|| {
                        if queued.rendered_complete && queued.pending_separators > 0 {
                            queued.pending_separators -= 1;
                            Some(PendingHistoryLine::Ready {
                                line: Line::default().into(),
                                trusted_links: false,
                            })
                        } else {
                            None
                        }
                    })
            }
        };
        if let Some(next) = next {
            return next;
        }
        pending.pop_front();
    }
}

fn return_pending_history_line(pending: &mut VecDeque<PendingHistory>, line: MarkdownRow) {
    match pending.front_mut() {
        Some(PendingHistory::Lines { lines, .. }) => lines.push_front(line),
        Some(PendingHistory::Assistant(queued)) => queued.ready.push_front(line),
        None => unreachable!("a consumed pending history line keeps its queue entry"),
    }
}

fn take_pending_history_batch(pending: &mut VecDeque<PendingHistory>) -> (Vec<MarkdownRow>, bool) {
    let mut lines = Vec::new();
    let mut chars = 0usize;
    let mut trusted_links = None;
    while lines.len() < MAX_HISTORY_LINES_PER_DRAW {
        let next = match take_next_pending_history_line(pending) {
            PendingHistoryLine::Ready {
                line,
                trusted_links: line_trusted_links,
            } => {
                if let Some(expected) = trusted_links
                    && expected != line_trusted_links
                    && !lines.is_empty()
                {
                    return_pending_history_line(pending, line);
                    break;
                }
                trusted_links.get_or_insert(line_trusted_links);
                line
            }
            PendingHistoryLine::Waiting | PendingHistoryLine::Exhausted => break,
        };
        let next_chars = pending_line_chars(&next.line);
        if !lines.is_empty() && chars.saturating_add(next_chars) > MAX_HISTORY_CHARS_PER_DRAW {
            return_pending_history_line(pending, next);
            break;
        }
        chars = chars.saturating_add(next_chars);
        lines.push(next);
    }
    (lines, trusted_links.unwrap_or(false))
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let top = self.clear_inline_footer().ok().flatten();
        if self.workspace.is_none()
            && let Ok(size) = self.terminal.size()
        {
            // With no confirmed origin, append after the physical bottom.
            // Closing the workspace never guessed a row inside scrollback.
            self.terminal.set_viewport_area(ratatui::layout::Rect::new(
                0,
                top.unwrap_or(size.height),
                size.width,
                0,
            ));
        }
        // Interactive rendering is deliberately time-sliced, but terminal
        // shutdown is a terminal boundary: flush the remaining canonical
        // scrollback rather than silently discarding a reply tail when the
        // user exits immediately after it starts painting.
        while self.workspace.is_none() && !self.pending_history.is_empty() {
            if Self::flush_pending_history(
                &mut self.terminal,
                &mut self.pending_history,
                self.is_zellij,
            )
            .is_err()
            {
                break;
            }
        }
        astra_tools::display_sixel::set_tui_active(false);
        let area = self.terminal.viewport_area;
        let bottom = self
            .terminal
            .size()
            .map_or(area.bottom(), |size| size.height.saturating_sub(1));
        let _ = execute!(
            stdout(),
            cursor::MoveTo(0, area.bottom().min(bottom)),
            cursor::Show
        );
        pop_keyboard_enhancement_if_owned();
        let _ = disable_raw_mode();
        let _ = execute!(stdout(), DisableBracketedPaste);
        release_session_title();
        let _ = stdout_println!();
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Arc};

    use ratatui::text::Line;

    use super::{
        MAX_HISTORY_CHARS_PER_DRAW, MAX_HISTORY_LINES_PER_DRAW, PendingHistory,
        QueuedAssistantHistory, pending_history_has_ready_lines, take_pending_history_batch,
        update_session_title, write_session_title,
    };
    use crate::tui::history_cell::{HistoryCell, assistant::AssistantCell};

    #[test]
    fn session_title_preserves_unicode_and_strips_control_characters() {
        let mut output = Vec::new();
        write_session_title(&mut output, Some("模型-\x1b]0;injected\x07\n")).unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "\x1b]0;模型-]0;injected\x1b\\"
        );
    }

    #[test]
    fn missing_session_name_clears_the_terminal_title() {
        let mut output = Vec::new();
        write_session_title(&mut output, None).unwrap();
        assert_eq!(output, b"\x1b]0;\x1b\\");
    }

    #[test]
    fn session_title_lifecycle_preserves_unowned_and_releases_owned() {
        let mut output = Vec::new();
        let mut owned = false;

        // An unnamed launch must not erase a title owned by another program.
        update_session_title(&mut output, None, &mut owned).unwrap();
        assert!(output.is_empty());
        assert!(!owned);

        update_session_title(&mut output, Some("模型"), &mut owned).unwrap();
        assert!(owned);
        assert_eq!(
            String::from_utf8(output.clone()).unwrap(),
            "\x1b]0;模型\x1b\\"
        );

        // TUI exit and a named-to-unnamed transition release an owned title.
        output.clear();
        update_session_title(&mut output, None, &mut owned).unwrap();
        assert!(!owned);
        assert_eq!(output, b"\x1b]0;\x1b\\");

        // Repeated cleanup must not clear somebody else's later title.
        output.clear();
        update_session_title(&mut output, None, &mut owned).unwrap();
        assert!(output.is_empty());
    }

    #[test]
    fn same_account_login_reasserts_title_and_account_change_clears_it() {
        let mut output = Vec::new();
        let mut owned = false;
        update_session_title(&mut output, Some("same-account"), &mut owned).unwrap();
        assert!(owned);

        // Same-account login keeps the post-commit name and reasserts its title.
        output.clear();
        update_session_title(&mut output, Some("same-account"), &mut owned).unwrap();
        assert!(owned);
        assert_eq!(output, b"\x1b]0;same-account\x1b\\");

        // An owner change resets the name and releases the old owned title.
        output.clear();
        update_session_title(&mut output, None, &mut owned).unwrap();
        assert!(!owned);
        assert_eq!(output, b"\x1b]0;\x1b\\");
    }

    struct RecordingBackend {
        inner: ratatui::backend::TestBackend,
        bytes: Vec<u8>,
        fail_writes: bool,
    }

    impl std::io::Write for RecordingBackend {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.fail_writes {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl ratatui::backend::Backend for RecordingBackend {
        type Error = std::convert::Infallible;
        fn draw<'a, I>(&mut self, content: I) -> Result<(), Self::Error>
        where
            I: Iterator<Item = (u16, u16, &'a ratatui::buffer::Cell)>,
        {
            self.inner.draw(content)
        }
        fn hide_cursor(&mut self) -> Result<(), Self::Error> {
            self.inner.hide_cursor()
        }
        fn show_cursor(&mut self) -> Result<(), Self::Error> {
            self.inner.show_cursor()
        }
        fn get_cursor_position(&mut self) -> Result<ratatui::layout::Position, Self::Error> {
            self.inner.get_cursor_position()
        }
        fn set_cursor_position<P: Into<ratatui::layout::Position>>(
            &mut self,
            position: P,
        ) -> Result<(), Self::Error> {
            self.inner.set_cursor_position(position)
        }
        fn clear(&mut self) -> Result<(), Self::Error> {
            self.inner.clear()
        }
        fn clear_region(&mut self, kind: ratatui::backend::ClearType) -> Result<(), Self::Error> {
            self.inner.clear_region(kind)
        }
        fn size(&self) -> Result<ratatui::layout::Size, Self::Error> {
            self.inner.size()
        }
        fn window_size(&mut self) -> Result<ratatui::backend::WindowSize, Self::Error> {
            self.inner.window_size()
        }
        fn scroll_region_up(
            &mut self,
            region: std::ops::Range<u16>,
            lines: u16,
        ) -> Result<(), Self::Error> {
            self.inner.scroll_region_up(region, lines)
        }
        fn scroll_region_down(
            &mut self,
            region: std::ops::Range<u16>,
            lines: u16,
        ) -> Result<(), Self::Error> {
            self.inner.scroll_region_down(region, lines)
        }
        fn flush(&mut self) -> Result<(), Self::Error> {
            self.inner.flush()
        }
    }

    fn recording_terminal(
        width: u16,
        top: u16,
    ) -> crate::tui::custom_terminal::Terminal<RecordingBackend> {
        let backend = RecordingBackend {
            inner: ratatui::backend::TestBackend::new(width, 40),
            bytes: Vec::new(),
            fail_writes: false,
        };
        let mut terminal = crate::tui::custom_terminal::Terminal::with_options(backend).unwrap();
        terminal.set_viewport_area(ratatui::layout::Rect::new(0, top, width, 4));
        terminal
    }

    #[test]
    fn filling_a_workspace_keeps_the_inline_origin_and_history_geometry() {
        let mut terminal = recording_terminal(80, 14);
        terminal.note_history_rows_inserted(12);
        let inline = terminal.take_inline_screen();
        super::TerminalGuard::update_inline_viewport(&mut terminal, 40, None).unwrap();
        assert_eq!(terminal.visible_history_rows(), 0);

        terminal.restore_inline_screen(inline);
        assert_eq!(
            terminal.viewport_area,
            ratatui::layout::Rect::new(0, 14, 80, 4)
        );
        assert_eq!(terminal.visible_history_rows(), 12);
        super::TerminalGuard::update_inline_viewport(&mut terminal, 4, None).unwrap();
    }

    #[test]
    fn settling_live_output_reuses_the_space_above_the_composer() {
        let mut terminal = recording_terminal(80, 10);
        terminal.set_viewport_area(ratatui::layout::Rect::new(0, 10, 80, 18));
        super::TerminalGuard::update_inline_viewport(&mut terminal, 6, None).unwrap();
        assert_eq!(
            terminal.viewport_area,
            ratatui::layout::Rect::new(0, 10, 80, 6)
        );
    }

    fn settled_guttered_text(source: &str) -> String {
        source
            .lines()
            .map(|line| format!("  {line}"))
            .collect::<Vec<_>>()
            .join("\r\n")
    }

    fn queued_assistant(source: &str, width: u16) -> VecDeque<PendingHistory> {
        let cell: Arc<dyn HistoryCell> = Arc::new(AssistantCell::from_markdown(source.to_owned()));
        VecDeque::from([PendingHistory::Assistant(QueuedAssistantHistory {
            cell,
            width,
            next_line: 0,
            layout_preparing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rendered_complete: false,
            pending_separators: 0,
            ready: VecDeque::new(),
        })])
    }

    fn drain_and_repaint_history(
        terminal: &mut crate::tui::custom_terminal::Terminal<RecordingBackend>,
        pending: &mut VecDeque<PendingHistory>,
        zellij: bool,
        parser: &mut vt100::Parser,
    ) {
        while !pending.is_empty() {
            if super::TerminalGuard::flush_pending_history(terminal, pending, zellij).unwrap() {
                terminal.invalidate_viewport();
            }
            terminal
                .draw(|frame| {
                    let area = frame.area();
                    ratatui::widgets::Widget::render(
                        ratatui::widgets::Paragraph::new("composer\n".repeat(area.height as usize)),
                        area,
                        frame.buffer_mut(),
                    );
                })
                .unwrap();
            parser.process(&std::mem::take(&mut terminal.backend_mut().bytes));
        }
    }

    fn text_including_scrollback(parser: &mut vt100::Parser, width: u16) -> String {
        parser.screen_mut().set_scrollback(usize::MAX);
        let history = parser.screen().scrollback();
        let mut text = String::new();
        for offset in (1..=history).rev() {
            parser.screen_mut().set_scrollback(offset);
            text.push_str(&parser.screen().rows(0, width).next().unwrap());
        }
        parser.screen_mut().set_scrollback(0);
        for row in parser.screen().rows(0, width) {
            text.push_str(&row);
        }
        text
    }

    #[test]
    fn assistant_prose_keeps_its_gutter_across_long_paths() {
        let markdown = "新增文件： `pkg/embed/indexed_equality_delete_test.go`、\
                        `pkg/sql/plan/equality_row_bound.go`、\
                        `pkg/vm/engine/disttae/long_component/equality_row_bound.go`；改动";
        // The reply may have been laid out while the terminal was wider.
        for (layout_width, width) in [(40_u16, 40_u16), (80, 80), (120, 40)] {
            for zellij in [false, true] {
                let mut terminal = recording_terminal(width, 2);
                let mut parser = vt100::Parser::new(40, width, 256);
                let mut pending = queued_assistant(markdown, layout_width);
                drain_and_repaint_history(&mut terminal, &mut pending, zellij, &mut parser);
                let rows = parser
                    .screen()
                    .rows(0, width)
                    .take(usize::from(terminal.viewport_area.y))
                    .filter(|row| !row.trim().is_empty())
                    .collect::<Vec<_>>();
                assert!(rows.len() > 1, "{rows:?}");
                assert_eq!(rows[0], "  Astra");
                assert!(rows[1].starts_with("  新增文件"), "{rows:?}");
                assert!(rows.iter().all(|row| row.starts_with("  ")), "{rows:?}");
                assert!(rows.concat().contains("改动"), "{rows:?}");
            }
        }
    }

    #[test]
    fn multi_page_code_survives_composer_repaint_and_following_reply() {
        for width in [40_u16, 80] {
            for top in [12_u16, 36] {
                for physical_rows in [2_u16, 35, 36, 37, 47, 100] {
                    let code = format!(
                        "{}END_OF_CODE",
                        "x".repeat(usize::from(width) * usize::from(physical_rows - 2))
                    );
                    for zellij in [false, true] {
                        let mut terminal = recording_terminal(width, top);
                        let mut parser = vt100::Parser::new(40, width, 256);
                        parser.process(format!("\x1b[{};1Hexisting-code", top - 1).as_bytes());
                        for row in top..top + 4 {
                            parser.process(format!("\x1b[{};1HSTALE-UI-TAIL", row + 1).as_bytes());
                        }
                        let mut pending = queued_assistant(&format!("```\n{code}\n```"), width);
                        drain_and_repaint_history(&mut terminal, &mut pending, zellij, &mut parser);
                        let expected_top = (top + physical_rows + 1).min(36);
                        assert_eq!(terminal.viewport_area.y, expected_top);
                        assert!(
                            parser
                                .screen()
                                .rows(0, width)
                                .nth(usize::from(expected_top - 1))
                                .unwrap()
                                .contains("END_OF_CODE"),
                            "tail overwritten width={width} top={top} rows={physical_rows} zellij={zellij}"
                        );

                        pending.extend(queued_assistant("```\nnext-command\n```", width));
                        drain_and_repaint_history(&mut terminal, &mut pending, zellij, &mut parser);
                        let text = text_including_scrollback(&mut parser, width);
                        // vt100 discards rows scrolled out of a partial DECSTBM
                        // region. Standard still checks visible placement and
                        // repaint; only full-screen flow can round-trip native
                        // scrollback through this emulator.
                        if zellij {
                            assert!(text.contains(&code), "code lost: {text:?}");
                            assert_eq!(text.matches("existing-code").count(), 1);
                        }
                        assert_eq!(text.matches("END_OF_CODE").count(), 1);
                        assert_eq!(text.matches("next-command").count(), 1);
                        assert!(!text.contains("STALE-UI"), "transient UI entered history");
                    }
                }
            }
        }
    }

    #[test]
    fn full_height_and_empty_viewports_preserve_code_in_scrollback() {
        for (top, height) in [(0, 40), (40, 0), (12, 0)] {
            for zellij in [false, true] {
                for length in [39, 40, 41, 1800, 1801] {
                    let code = "x".repeat(length);
                    let mut terminal = recording_terminal(40, top);
                    terminal.set_viewport_area(ratatui::layout::Rect::new(0, top, 40, height));
                    let mut parser = vt100::Parser::new(40, 40, 256);
                    if top > 0 {
                        parser.process(format!("\x1b[{top};1Hexisting-code").as_bytes());
                    }
                    let mut pending = queued_assistant(&format!("```\n{code}\n```"), 40);
                    drain_and_repaint_history(&mut terminal, &mut pending, zellij, &mut parser);
                    let text = text_including_scrollback(&mut parser, 40);
                    assert!(
                        text.contains(&code),
                        "code lost top={top} height={height} zellij={zellij} length={length}"
                    );
                    assert_eq!(text.matches('x').count(), length + usize::from(top > 0));
                    if top > 0 {
                        assert!(
                            text.contains("existing-code"),
                            "last history row overwritten"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn settled_code_reaches_final_writer_without_hard_wraps() {
        let command =
            "printf '%s\\n' 'alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu'";
        let long_payload = "quoted words ".repeat(16);
        let code = format!("{command}\ncat <<'EOF'\n  {long_payload}\n\nEOF");
        for width in [40, 80, 120] {
            for zellij in [false, true] {
                for language in ["", "sh"] {
                    let source = format!("```{language}\n{code}\n```");
                    let mut pending = queued_assistant(&source, width);
                    let mut terminal = recording_terminal(width, 12);
                    while !pending.is_empty() {
                        super::TerminalGuard::flush_pending_history(
                            &mut terminal,
                            &mut pending,
                            zellij,
                        )
                        .unwrap();
                    }
                    let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
                    let plain = crate::cli::terminal_region::strip_ansi_codes(&raw);
                    assert!(
                        plain.contains(&settled_guttered_text(&code)),
                        "logical source changed atwidth={width} zellij={zellij} lang={language}: {plain:?}"
                    );
                    assert!(!plain.contains('█'));
                    let mut parser = vt100::Parser::new(40, width, 0);
                    parser.process(raw.as_bytes());
                    assert!(
                        parser.screen().contents().contains(command),
                        "emulated command was changed or overwritten"
                    );
                    assert_eq!(parser.screen().cursor_position(), (0, 0));
                }
            }
        }
    }

    #[test]
    fn user_scrollback_preserves_long_links_and_source_line_breaks() {
        let url = "https://example.com/this-is-a-long-path-that-crosses-the-terminal-edge";
        let user = crate::tui::history_cell::user::UserCell::new(format!("{url}\nsecond line"));
        let rows = crate::tui::render::line_utils::history_cell_rows_for_terminal(&user, 40);
        for zellij in [false, true] {
            let mut terminal = recording_terminal(40, 12);
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                false,
                zellij,
            )
            .unwrap();
            let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
            let plain = crate::cli::terminal_region::strip_ansi_codes(&raw);
            assert!(plain.contains(url), "URL was broken: {plain:?}");
            assert!(
                plain.contains("\r\n  second line"),
                "source newline was lost: {plain:?}"
            );
        }
    }

    #[test]
    fn user_scrollback_counts_a_tab_at_the_wrap_boundary() {
        let user = crate::tui::history_cell::user::UserCell::new("0123456789\tX");
        let rows = crate::tui::render::line_utils::history_cell_rows_for_terminal(&user, 12);
        for zellij in [false, true] {
            let mut terminal = recording_terminal(12, 12);
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                false,
                zellij,
            )
            .unwrap();
            assert_eq!(terminal.visible_history_rows(), 4);
            let mut parser = vt100::Parser::new(40, 12, 0);
            parser.process(&terminal.backend().bytes);
            assert!(parser.screen().contents().contains('X'));
        }
    }

    #[test]
    fn appended_batches_preserve_existing_history_and_row_positions() {
        for zellij in [false, true] {
            let mut terminal = recording_terminal(40, 12);
            let mut parser = vt100::Parser::new(40, 40, 0);
            parser.process(b"\x1b[11;1Hexisting-code");
            let mut pending = queued_assistant("```\nfirst-A\nfirst-B\nfirst-C\n```", 40);
            super::TerminalGuard::flush_pending_history(&mut terminal, &mut pending, zellij)
                .unwrap();
            parser.process(&std::mem::take(&mut terminal.backend_mut().bytes));
            assert_eq!(
                parser.screen().rows(0, 40).nth(10).unwrap(),
                "existing-code",
                "earlier history overwritten zellij={zellij}"
            );
            assert_eq!(parser.screen().rows(0, 40).nth(14).unwrap(), "  first-A");
            assert_eq!(parser.screen().rows(0, 40).nth(16).unwrap(), "  first-C");
            assert_eq!(terminal.viewport_area.y, 17);

            let second = format!("second-batch-{}", "x".repeat(40));
            pending.extend(queued_assistant(&format!("```\n{second}\n```"), 40));
            super::TerminalGuard::flush_pending_history(&mut terminal, &mut pending, zellij)
                .unwrap();
            parser.process(&std::mem::take(&mut terminal.backend_mut().bytes));
            assert_eq!(
                parser.screen().rows(0, 40).nth(10).unwrap(),
                "existing-code"
            );
            assert_eq!(
                parser.screen().rows(0, 40).nth(14).unwrap(),
                "  first-A",
                "later batch overwrote previous reply zellij={zellij}",
            );
            assert!(
                parser
                    .screen()
                    .rows(0, 40)
                    .nth(19)
                    .unwrap()
                    .starts_with("  second-batch-")
            );
            assert!(parser.screen().contents().contains(&second));
            assert_eq!(terminal.viewport_area.y, 21);
        }
    }

    #[test]
    fn code_softwrap_counts_wide_glyphs_at_current_width() {
        for width in [40_u16, 80, 120] {
            let code = format!(
                "{}界{}",
                "x".repeat(usize::from(width - 1)),
                "y".repeat(usize::from(width - 1))
            );
            for top in [12, 36] {
                for zellij in [false, true] {
                    // The cached Markdown width deliberately differs from the
                    // actual width after a resize. Do not reindex the cache.
                    let mut pending = queued_assistant(&format!("```\n{code}\n```"), 160);
                    let (rows, trusted) = take_pending_history_batch(&mut pending);
                    assert_eq!(rows.iter().filter(|row| row.verbatim).count(), 1);
                    let expected_rows = rows.len() as u16 + 2; // one logical code row occupies three physical rows
                    let mut terminal = recording_terminal(width, top);
                    crate::tui::insert_history::insert_history_lines_with_terminal(
                        &mut terminal,
                        &rows,
                        trusted,
                        zellij,
                    )
                    .unwrap();
                    assert_eq!(terminal.viewport_area.y, top + expected_rows.min(36 - top));
                    assert_eq!(terminal.visible_history_rows(), expected_rows);
                    let mut parser = vt100::Parser::new(40, width, 0);
                    parser.process(&terminal.backend().bytes);
                    assert_eq!(
                        parser
                            .screen()
                            .rows(0, width)
                            .filter(|row| !row.trim().is_empty())
                            .count(),
                        4,
                        "code placement width={width} top={top} zellij={zellij}"
                    );
                    assert!((0..40).any(|row| parser.screen().row_wrapped(row)));
                    assert_eq!(parser.screen().contents().matches('界').count(), 1);
                    assert_eq!(parser.screen().cursor_position(), (0, 0));
                }
            }
        }
    }

    #[test]
    fn softwrap_handles_exact_margin_and_combining_style_spans() {
        use crate::tui::markdown_render::MarkdownRow;
        use ratatui::text::Span;
        for length in [39, 40, 41] {
            let mut terminal = recording_terminal(40, 12);
            let rows = [MarkdownRow::new(Line::raw("x".repeat(length)), true)];
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                false,
                false,
            )
            .unwrap();
            assert_eq!(
                terminal.visible_history_rows(),
                if length > 40 { 2 } else { 1 }
            );
        }
        let mut terminal = recording_terminal(40, 12);
        let row = MarkdownRow::new(
            Line::from(vec![
                Span::raw(format!("{}e", "x".repeat(39))),
                Span::raw("\u{301}"),
                Span::raw("z"),
            ]),
            true,
        );
        crate::tui::insert_history::insert_history_lines_with_terminal(
            &mut terminal,
            &[row],
            false,
            false,
        )
        .unwrap();
        assert_eq!(terminal.visible_history_rows(), 2);
        let mut terminal = recording_terminal(40, 12);
        let row = MarkdownRow::new(Line::raw(format!("{}\tyz", "x".repeat(38))), true);
        crate::tui::insert_history::insert_history_lines_with_terminal(
            &mut terminal,
            &[row],
            false,
            false,
        )
        .unwrap();
        assert_eq!(terminal.visible_history_rows(), 2);
        let mut parser = vt100::Parser::new(40, 40, 0);
        parser.process(&terminal.backend().bytes);
        assert_eq!(
            parser
                .screen()
                .rows(0, 40)
                .filter(|row| !row.is_empty())
                .count(),
            2
        );
    }

    #[test]
    fn code_rows_survive_budget_pushback_and_trust_boundaries() {
        let mut source_rows = (0..20)
            .map(|index| format!("row-{index}:{}", "x".repeat(1000)))
            .collect::<Vec<_>>();
        source_rows.insert(7, format!("oversized:{}", "y".repeat(32 * 1024)));
        let code = source_rows.join("\n");
        let mut pending = queued_assistant(&format!("```\n{code}\n```"), 80);
        let lease =
            crate::cli::terminal_hyperlinks::register_link("file:///tmp/copy-test.txt").unwrap();
        pending.push_back(PendingHistory::Lines {
            lines: VecDeque::from([Line::raw(crate::cli::terminal_hyperlinks::mark_link_label(
                lease.token(),
                "trusted-tail",
            ))
            .into()]),
            trusted_links: true,
        });
        let mut terminal = recording_terminal(80, 12);
        let mut oversized_batches = 0;
        let mut total_code_rows = 0;
        while !pending.is_empty() {
            let (rows, trusted) = take_pending_history_batch(&mut pending);
            assert!(rows.len() <= MAX_HISTORY_LINES_PER_DRAW);
            let chars = rows
                .iter()
                .map(|row| super::pending_line_chars(&row.line))
                .sum::<usize>();
            if chars > MAX_HISTORY_CHARS_PER_DRAW {
                assert_eq!(rows.len(), 1);
                oversized_batches += 1;
            }
            if total_code_rows > 0 {
                terminal.backend_mut().inner.resize(40, 40);
                let mut area = terminal.viewport_area;
                area.width = 40;
                terminal.set_viewport_area(area);
            }
            total_code_rows += rows.iter().filter(|row| row.verbatim).count();
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                trusted,
                false,
            )
            .unwrap();
        }
        assert_eq!(oversized_batches, 1);
        assert_eq!(total_code_rows, source_rows.len());
        let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
        let plain = crate::cli::terminal_region::strip_ansi_codes(&raw);
        assert!(plain.contains(&settled_guttered_text(&code)));
        assert_eq!(plain.matches("oversized:").count(), 1);
        assert!(plain.ends_with("trusted-tail"));
        assert!(raw.contains("\x1b]8;;file:///tmp/copy-test.txt\x1b\\trusted-tail"));
    }

    #[test]
    fn assistant_markdown_link_survives_lazy_history_as_osc8() {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        let mut pending = queued_assistant("Read [Astra](https://example.com).", 80);
        let mut terminal = recording_terminal(80, 12);
        let mut batches = 0;
        while !pending.is_empty() {
            let (rows, trusted_links) = take_pending_history_batch(&mut pending);
            if rows.is_empty() {
                break;
            }
            assert!(trusted_links, "assistant rows must retain structured links");
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                trusted_links,
                false,
            )
            .unwrap();
            batches += 1;
        }
        assert!(batches > 0);
        let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
        assert!(
            raw.contains("\x1b]8;;https://example.com\x1b\\Astra\x1b]8;;\x1b\\"),
            "scrollback must contain the clickable short label: {raw:?}"
        );
        assert!(
            !raw.contains("Astra (https://example.com)"),
            "the readable destination must not be duplicated when OSC 8 is active: {raw:?}"
        );
    }

    #[test]
    fn long_assistant_markdown_link_emits_osc8_on_every_wrapped_row() {
        let _osc8 = crate::cli::terminal_hyperlinks::terminal_hyperlinks_for_test(true);
        let mut pending = queued_assistant(
            "Read [a fairly long Astra documentation link](https://example.com) after wrapping.",
            20,
        );
        let mut terminal = recording_terminal(24, 12);
        while !pending.is_empty() {
            let (rows, trusted_links) = take_pending_history_batch(&mut pending);
            if rows.is_empty() {
                break;
            }
            assert!(trusted_links);
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                trusted_links,
                false,
            )
            .unwrap();
        }
        let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
        for segment in [
            "a fairly long",
            "Astra documentation",
            "link after wrapping.",
        ] {
            let matching = raw
                .lines()
                .filter(|row| crate::cli::terminal_region::strip_ansi_codes(row).contains(segment))
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1, "row containing {segment:?}: {raw:?}");
            assert!(
                matching[0].contains("\x1b]8;;https://example.com\x1b\\"),
                "wrapped row {segment:?} lost its OSC 8 target: {matching:?}"
            );
            assert!(
                matching[0].contains("\x1b]8;;\x1b\\"),
                "wrapped row {segment:?} did not close OSC 8: {matching:?}"
            );
        }
        assert!(
            !raw.contains('\u{034f}') && !raw.contains('\u{fe00}'),
            "scrollback must not expose private marker syntax: {raw:?}"
        );
    }

    #[test]
    fn verbatim_does_not_grant_control_trust_or_hide_writer_errors() {
        use crate::tui::markdown_render::MarkdownRow;
        let rows = [MarkdownRow::new(
            Line::raw("before\x1b]52;c;dGVzdA==\x07after"),
            true,
        )];
        let mut terminal = recording_terminal(40, 12);
        crate::tui::insert_history::insert_history_lines_with_terminal(
            &mut terminal,
            &rows,
            false,
            false,
        )
        .unwrap();
        let raw = String::from_utf8(terminal.backend().bytes.clone()).unwrap();
        assert!(!raw.contains("\x1b]52;"));
        terminal.backend_mut().fail_writes = true;
        assert_eq!(
            crate::tui::insert_history::insert_history_lines_with_terminal(
                &mut terminal,
                &rows,
                false,
                false
            )
            .unwrap_err()
            .kind(),
            std::io::ErrorKind::BrokenPipe
        );
    }

    fn pending_lines(count: usize, prefix: &str) -> PendingHistory {
        PendingHistory::Lines {
            lines: (0..count)
                .map(|index| Line::from(format!("{prefix}-{index}")).into())
                .collect(),
            trusted_links: false,
        }
    }

    #[test]
    fn ready_history_skips_exhausted_batches_at_exact_boundaries() {
        for count in [15, 16, 17, 32] {
            let mut pending = VecDeque::from([
                pending_lines(count, "row"),
                pending_lines(1, "next-message"),
            ]);
            let mut emitted = Vec::new();
            for _ in 0..8 {
                if !pending_history_has_ready_lines(&mut pending) {
                    break;
                }
                let (mut batch, _) = take_pending_history_batch(&mut pending);
                assert!(!batch.is_empty(), "ready queue produced no work");
                assert!(batch.len() <= MAX_HISTORY_LINES_PER_DRAW);
                emitted.append(&mut batch);
            }
            assert_eq!(emitted.len(), count + 1, "count={count}");
            assert!(
                emitted
                    .iter()
                    .any(|row| row.line.spans[0].content.starts_with("next-message"))
            );
            assert!(!pending_history_has_ready_lines(&mut pending));
            assert!(
                pending.is_empty(),
                "exhausted entries retained: count={count}"
            );
        }
    }

    #[test]
    fn ready_history_preserves_an_assistant_whose_layout_is_pending() {
        let mut pending = queued_assistant("pending layout", 80);
        let PendingHistory::Assistant(queued) = &pending[0] else {
            unreachable!()
        };
        queued
            .layout_preparing
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(!pending_history_has_ready_lines(&mut pending));
        assert_eq!(pending.len(), 1, "waiting layout was discarded");

        let PendingHistory::Assistant(queued) = &pending[0] else {
            unreachable!()
        };
        queued
            .layout_preparing
            .store(false, std::sync::atomic::Ordering::Release);
        assert!(pending_history_has_ready_lines(&mut pending));
    }

    #[test]
    fn final_assistant_history_is_materialized_lazily_in_bounded_batches() {
        let cell: Arc<dyn HistoryCell> = Arc::new(AssistantCell::from_markdown(
            (0..80)
                .map(|index| format!("paragraph {index}"))
                .collect::<Vec<_>>()
                .join("\n\n"),
        ));
        let mut pending = VecDeque::from([PendingHistory::Assistant(QueuedAssistantHistory {
            cell: Arc::clone(&cell),
            width: 80,
            next_line: 0,
            layout_preparing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rendered_complete: false,
            pending_separators: 0,
            ready: VecDeque::new(),
        })]);

        let (first, _) = take_pending_history_batch(&mut pending);
        assert_eq!(first.len(), MAX_HISTORY_LINES_PER_DRAW);
        assert!(!pending.is_empty(), "long reply tail remains queued");
        assert!(
            first.iter().all(|row| row.line.spans[0].content == "  "),
            "every prose row indents with plain spaces"
        );

        let mut emitted = first;
        while !pending.is_empty() {
            let (batch, _) = take_pending_history_batch(&mut pending);
            assert!(batch.len() <= MAX_HISTORY_LINES_PER_DRAW);
            assert!(!batch.is_empty() || pending.is_empty());
            emitted.extend(batch);
        }
        assert_eq!(
            emitted.into_iter().map(|row| row.line).collect::<Vec<_>>(),
            cell.display_lines(80),
            "bounded drains preserve every row exactly once"
        );
    }
}
