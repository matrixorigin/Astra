//! TUI color theme — one source of truth for every semantic colour.
//!
//! Background: this codebase had 40+ hardcoded `Color::Black` /
//! `Color::White` / `Color::Cyan` calls scattered across render paths,
//! which broke on light terminals (black-on-cyan reverses to invisible
//! on a light background). The [`Theme`] struct names every semantic
//! slot (accent, selected_bg, error, …) and two presets — [`Theme::dark`]
//! and [`Theme::light`] — realise them for either environment.
//!
//! Callers should go through [`current()`] rather than instantiating
//! directly. `current()` caches the selected theme once per process. It uses
//! terminal capability and background hints. The `/config` editor provides
//! explicit profiles for a multiplexer or remote terminal.

use std::sync::OnceLock;

use ratatui::style::{Color, Style};

use super::color::blend;

/// Named semantic slots. Every TUI render path should read through
/// `Theme::current()` rather than embedding `Color::X` literals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Theme {
    /// Whether this theme targets a light-backgrounded terminal.
    pub is_light: bool,
    /// Plain text on default background.
    pub fg: Color,
    /// Dim / secondary text.
    pub dim: Color,
    /// Brand / focus / headings. Typically cyan on dark, deep blue on light.
    pub accent: Color,
    /// Subtle "selected" background blend used to highlight rows.
    pub selected_bg: Color,
    /// Foreground on top of `selected_bg`. Guaranteed readable.
    pub selected_fg: Color,
    /// Gutter indicator colour for live (streaming) cells.
    pub gutter: Color,
    /// Muted gutter colour for settled (frozen) cells.
    pub gutter_frozen: Color,
    pub success: Color,
    pub warn: Color,
    pub error: Color,
    /// Blockquote / secondary-emphasis hue.
    pub quote: Color,
    /// Link URL colour.
    pub link: Color,
    /// Dimmed directory-portion of a file path (e.g. `src/tui/`).
    pub path_dim: Color,
    /// Bright filename-portion of a file path (e.g. `tool.rs`).
    pub path_file: Color,
    /// Shell command text (e.g. the `git diff` in `$ git diff --stat`).
    pub command: Color,
    // ── Markdown semantic slots ──────────────────────────────────────────
    /// Heading text (h1/h2/h3).
    pub md_heading: Color,
    /// Inline code (e.g. `code`).
    pub md_code: Color,
    /// Hyperlink text.
    pub md_link: Color,
    /// Blockquote text (e.g. `> quote`).
    pub md_blockquote: Color,
    /// Ordered/unordered list markers.
    pub md_list_marker: Color,
    // ── Diff semantic slots ──────────────────────────────────────────────
    /// Added line foreground (colorblind-friendly: blue-green tint).
    pub diff_add_fg: Color,
    /// Added line background.
    pub diff_add_bg: Color,
    /// Deleted line foreground (colorblind-friendly: orange-red tint).
    pub diff_del_fg: Color,
    /// Deleted line background.
    pub diff_del_bg: Color,
    /// Hunk header (@@ ... @@).
    pub diff_hunk: Color,
    /// Context/unchanged lines.
    pub diff_context: Color,
    // ── Status indicator semantic slots ──────────────────────────────────
    /// Stall warning threshold color (5s).
    pub stall_warn: Color,
    /// Stall error threshold color (10s).
    pub stall_error: Color,
}

pub(crate) use astra_config::runtime_config::TuiThemeProfile as ThemeProfile;

impl Theme {
    /// Preset for dark-backgrounded terminals (the previous default).
    pub fn dark() -> Self {
        Self {
            is_light: false,
            fg: Color::Reset,
            dim: Color::Rgb(148, 162, 180),
            accent: Color::Rgb(162, 214, 236),
            selected_bg: Color::Rgb(37, 51, 65),
            selected_fg: Color::Rgb(226, 231, 238),
            gutter: Color::Rgb(239, 210, 154),
            gutter_frozen: Color::Rgb(91, 115, 136),
            success: Color::Rgb(173, 211, 157),
            warn: Color::Rgb(244, 192, 102),
            error: Color::Rgb(244, 162, 151),
            quote: Color::Rgb(126, 183, 179),
            link: Color::Rgb(162, 214, 236),
            path_dim: Color::Rgb(148, 162, 180),
            path_file: Color::White,
            command: Color::Rgb(88, 181, 255),
            // Markdown stays in the same restrained blue/slate language as
            // the rest of the workbench rather than introducing a second
            // purple/pink identity.
            md_heading: Color::Rgb(184, 209, 244),
            md_code: Color::Rgb(190, 210, 231),
            md_link: Color::Rgb(108, 169, 255),
            md_blockquote: Color::Rgb(117, 184, 161),
            md_list_marker: Color::Rgb(138, 184, 233),
            // The row surface groups a complete edit line; it must stay much
            // quieter than its foreground or a diff turns into a wall of
            // fluorescent rectangles.
            diff_add_fg: Color::Rgb(132, 231, 189),
            diff_add_bg: Color::Rgb(26, 43, 37),
            diff_del_fg: Color::Rgb(255, 163, 166),
            diff_del_bg: Color::Rgb(45, 34, 38),
            diff_hunk: Color::Rgb(108, 169, 255),
            diff_context: Color::DarkGray,
            // Status indicator: stall thresholds use warn/error colors.
            stall_warn: Color::Rgb(244, 192, 102),
            stall_error: Color::Rgb(244, 162, 151),
        }
    }

    /// Preset for light-backgrounded terminals.
    pub fn light() -> Self {
        Self {
            is_light: true,
            fg: Color::Reset,
            dim: Color::Rgb(90, 102, 115),
            accent: Color::Rgb(0, 107, 117),
            selected_bg: Color::Rgb(226, 235, 243),
            selected_fg: Color::Rgb(23, 34, 45),
            gutter: Color::Rgb(126, 55, 190),
            gutter_frozen: Color::Rgb(89, 119, 139),
            success: Color::Rgb(33, 120, 101),
            warn: Color::Rgb(139, 100, 38),
            error: Color::Rgb(163, 66, 67),
            quote: Color::Rgb(51, 119, 104),
            link: Color::Rgb(39, 98, 149),
            path_dim: Color::Rgb(90, 102, 115),
            path_file: Color::Black,
            command: Color::Rgb(25, 112, 147),
            md_heading: Color::Rgb(39, 98, 149),
            md_code: Color::Rgb(54, 109, 153),
            md_link: Color::Rgb(39, 98, 149),
            md_blockquote: Color::Rgb(51, 119, 104),
            md_list_marker: Color::Rgb(47, 106, 151),
            // Diff: GitHub-style pastels (colorblind-friendly).
            diff_add_fg: Color::Rgb(31, 35, 40),
            diff_add_bg: Color::Rgb(218, 251, 225),
            diff_del_fg: Color::Rgb(31, 35, 40),
            diff_del_bg: Color::Rgb(255, 235, 233),
            diff_hunk: Color::Rgb(39, 98, 149),
            diff_context: Color::Rgb(90, 102, 115),
            // Status indicator: stall thresholds use warn/error colors.
            stall_warn: Color::Rgb(139, 100, 38),
            stall_error: Color::Rgb(163, 66, 67),
        }
    }

    /// xterm-256color palette. It preserves the same restrained visual
    /// hierarchy as the truecolour theme while quantizing every RGB token to
    /// an indexed colour the terminal can actually display.
    pub fn dark_256() -> Self {
        let mut theme = Self::quantize_256(Self::dark());
        // Preserve the product-level add/delete surfaces when truecolour is
        // unavailable. 22/52 are the darkest useful green/red cells in the
        // xterm cube; using one neutral graphite for both directions made a
        // common xterm-256 session look as if diff backgrounds were missing.
        theme.diff_add_fg = Color::Indexed(115);
        theme.diff_add_bg = Color::Indexed(22);
        theme.diff_del_fg = Color::Indexed(217);
        theme.diff_del_bg = Color::Indexed(52);
        theme
    }

    /// Indexed equivalent of [`Self::light`].
    pub fn light_256() -> Self {
        Self::quantize_256(Self::light())
    }

    fn quantize_256(theme: Self) -> Self {
        use super::terminal_palette::{StdoutColorLevel, best_color_for};

        let quantize = |color| match color {
            Color::Rgb(red, green, blue) => {
                best_color_for(StdoutColorLevel::Ansi256, (red, green, blue))
            }
            color => color,
        };
        // Destructure without `..` so adding a new colour slot forces a
        // corresponding update here instead of silently leaking RGB.
        let Theme {
            is_light,
            fg,
            dim,
            accent,
            selected_bg,
            selected_fg,
            gutter,
            gutter_frozen,
            success,
            warn,
            error,
            quote,
            link,
            path_dim,
            path_file,
            command,
            md_heading,
            md_code,
            md_link,
            md_blockquote,
            md_list_marker,
            diff_add_fg,
            diff_add_bg,
            diff_del_fg,
            diff_del_bg,
            diff_hunk,
            diff_context,
            stall_warn,
            stall_error,
        } = theme;
        Self {
            is_light,
            fg: quantize(fg),
            dim: quantize(dim),
            accent: quantize(accent),
            selected_bg: quantize(selected_bg),
            selected_fg: quantize(selected_fg),
            gutter: quantize(gutter),
            gutter_frozen: quantize(gutter_frozen),
            success: quantize(success),
            warn: quantize(warn),
            error: quantize(error),
            quote: quantize(quote),
            link: quantize(link),
            path_dim: quantize(path_dim),
            path_file: quantize(path_file),
            command: quantize(command),
            md_heading: quantize(md_heading),
            md_code: quantize(md_code),
            md_link: quantize(md_link),
            md_blockquote: quantize(md_blockquote),
            md_list_marker: quantize(md_list_marker),
            diff_add_fg: quantize(diff_add_fg),
            diff_add_bg: quantize(diff_add_bg),
            diff_del_fg: quantize(diff_del_fg),
            diff_del_bg: quantize(diff_del_bg),
            diff_hunk: quantize(diff_hunk),
            diff_context: quantize(diff_context),
            stall_warn: quantize(stall_warn),
            stall_error: quantize(stall_error),
        }
    }

    /// 16-colour dark fallback for terminals that cannot faithfully render
    /// truecolor (notably a number of remote shells and multiplexers).
    pub fn dark_ansi() -> Self {
        let mut theme = Self::dark();
        theme.dim = Color::DarkGray;
        theme.accent = Color::Cyan;
        theme.selected_bg = Color::DarkGray;
        theme.selected_fg = Color::White;
        theme.gutter = Color::LightMagenta;
        theme.gutter_frozen = Color::DarkGray;
        theme.success = Color::LightGreen;
        theme.warn = Color::Yellow;
        theme.error = Color::LightRed;
        theme.quote = Color::LightGreen;
        theme.link = Color::Cyan;
        theme.path_dim = Color::DarkGray;
        theme.path_file = Color::White;
        theme.command = Color::Cyan;
        theme.md_heading = Color::LightBlue;
        theme.md_code = Color::LightBlue;
        theme.md_link = Color::Cyan;
        theme.md_blockquote = Color::LightGreen;
        theme.md_list_marker = Color::LightBlue;
        // Even the smallest palette keeps add/delete as distinct surfaces;
        // terminal-defined ANSI colours preserve user palette preferences.
        theme.diff_add_fg = Color::Black;
        theme.diff_add_bg = Color::Green;
        theme.diff_del_fg = Color::White;
        theme.diff_del_bg = Color::Red;
        theme.diff_hunk = Color::Cyan;
        theme.diff_context = Color::DarkGray;
        theme.stall_warn = Color::Yellow;
        theme.stall_error = Color::LightRed;
        theme
    }

    /// 16-colour light fallback. Explicit foregrounds avoid the accidental
    /// low-contrast RGB down-conversion that prompted this profile.
    pub fn light_ansi() -> Self {
        let mut theme = Self::light();
        theme.dim = Color::DarkGray;
        theme.accent = Color::Blue;
        theme.selected_bg = Color::Gray;
        theme.selected_fg = Color::Black;
        theme.gutter = Color::Magenta;
        theme.gutter_frozen = Color::DarkGray;
        theme.success = Color::Green;
        theme.warn = Color::Yellow;
        theme.error = Color::Red;
        theme.quote = Color::Green;
        theme.link = Color::Blue;
        theme.path_dim = Color::DarkGray;
        theme.path_file = Color::Black;
        theme.command = Color::Blue;
        theme.md_heading = Color::Blue;
        theme.md_code = Color::Blue;
        theme.md_link = Color::Blue;
        theme.md_blockquote = Color::Green;
        theme.md_list_marker = Color::Blue;
        // See `dark_ansi`: direction remains a row-level surface rather than
        // collapsing into coloured punctuation on limited terminals.
        theme.diff_add_fg = Color::Black;
        theme.diff_add_bg = Color::LightGreen;
        theme.diff_del_fg = Color::Black;
        theme.diff_del_bg = Color::LightRed;
        theme.diff_hunk = Color::Blue;
        theme.diff_context = Color::DarkGray;
        theme.stall_warn = Color::Yellow;
        theme.stall_error = Color::Red;
        theme
    }

    /// Background-independent colour: use the user's ANSI accents, but leave
    /// ordinary text and all surfaces on the terminal's default colours.
    /// An unknown background is not a request to disable colour.
    pub fn terminal_default() -> Self {
        Self {
            dim: Color::DarkGray,
            path_dim: Color::DarkGray,
            gutter_frozen: Color::DarkGray,
            diff_context: Color::DarkGray,
            accent: Color::Cyan,
            gutter: Color::Magenta,
            success: Color::Green,
            warn: Color::Yellow,
            error: Color::Red,
            quote: Color::Green,
            link: Color::Cyan,
            command: Color::Cyan,
            md_heading: Color::Cyan,
            md_code: Color::Magenta,
            md_link: Color::Cyan,
            md_blockquote: Color::Green,
            md_list_marker: Color::Cyan,
            diff_add_fg: Color::Green,
            diff_del_fg: Color::Red,
            diff_hunk: Color::Cyan,
            stall_warn: Color::Yellow,
            stall_error: Color::Red,
            ..Self::plain()
        }
    }

    /// Honor the `NO_COLOR` convention. The structure, labels, emphasis and
    /// keyboard hints remain; only colour is removed.
    pub fn plain() -> Self {
        Self {
            is_light: false,
            fg: Color::Reset,
            dim: Color::Reset,
            accent: Color::Reset,
            selected_bg: Color::Reset,
            selected_fg: Color::Reset,
            gutter: Color::Reset,
            gutter_frozen: Color::Reset,
            success: Color::Reset,
            warn: Color::Reset,
            error: Color::Reset,
            quote: Color::Reset,
            link: Color::Reset,
            path_dim: Color::Reset,
            path_file: Color::Reset,
            command: Color::Reset,
            md_heading: Color::Reset,
            md_code: Color::Reset,
            md_link: Color::Reset,
            md_blockquote: Color::Reset,
            md_list_marker: Color::Reset,
            diff_add_fg: Color::Reset,
            diff_add_bg: Color::Reset,
            diff_del_fg: Color::Reset,
            diff_del_bg: Color::Reset,
            diff_hunk: Color::Reset,
            diff_context: Color::Reset,
            stall_warn: Color::Reset,
            stall_error: Color::Reset,
        }
    }

    fn for_profile(profile: ThemeProfile) -> Self {
        match profile {
            ThemeProfile::Auto => Self::auto(),
            ThemeProfile::Dark => Self::dark(),
            ThemeProfile::Light => Self::light(),
            ThemeProfile::DarkAnsi => Self::dark_ansi(),
            ThemeProfile::LightAnsi => Self::light_ansi(),
            ThemeProfile::Plain => Self::plain(),
        }
    }

    /// Select a preset from known terminal colours and capabilities. Without
    /// background information, inherit terminal colours instead of guessing dark.
    pub fn auto() -> Self {
        Self::auto_for_stream(supports_color::Stream::Stdout)
    }

    fn auto_for_stream(stream: supports_color::Stream) -> Self {
        use super::terminal_palette::{StdoutColorLevel, color_level, default_bg};
        let level = if supports_truecolor(stream) {
            StdoutColorLevel::TrueColor
        } else {
            color_level(stream)
        };
        Self::auto_for(default_bg(), level)
    }

    fn auto_for(
        background: Option<(u8, u8, u8)>,
        level: super::terminal_palette::StdoutColorLevel,
    ) -> Self {
        use super::terminal_palette::StdoutColorLevel;
        let Some(background) = background else {
            return Self::terminal_default();
        };
        let light = super::color::is_light(background);
        match (light, level) {
            (true, StdoutColorLevel::TrueColor) => Self::light(),
            (false, StdoutColorLevel::TrueColor) => Self::dark(),
            (true, StdoutColorLevel::Ansi256) => Self::light_256(),
            (false, StdoutColorLevel::Ansi256) => Self::dark_256(),
            (true, _) => Self::light_ansi(),
            (false, _) => Self::dark_ansi(),
        }
    }

    /// Produce a dimmer variant of the accent for low-emphasis uses.
    pub fn accent_dim(&self) -> Color {
        let Color::Rgb(r, g, b) = self.accent else {
            return self.accent;
        };
        let acc = (r, g, b);
        let bg = if self.is_light {
            (240, 240, 240)
        } else {
            (17, 17, 17)
        };
        let (r, g, b) = blend(bg, acc, if self.is_light { 0.1 } else { 0.2 });
        Color::Rgb(r, g, b)
    }

    /// Style for the directory portion of a file path.
    pub fn path_dim_style(&self) -> Style {
        Style::default().fg(self.path_dim)
    }

    /// Style for the filename portion of a file path.
    pub fn path_file_style(&self) -> Style {
        Style::default().fg(self.path_file)
    }

    /// Style for shell command text (the body after `$ `).
    pub fn command_style(&self) -> Style {
        Style::default().fg(self.command)
    }

    // ── Markdown helper styles ───────────────────────────────────────────
    pub fn md_heading_style(&self) -> Style {
        Style::default().fg(self.md_heading)
    }
    pub fn md_code_style(&self) -> Style {
        Style::default().fg(self.md_code)
    }
    pub fn md_link_style(&self) -> Style {
        Style::default().fg(self.md_link)
    }
    pub fn md_blockquote_style(&self) -> Style {
        Style::default().fg(self.md_blockquote)
    }
    pub fn md_list_marker_style(&self) -> Style {
        Style::default().fg(self.md_list_marker)
    }

    // ── Diff helper styles ───────────────────────────────────────────────
    pub fn diff_add_style(&self) -> Style {
        Style::default().fg(self.diff_add_fg).bg(self.diff_add_bg)
    }
    pub fn diff_del_style(&self) -> Style {
        Style::default().fg(self.diff_del_fg).bg(self.diff_del_bg)
    }
    pub fn diff_context_style(&self) -> Style {
        Style::default().fg(self.diff_context)
    }
    pub fn diff_hunk_style(&self) -> Style {
        Style::default().fg(self.diff_hunk)
    }

    // ── Status indicator helper styles ───────────────────────────────────
    pub fn stall_warn_style(&self) -> Style {
        Style::default().fg(self.stall_warn)
    }
    pub fn stall_error_style(&self) -> Style {
        Style::default().fg(self.stall_error)
    }
}

fn supports_truecolor(stream: supports_color::Stream) -> bool {
    if super::terminal_palette::color_level(stream)
        == super::terminal_palette::StdoutColorLevel::TrueColor
    {
        return true;
    }
    let colorterm = std::env::var("COLORTERM")
        .unwrap_or_default()
        .to_ascii_lowercase();
    if colorterm.contains("truecolor") || colorterm.contains("24bit") {
        return true;
    }

    // Apple_Terminal is intentionally absent. Legacy Terminal.app supports
    // only the 256-colour palette and misrenders RGB themes as stray ANSI
    // green/grey colours. Versions that support truecolor advertise it via
    // COLORTERM, handled above; otherwise let `supports-color` keep
    // TERM_PROGRAM=Apple_Terminal on its existing Ansi256 fallback.
    matches!(
        std::env::var("TERM_PROGRAM").ok().as_deref(),
        Some("iTerm.app" | "WezTerm" | "vscode")
    )
}

fn perceived_lightness(r: u8, g: u8, b: u8) -> f32 {
    // sRGB → perceived luma (quick approximation).
    (0.299 * r as f32 + 0.587 * g as f32 + 0.114 * b as f32) / 255.0
}

pub(crate) fn color_to_rgb(c: Color) -> (u8, u8, u8) {
    match c {
        Color::Rgb(r, g, b) => (r, g, b),
        _ => (128, 128, 128),
    }
}

static THEME: OnceLock<Theme> = OnceLock::new();
static STDERR_THEME: OnceLock<Theme> = OnceLock::new();

pub(crate) fn is_initialized() -> bool {
    THEME.get().is_some() || STDERR_THEME.get().is_some()
}

/// Process-wide theme, chosen once at first access. Tests that need a
/// specific theme should call [`set_for_tests`] *before* any `current()`.
pub(crate) fn current() -> &'static Theme {
    THEME.get_or_init(|| theme_for_stream(supports_color::Stream::Stdout))
}

/// Line-oriented CLI output uses stderr, which may have different capabilities
/// from redirected stdout. Both streams share the same profiles and color hints.
pub(crate) fn current_stderr() -> &'static Theme {
    STDERR_THEME.get_or_init(|| theme_for_stream(supports_color::Stream::Stderr))
}

fn theme_for_stream(stream: supports_color::Stream) -> Theme {
    if std::env::var_os("NO_COLOR").is_some() {
        return Theme::plain();
    }
    let profile = astra_config::RuntimeConfig::cached()
        .tui
        .theme
        .unwrap_or_default();
    match profile {
        ThemeProfile::Auto => Theme::auto_for_stream(stream),
        _ => Theme::for_profile(profile),
    }
}

#[cfg(test)]
pub(crate) fn set_for_tests(theme: Theme) {
    let _ = THEME.set(theme);
}

#[cfg(test)]
mod tests {
    use super::{Theme, color_to_rgb, current, perceived_lightness};
    use ratatui::style::Color;

    fn assert_no_rgb_colours(theme: Theme) {
        let Theme {
            is_light: _,
            fg,
            dim,
            accent,
            selected_bg,
            selected_fg,
            gutter,
            gutter_frozen,
            success,
            warn,
            error,
            quote,
            link,
            path_dim,
            path_file,
            command,
            md_heading,
            md_code,
            md_link,
            md_blockquote,
            md_list_marker,
            diff_add_fg,
            diff_add_bg,
            diff_del_fg,
            diff_del_bg,
            diff_hunk,
            diff_context,
            stall_warn,
            stall_error,
        } = theme;
        for (slot, color) in [
            ("fg", fg),
            ("dim", dim),
            ("accent", accent),
            ("selected_bg", selected_bg),
            ("selected_fg", selected_fg),
            ("gutter", gutter),
            ("gutter_frozen", gutter_frozen),
            ("success", success),
            ("warn", warn),
            ("error", error),
            ("quote", quote),
            ("link", link),
            ("path_dim", path_dim),
            ("path_file", path_file),
            ("command", command),
            ("md_heading", md_heading),
            ("md_code", md_code),
            ("md_link", md_link),
            ("md_blockquote", md_blockquote),
            ("md_list_marker", md_list_marker),
            ("diff_add_fg", diff_add_fg),
            ("diff_add_bg", diff_add_bg),
            ("diff_del_fg", diff_del_fg),
            ("diff_del_bg", diff_del_bg),
            ("diff_hunk", diff_hunk),
            ("diff_context", diff_context),
            ("stall_warn", stall_warn),
            ("stall_error", stall_error),
        ] {
            assert!(
                !matches!(color, Color::Rgb(..)),
                "indexed theme must not contain RGB in {slot}: {theme:?}"
            );
        }
    }

    #[test]
    fn dark_and_light_are_distinct() {
        assert!(!Theme::dark().is_light);
        assert!(Theme::light().is_light);
        assert_ne!(Theme::dark().accent, Theme::light().accent);
    }

    #[test]
    fn ansi_profiles_use_only_terminal_palette_colours() {
        for theme in [Theme::dark_ansi(), Theme::light_ansi()] {
            assert!(
                [
                    theme.accent,
                    theme.selected_bg,
                    theme.selected_fg,
                    theme.gutter,
                    theme.md_heading,
                    theme.diff_add_fg,
                    theme.diff_del_fg,
                ]
                .iter()
                .all(|color| !matches!(color, Color::Rgb(_, _, _))),
                "ANSI fallback must not leak RGB values: {theme:?}"
            );
        }
    }

    #[test]
    fn indexed_theme_preserves_distinct_add_and_delete_surfaces() {
        let dark = Theme::dark_256();
        assert_eq!(dark.diff_add_bg, Color::Indexed(22), "{dark:?}");
        assert_eq!(dark.diff_del_bg, Color::Indexed(52), "{dark:?}");
        assert_ne!(dark.diff_add_fg, dark.diff_del_fg, "{dark:?}");

        for theme in [dark, Theme::light_256()] {
            assert!(matches!(theme.diff_add_bg, Color::Indexed(_)), "{theme:?}");
            assert!(matches!(theme.diff_del_bg, Color::Indexed(_)), "{theme:?}");
            assert_ne!(theme.diff_add_bg, Color::Reset, "{theme:?}");
            assert_ne!(theme.diff_del_bg, Color::Reset, "{theme:?}");
            assert_ne!(theme.diff_add_bg, theme.diff_del_bg, "{theme:?}");
        }
    }

    #[test]
    fn indexed_themes_quantize_every_colour_slot() {
        assert_no_rgb_colours(Theme::dark_256());
        assert_no_rgb_colours(Theme::light_256());
    }

    #[test]
    fn perceived_lightness_basic_bounds() {
        assert!(perceived_lightness(0, 0, 0) < 0.1);
        assert!(perceived_lightness(255, 255, 255) > 0.9);
        // Mid-grey
        let mid = perceived_lightness(128, 128, 128);
        assert!(mid > 0.4 && mid < 0.6);
    }

    #[test]
    fn accent_dim_is_different_from_accent() {
        let d = Theme::dark();
        assert_ne!(d.accent_dim(), d.accent);
    }

    #[test]
    fn dark_palette_separates_live_activity_focus_success_and_failure() {
        let theme = Theme::dark();
        let (ar, ag, ab) = color_to_rgb(theme.accent);
        let (gr, gg, gb) = color_to_rgb(theme.gutter);
        let (sr, sg, sb) = color_to_rgb(theme.success);
        let (er, eg, eb) = color_to_rgb(theme.error);

        assert!(
            ab > ar && ag > ar,
            "accent should read as a cool focus color: {theme:?}"
        );
        assert!(
            gr > gg && gg > gb,
            "live activity should have the warm activity hue: {theme:?}"
        );
        assert_ne!(theme.gutter, theme.accent);
        assert!(
            sg > sr && sg > sb,
            "completed activity should read green: {theme:?}"
        );
        assert_ne!(theme.gutter, theme.success);
        assert!(
            er > eg && er > eb,
            "errors should have a visible red component: {theme:?}"
        );
        assert_ne!(theme.error, theme.accent);
        assert_ne!(theme.error, theme.warn);
    }

    #[test]
    fn diff_rows_keep_readable_semantic_surfaces_at_every_color_level() {
        let dark = Theme::dark();
        let (_, add_g, _) = color_to_rgb(dark.diff_add_bg);
        let (del_r, _, _) = color_to_rgb(dark.diff_del_bg);
        assert!(
            add_g < 64,
            "dark add surface must stay restrained: {dark:?}"
        );
        assert!(
            del_r < 80,
            "dark delete surface must stay restrained: {dark:?}"
        );

        let dark_ansi = Theme::dark_ansi();
        assert_eq!(dark_ansi.diff_add_bg, Color::Green);
        assert_eq!(dark_ansi.diff_del_bg, Color::Red);
        assert_eq!(dark_ansi.diff_add_fg, Color::Black);
        assert_eq!(dark_ansi.diff_del_fg, Color::White);

        let light_ansi = Theme::light_ansi();
        assert_eq!(light_ansi.diff_add_bg, Color::LightGreen);
        assert_eq!(light_ansi.diff_del_bg, Color::LightRed);
        assert_eq!(light_ansi.diff_add_fg, Color::Black);
        assert_eq!(light_ansi.diff_del_fg, Color::Black);
    }

    #[test]
    fn light_text_roles_have_readable_contrast_on_white() {
        fn luminance(color: Color) -> f64 {
            let Color::Rgb(r, g, b) = color else {
                panic!("expected explicit RGB colour")
            };
            let linear = |value: u8| {
                let value = f64::from(value) / 255.0;
                if value <= 0.04045 {
                    value / 12.92
                } else {
                    ((value + 0.055) / 1.055).powf(2.4)
                }
            };
            0.2126 * linear(r) + 0.7152 * linear(g) + 0.0722 * linear(b)
        }
        let theme = Theme::light();
        for color in [
            theme.dim,
            theme.path_dim,
            theme.diff_context,
            theme.accent,
            theme.accent_dim(),
            theme.success,
            theme.warn,
            theme.error,
            theme.md_code,
        ] {
            let ratio = 1.05 / (luminance(color) + 0.05);
            assert!(ratio >= 4.5, "{color:?}: contrast {ratio:.2}");
        }
    }

    #[test]
    fn light_theme_readable_selection_contrast() {
        // Selected_fg should be dark enough on a light selected_bg.
        let l = Theme::light();
        let (br, bg, bb) = color_to_rgb(l.selected_bg);
        let (fr, fg, fb) = color_to_rgb(l.selected_fg);
        let bg_l = perceived_lightness(br, bg, bb);
        let fg_l = perceived_lightness(fr, fg, fb);
        assert!(
            (bg_l - fg_l).abs() > 0.5,
            "light theme needs strong selected bg/fg contrast; got bg={bg_l:.2} fg={fg_l:.2}"
        );
    }

    #[test]
    fn dark_theme_readable_selection_contrast() {
        let d = Theme::dark();
        let (br, bg, bb) = color_to_rgb(d.selected_bg);
        let (fr, fg, fb) = color_to_rgb(d.selected_fg);
        let bg_l = perceived_lightness(br, bg, bb);
        let fg_l = perceived_lightness(fr, fg, fb);
        assert!((bg_l - fg_l).abs() > 0.5);
    }

    #[test]
    fn auto_without_background_preserves_terminal_colours() {
        use super::super::terminal_palette::StdoutColorLevel;
        for level in [
            StdoutColorLevel::TrueColor,
            StdoutColorLevel::Ansi256,
            StdoutColorLevel::Ansi16,
            StdoutColorLevel::Unknown,
        ] {
            let theme = Theme::auto_for(None, level);
            assert_eq!(theme.fg, Color::Reset);
            assert_eq!(theme.selected_bg, Color::Reset);
            assert_eq!(theme.selected_fg, Color::Reset);
            assert_eq!(theme.diff_add_bg, Color::Reset);
            assert_eq!(theme.diff_del_bg, Color::Reset);
            for color in [
                theme.accent,
                theme.gutter,
                theme.warn,
                theme.success,
                theme.error,
            ] {
                assert_ne!(color, Color::Reset);
                assert!(!matches!(color, Color::Rgb(..)));
            }
            assert_ne!(theme.accent, theme.gutter);
            assert_ne!(theme.accent, theme.warn);
            assert_eq!(theme.accent_dim(), theme.accent);
        }
    }

    #[test]
    fn auto_known_background_selects_matching_palette() {
        use super::super::terminal_palette::StdoutColorLevel;
        for (background, light) in [((255, 255, 255), true), ((17, 22, 28), false)] {
            for level in [
                StdoutColorLevel::TrueColor,
                StdoutColorLevel::Ansi256,
                StdoutColorLevel::Ansi16,
            ] {
                let theme = Theme::auto_for(Some(background), level);
                assert_eq!(theme.is_light, light);
                assert_ne!(theme.selected_bg, Color::Reset);
                assert_ne!(theme.selected_fg, Color::Reset);
                if level == StdoutColorLevel::Ansi16 {
                    assert!(!matches!(theme.accent_dim(), Color::Rgb(..)));
                    assert!(!matches!(theme.dim, Color::Rgb(..)));
                }
            }
        }
    }

    #[test]
    fn terminal_config_reaches_surfaces_and_highlighting() {
        const CASE: &str = "ASTRA_TEST_TERMINAL_PROFILE";
        if let Ok(expected) = std::env::var(CASE) {
            let theme = current();
            match expected.as_str() {
                "plain" => assert_eq!(*theme, Theme::plain()),
                "terminal" => assert_eq!(*theme, Theme::terminal_default()),
                "light" => assert!(theme.is_light),
                "dark" => assert!(!theme.is_light && theme.accent != Color::Reset),
                _ => panic!("unexpected test case"),
            }
            for style in [
                crate::tui::style::user_message_style(),
                crate::tui::style::composer_surface_style(),
            ] {
                if matches!(expected.as_str(), "plain" | "terminal") {
                    assert!(style.bg.is_none() || style.bg == Some(Color::Reset));
                    assert!(style.fg.is_none() || style.fg == Some(Color::Reset));
                } else {
                    assert_eq!(style.fg, Some(theme.selected_fg));
                    assert_ne!(style.bg, Some(Color::Reset));
                }
            }
            let code = crate::tui::render::highlight::highlight_code_to_lines(
                "let x: String = 42;",
                "rust",
            );
            let keyword = code[0].spans.iter().find(|s| s.content == "let").unwrap();
            let type_name = code[0]
                .spans
                .iter()
                .find(|s| s.content == "String")
                .unwrap();
            assert_eq!(keyword.style.fg, Some(theme.gutter));
            assert_eq!(type_name.style.fg, Some(theme.accent));
            return;
        }
        let test = format!(
            "{}::terminal_config_reaches_surfaces_and_highlighting",
            module_path!().split_once("::").unwrap().1
        );
        for (profile, bg, no_color, expected) in [
            ("auto", None, false, "terminal"),
            ("auto", Some("#ffffff"), false, "light"),
            ("auto", Some("#11161c"), false, "dark"),
            ("light", None, false, "light"),
            ("dark", None, false, "dark"),
            ("light-ansi", None, false, "light"),
            ("dark-ansi", None, false, "dark"),
            ("plain", Some("#ffffff"), false, "plain"),
            ("light", Some("#ffffff"), true, "plain"),
        ] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args(["--exact", &test, "--nocapture"])
                .env(CASE, expected)
                .env("COLORTERM", "truecolor")
                .env_remove("NO_COLOR")
                .env_remove("COLORFGBG");
            let mut settings = format!("theme = {profile:?}");
            if let Some(bg) = bg {
                settings.push_str(&format!("\nbackground = {bg:?}"));
            }
            let _config = crate::test_utils::configure_terminal(&mut child, &settings);
            if no_color {
                child.env("NO_COLOR", "1");
            }
            let output = child.output().expect("isolated theme test");
            assert!(output.status.success(), "{profile}/{expected}: {output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn stderr_theme_uses_its_own_terminal_capabilities() {
        const CASE: &str = "ASTRA_TEST_STDERR_THEME";
        if std::env::var_os(CASE).is_some() {
            use std::io::IsTerminal;
            assert!(!std::io::stdout().is_terminal());
            assert!(std::io::stderr().is_terminal());
            let stdout = current();
            let stderr = super::current_stderr();
            println!("stdout={stdout:?}, stderr={stderr:?}");
            assert!(stdout.is_light && stderr.is_light);
            assert!(!matches!(stdout.accent, Color::Indexed(_)));
            assert!(matches!(stderr.accent, Color::Indexed(_)));
            return;
        }
        let pty = nix::pty::openpty(None, None).unwrap();
        let test = format!(
            "{}::stderr_theme_uses_its_own_terminal_capabilities",
            module_path!().split_once("::").unwrap().1
        );
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let _config =
            crate::test_utils::configure_terminal(&mut command, "background = \"#ffffff\"");
        let output = command
            .args(["--exact", &test, "--nocapture"])
            .env(CASE, "1")
            .env("TERM", "xterm-256color")
            .env_remove("COLORFGBG")
            .env_remove("COLORTERM")
            .env_remove("TERM_PROGRAM")
            .env_remove("NO_COLOR")
            .env_remove("FORCE_COLOR")
            .env_remove("CLICOLOR_FORCE")
            .env_remove("CLICOLOR")
            .env_remove("CI")
            .stdin(std::process::Stdio::null())
            .stderr(std::fs::File::from(pty.slave))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stderr capability test failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }

    #[test]
    fn apple_terminal_uses_256_colour_palette_not_truecolor() {
        const CASE: &str = "ASTRA_TEST_APPLE_TERMINAL_COLOUR";
        if std::env::var_os(CASE).is_some() {
            use super::super::terminal_palette::{StdoutColorLevel, color_level};
            let level = color_level(supports_color::Stream::Stdout);
            assert_eq!(
                level,
                StdoutColorLevel::Ansi256,
                "fixture must model Terminal.app as 256-colour"
            );
            assert!(
                !super::supports_truecolor(supports_color::Stream::Stdout),
                "TERM_PROGRAM=Apple_Terminal must not be promoted to truecolor"
            );
            for (background, is_light) in [((255, 255, 255), true), ((17, 22, 28), false)] {
                let theme = Theme::auto_for(Some(background), level);
                assert_eq!(theme.is_light, is_light);
                assert_no_rgb_colours(theme);
            }
            let stream_theme = Theme::auto_for_stream(supports_color::Stream::Stdout);
            assert!(stream_theme.is_light);
            assert_no_rgb_colours(stream_theme);
            return;
        }

        let test = format!(
            "{}::apple_terminal_uses_256_colour_palette_not_truecolor",
            module_path!().split_once("::").unwrap().1
        );
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let _config =
            crate::test_utils::configure_terminal(&mut command, "background = \"#ffffff\"");
        let output = command
            .args(["--exact", &test, "--nocapture"])
            .env(CASE, "1")
            .env("TERM", "xterm-256color")
            .env("TERM_PROGRAM", "Apple_Terminal")
            .env("IGNORE_IS_TERMINAL", "1")
            .env_remove("COLORTERM")
            .env_remove("NO_COLOR")
            .env_remove("FORCE_COLOR")
            .env_remove("CLICOLOR_FORCE")
            .env_remove("CLICOLOR")
            .output()
            .expect("isolated theme colour test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "Apple Terminal truecolor test failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert!(
            stdout.contains("1 passed"),
            "isolated Apple Terminal test did not run:\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
    }

    #[test]
    fn apple_terminal_with_colorterm_truecolor_remains_truecolor() {
        const CASE: &str = "ASTRA_TEST_APPLE_TERMINAL_TRUE_COLORTERM";
        if std::env::var_os(CASE).is_some() {
            use super::super::terminal_palette::{StdoutColorLevel, color_level};
            let level = color_level(supports_color::Stream::Stdout);
            assert_eq!(level, StdoutColorLevel::TrueColor);
            assert!(super::supports_truecolor(supports_color::Stream::Stdout));
            let theme = Theme::auto_for_stream(supports_color::Stream::Stdout);
            assert!(theme.is_light);
            assert!(
                matches!(theme.accent, Color::Rgb(..)),
                "explicit truecolor opt-in must keep the RGB theme: {theme:?}"
            );
            return;
        }

        let test = format!(
            "{}::apple_terminal_with_colorterm_truecolor_remains_truecolor",
            module_path!().split_once("::").unwrap().1
        );
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let _config =
            crate::test_utils::configure_terminal(&mut command, "background = \"#ffffff\"");
        let output = command
            .args(["--exact", &test, "--nocapture"])
            .env(CASE, "1")
            .env("TERM", "xterm-256color")
            .env("TERM_PROGRAM", "Apple_Terminal")
            .env("COLORTERM", "truecolor")
            .env("IGNORE_IS_TERMINAL", "1")
            .env_remove("NO_COLOR")
            .env_remove("FORCE_COLOR")
            .env_remove("CLICOLOR_FORCE")
            .env_remove("CLICOLOR")
            .output()
            .expect("isolated Apple Terminal truecolor opt-in test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "Apple Terminal COLORTERM opt-in test failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert!(
            stdout.contains("1 passed"),
            "isolated Apple Terminal COLORTERM test did not run:\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
    }

    #[test]
    fn current_is_stable() {
        // Calling current twice returns the same cached theme.
        let a = current();
        let b = current();
        assert_eq!(a as *const _, b as *const _);
    }
}
