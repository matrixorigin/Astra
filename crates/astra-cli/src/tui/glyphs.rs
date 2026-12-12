//! Terminal-safe glyph profile for high-frequency workbench state.
//!
//! Unicode is the default because it makes dense run state easier to scan.
//! A user on a constrained terminal can select ASCII without giving up any
//! state distinction: labels and semantic colours remain the source of truth.

use astra_config::RuntimeConfig;
pub(crate) use astra_config::runtime_config::TuiGlyphProfile as GlyphProfile;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Glyphs {
    pub prompt: &'static str,
    pub queued_prompt: &'static str,
    pub agent_fanout: &'static str,
    pub agent_unconfirmed: &'static str,
    pub agent_stale: &'static str,
    pub agent_running: &'static str,
    pub agent_waiting: &'static str,
    pub agent_cancelling: &'static str,
    pub agent_completed: &'static str,
    pub agent_interrupted: &'static str,
    pub agent_failed: &'static str,
    pub agent_cancelled: &'static str,
    pub lineage: &'static str,
    pub detail_branch: &'static str,
    pub detail_last: &'static str,
    pub activity_frames: [&'static str; 4],
    pub live_gutter: char,
    pub panel_border: ratatui::symbols::border::Set<'static>,
    pub status_separator: &'static str,
    pub truncation: &'static str,
}

const UNICODE: Glyphs = Glyphs {
    prompt: "› ",
    queued_prompt: "↳ ",
    agent_fanout: "▶",
    agent_unconfirmed: "?",
    agent_stale: "≈",
    agent_running: "◦",
    agent_waiting: "…",
    agent_cancelling: "⊘",
    agent_completed: "✓",
    agent_interrupted: "Ⅱ",
    agent_failed: "✗",
    agent_cancelled: "■",
    lineage: "↳",
    detail_branch: "├─",
    detail_last: "╰─",
    activity_frames: ["·", "•", "●", "•"],
    live_gutter: '▏',
    panel_border: ratatui::symbols::border::ROUNDED,
    status_separator: " · ",
    truncation: "…",
};

const ASCII: Glyphs = Glyphs {
    prompt: "> ",
    queued_prompt: "+ ",
    agent_fanout: ">",
    agent_unconfirmed: "?",
    agent_stale: "~",
    agent_running: "o",
    agent_waiting: ".",
    agent_cancelling: "x",
    agent_completed: "+",
    agent_interrupted: "!",
    agent_failed: "x",
    agent_cancelled: "-",
    lineage: "->",
    detail_branch: "+-",
    detail_last: "`-",
    activity_frames: [".", "o", "O", "o"],
    live_gutter: '|',
    panel_border: ratatui::symbols::border::Set {
        top_left: "+",
        top_right: "+",
        bottom_left: "+",
        bottom_right: "+",
        vertical_left: "|",
        vertical_right: "|",
        horizontal_top: "-",
        horizontal_bottom: "-",
    },
    status_separator: " | ",
    truncation: "~",
};

pub(crate) fn for_profile(profile: GlyphProfile) -> &'static Glyphs {
    match profile {
        GlyphProfile::Unicode => &UNICODE,
        GlyphProfile::Ascii => &ASCII,
    }
}

pub(crate) fn current() -> &'static Glyphs {
    for_profile(RuntimeConfig::cached().tui.glyphs.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::{GlyphProfile, for_profile};

    #[test]
    fn ascii_profile_preserves_distinct_terminal_agent_states() {
        let glyphs = for_profile(GlyphProfile::Ascii);
        assert_ne!(glyphs.agent_running, glyphs.agent_completed);
        assert_ne!(glyphs.agent_completed, glyphs.agent_failed);
        assert_ne!(glyphs.agent_waiting, glyphs.agent_cancelled);
        assert!(glyphs.activity_frames.iter().all(|frame| frame.is_ascii()));
        assert_eq!(glyphs.live_gutter, '|');
        assert!(glyphs.status_separator.is_ascii());
        assert!(glyphs.truncation.is_ascii());
    }

    #[test]
    fn unicode_profile_retains_compact_visual_hierarchy() {
        let glyphs = for_profile(GlyphProfile::Unicode);
        assert_eq!(glyphs.agent_fanout, "▶");
        assert_eq!(glyphs.detail_branch, "├─");
    }
}
