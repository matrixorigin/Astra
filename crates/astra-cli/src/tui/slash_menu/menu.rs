//! Pure-logic inline slash-command menu.
//!
//! Two-level completion:
//!   1. `/` → filter top-level commands (fuzzy, multi-token).
//!   2. `/cmd <space>` → filter that command's subcommands.
//!
//! Scoring features:
//! * Fuzzy scoring via `nucleo-matcher::Atom`.
//! * Per-item `usage_boost` nudges frequently-used commands to the top.
//! * Returns match positions for highlight rendering.

use std::borrow::Cow;

use nucleo_matcher::{
    Config, Matcher, Utf32Str,
    pattern::{Atom, AtomKind, CaseMatching, Normalization},
};

/// A single slash command exposed to the menu.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlashItem {
    /// Full command token including leading `/`, e.g. `/help`.
    pub name: Cow<'static, str>,
    /// One-line description shown beside the name.
    pub description: Cow<'static, str>,
    /// Static sub-tokens surfaced once the user types a trailing space.
    /// Matches the `(token, description)` shape in the command registry.
    pub subcommands: &'static [(&'static str, &'static str)],
    /// Dynamic sub-tokens injected at runtime (e.g. MCP server/tool names).
    /// Merged with `subcommands` when the menu is constructed.
    pub extra_subcommands: Vec<(String, String)>,
    /// Frequency hint — higher means "show sooner on ties".
    pub usage_boost: u32,
    /// Priority in the bare `/` list. All TUI-available commands remain
    /// discoverable there; primary commands are ordered first.
    pub primary: bool,
    /// Command group for categorized rendering in the popup.
    pub group: Option<crate::cli::command_registry::CommandGroup>,
    /// Example usages shown in help output.
    pub usage_examples: &'static [&'static str],
}

impl Default for SlashItem {
    fn default() -> Self {
        Self {
            name: Cow::Borrowed(""),
            description: Cow::Borrowed(""),
            subcommands: &[],
            extra_subcommands: Vec::new(),
            usage_boost: 0,
            primary: true,
            group: None,
            usage_examples: &[],
        }
    }
}

impl SlashItem {
    pub(crate) fn command(
        &self,
    ) -> Option<(
        &'static crate::cli::command_registry::CommandMeta,
        Option<&str>,
    )> {
        let (root, sub) = self
            .name
            .split_once(' ')
            .map_or((self.name.as_ref(), None), |(root, sub)| (root, Some(sub)));
        crate::cli::command_registry::tui_commands()
            .find(|meta| meta.name == root)
            .map(|meta| (meta, sub))
    }

    pub(crate) fn requires_argument(&self) -> bool {
        self.command()
            .is_some_and(|(meta, sub)| meta.tui_requires_argument(sub))
    }

    pub(crate) fn display_name(&self) -> &str {
        self.name.split_once(' ').map_or(&self.name, |(_, sub)| sub)
    }

    /// Minimal constructor for the common case.
    pub const fn simple(name: &'static str, description: &'static str) -> Self {
        Self {
            name: Cow::Borrowed(name),
            description: Cow::Borrowed(description),
            subcommands: &[],
            extra_subcommands: Vec::new(),
            usage_boost: 0,
            primary: true,
            group: None,
            usage_examples: &[],
        }
    }
}

/// A draft that could still become a command once submitted: it starts
/// with a slash and is not the escaped-literal form. Menu discovery
/// deliberately skips the command registry so unknown, fuzzy, or
/// case-variant prefixes keep completions on screen while typing; the
/// registry-aware submission classification only applies to submitted
/// text.
fn is_prospective_command(buffer: &str) -> bool {
    buffer.starts_with('/') && !buffer.starts_with("//")
}

fn completed_path_prefix(suffix: &str) -> Option<&str> {
    suffix
        .char_indices()
        .rfind(|(_, ch)| ch.is_whitespace())
        .map(|(index, ch)| &suffix[..index + ch.len_utf8()])
}

/// Should the menu be open for the given composer buffer?
pub(crate) fn is_open_for(buffer: &str, items: &[SlashItem]) -> bool {
    if !is_prospective_command(buffer) || buffer.contains(['\n', '\r']) {
        return false;
    }
    let Some((command, suffix)) = buffer.split_once(char::is_whitespace) else {
        return true;
    };
    let Some(item) = items.iter().find(|item| item.name == command) else {
        return false;
    };
    let suffix = suffix.trim_start().to_ascii_lowercase();
    let completed_prefix = completed_path_prefix(&suffix);
    item.subcommands
        .iter()
        .map(|(name, _)| *name)
        .chain(item.extra_subcommands.iter().map(|(name, _)| name.as_str()))
        .any(|name| {
            // Once a complete path is followed by arguments, the composer
            // owns every key. Longer registered paths can still complete.
            completed_prefix.is_none_or(|prefix| {
                name.to_ascii_lowercase().starts_with(prefix)
                    && score_token(&suffix, name).is_some()
            })
        })
}

/// Which completion axis the menu is filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    Command { token: String },
    Subcommand { parent: String, token: String },
}

/// Parse a buffer into the current filter mode.
fn derive_mode(buffer: &str, items: &[SlashItem]) -> Mode {
    let first = buffer.lines().next().unwrap_or("");
    let body = first.strip_prefix('/').unwrap_or("");
    match body.find(char::is_whitespace) {
        None => Mode::Command {
            token: body.to_ascii_lowercase(),
        },
        Some(sp) => {
            let cmd_tok = &body[..sp];
            let after = body[sp..].trim_start();
            let parent = format!("/{cmd_tok}");
            let has_subs = items.iter().any(|it| {
                it.name == parent
                    && (!it.subcommands.is_empty() || !it.extra_subcommands.is_empty())
            });
            if has_subs {
                Mode::Subcommand {
                    parent,
                    // Keep the full suffix so multi-word subcommand names
                    // like "inspect github:list_prs" can be filtered by
                    // typing "/mcp inspect git".
                    token: after.to_ascii_lowercase(),
                }
            } else {
                Mode::Command {
                    token: cmd_tok.to_ascii_lowercase(),
                }
            }
        }
    }
}

/// Result of scoring one candidate against the filter.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ScoredItem {
    item_idx: usize,
    score: u32,
    name_hit: bool,
    indices: Vec<u32>,
}

pub(crate) fn fuzzy_atom(query: &str) -> Atom {
    Atom::new(
        query,
        CaseMatching::Ignore,
        Normalization::Smart,
        AtomKind::Fuzzy,
        false,
    )
}

/// Public fuzzy-score helper: rank a single `haystack` against a user
/// `needle`. Returns `None` if there is no match, or a score where
/// larger = better.
pub fn score_token(needle: &str, haystack: &str) -> Option<u32> {
    let n = needle.to_ascii_lowercase();
    let h = haystack.to_ascii_lowercase();

    if n.is_empty() {
        return Some(0);
    }

    let short_bonus = 100u32.saturating_sub(h.len().min(100) as u32);

    if h == n {
        return Some(1200 + short_bonus);
    }
    if h.starts_with(&n) {
        return Some(500 + short_bonus);
    }
    if h.contains(&n) {
        return Some(250 + short_bonus);
    }

    let mut matcher = Matcher::new(Config::DEFAULT);
    let atom = fuzzy_atom(&n);
    let mut buf = Vec::new();
    let hay = Utf32Str::new(&h, &mut buf);
    atom.score(hay, &mut matcher)
        .map(|s| s as u32 + short_bonus)
}

/// Score a single candidate against the token.
fn score_one(
    matcher: &mut Matcher,
    atom: &Atom,
    token: &str,
    item_idx: usize,
    item: &SlashItem,
) -> Option<ScoredItem> {
    let name = item.display_name();
    let name_lower = name.trim_start_matches('/').to_ascii_lowercase();

    // Primary: command name (without '/').
    let mut name_buf = Vec::new();
    let name_haystack = Utf32Str::new(name_lower.as_str(), &mut name_buf);
    let mut name_indices: Vec<u32> = Vec::new();
    let name_score = atom.indices(name_haystack, matcher, &mut name_indices);

    let name_hit = name_score.is_some();
    let base = if let Some(score) = name_score {
        u32::from(score)
    } else {
        let mut buf = Vec::new();
        let description = Utf32Str::new(item.description.as_ref(), &mut buf);
        u32::from(atom.score(description, matcher)?) / 2
    };

    let mut bonus = 0u32;
    if name_lower.starts_with(token) {
        bonus += 500;
    }
    if name_lower == token {
        bonus += 200;
    }
    bonus += item.usage_boost.min(150);

    let indices = if name_score.is_some() {
        name_indices
            .iter()
            .map(|i| i + u32::from(name.starts_with('/')))
            .collect()
    } else {
        Vec::new()
    };

    Some(ScoredItem {
        item_idx,
        score: base + bonus,
        name_hit,
        indices,
    })
}

/// Pure-logic slash command menu.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlashMenu {
    items: Vec<SlashItem>,
    /// Only materialize the children of the open parent, once per visit.
    sub_items: Vec<SlashItem>,
    filtered: Vec<usize>,
    highlights: Vec<Vec<u32>>,
    mode: Mode,
    // None is a search suggestion, Some is a deliberate keyboard selection.
    selected: Option<usize>,
}

impl SlashMenu {
    fn children(item: &SlashItem) -> Vec<SlashItem> {
        // Static subcommands from the compile-time registry.
        let static_items = item
            .subcommands
            .iter()
            .map(|(sub_name, sub_desc)| SlashItem {
                name: Cow::Owned(format!("{} {sub_name}", item.name)),
                description: Cow::Borrowed(sub_desc),
                ..Default::default()
            });
        // Dynamic subcommands injected at runtime (e.g. connected MCP
        // server names and tool identifiers).
        let dynamic_items = item
            .extra_subcommands
            .iter()
            .map(|(sub_name, sub_desc)| SlashItem {
                name: Cow::Owned(format!("{} {sub_name}", item.name)),
                description: Cow::Owned(sub_desc.clone()),
                ..Default::default()
            });
        static_items.chain(dynamic_items).collect()
    }

    pub fn new(items: Vec<SlashItem>) -> Self {
        let mut s = Self {
            items,
            sub_items: Vec::new(),
            filtered: Vec::new(),
            highlights: Vec::new(),
            mode: Mode::Command {
                token: String::new(),
            },
            selected: None,
        };
        s.reset_to_all();
        s
    }

    fn reset_to_all(&mut self) {
        // A bare slash is the user's command palette. Keep featured actions
        // at the top, but do not hide the rest of the TUI-native surface:
        // typed search should refine the same complete set rather than being
        // the only way to discover a command.
        let mut idx: Vec<usize> = (0..self.items.len()).collect();
        idx.sort_by(|&a, &b| {
            self.items[b]
                .primary
                .cmp(&self.items[a].primary)
                .then(self.items[b].usage_boost.cmp(&self.items[a].usage_boost))
                .then(a.cmp(&b))
        });
        self.filtered = idx;
        self.highlights = vec![Vec::new(); self.filtered.len()];
        self.selected = None;
    }

    /// Discovery can finish between an arrow key and Enter. Keep the
    /// explicit command identity, never the old position in a reordered list.
    pub fn refresh_children(&mut self, updated: &SlashItem) {
        let Some(item) = self.items.iter_mut().find(|item| item.name == updated.name) else {
            return;
        };
        item.extra_subcommands
            .clone_from(&updated.extra_subcommands);
        if !matches!(&self.mode, Mode::Subcommand { parent, .. } if parent == updated.name.as_ref())
        {
            return;
        }
        let selection = self
            .selected
            .and_then(|i| self.item(i))
            .map(|item| item.name.clone());
        self.sub_items = Self::children(updated);
        self.refilter();
        if let Some(name) = selection {
            self.selected =
                (0..self.len()).find(|&i| self.item(i).is_some_and(|item| item.name == name));
        }
    }

    /// Update the filter from a composer buffer.
    pub fn set_filter(&mut self, buffer: &str) {
        let new_mode = derive_mode(buffer, &self.items);
        if new_mode == self.mode {
            return;
        }
        if let Mode::Subcommand { parent, .. } = &new_mode
            && !matches!(&self.mode, Mode::Subcommand { parent: old, .. } if old == parent)
            && let Some(item) = self.items.iter().find(|item| item.name == parent.as_str())
        {
            self.sub_items = Self::children(item);
        }
        self.mode = new_mode;
        self.refilter();
    }

    fn refilter(&mut self) {
        self.selected = None;
        let (candidates, token) = match &self.mode {
            Mode::Command { token } => {
                if token.is_empty() {
                    self.reset_to_all();
                    return;
                }
                (&self.items, token)
            }
            Mode::Subcommand { token, .. } => {
                let candidates = &self.sub_items;
                if token.is_empty() {
                    self.filtered = (0..candidates.len()).collect();
                    self.highlights.clear();
                    return;
                }
                (candidates, token)
            }
        };

        let mut matcher = Matcher::new(Config::DEFAULT);
        let atom = fuzzy_atom(token);
        // A completed word fixes a subcommand path. Free-text matches in
        // sibling descriptions must not reintroduce unrelated actions.
        let prefix = completed_path_prefix(token);
        let mut scored: Vec<_> = candidates
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                prefix.is_none_or(|p| {
                    item.display_name()
                        .get(..p.len())
                        .is_some_and(|head| head.eq_ignore_ascii_case(p))
                })
            })
            .filter_map(|(i, item)| score_one(&mut matcher, &atom, token, i, item))
            .collect();
        scored.sort_by(|a, b| {
            b.name_hit
                .cmp(&a.name_hit)
                .then(b.score.cmp(&a.score))
                .then(
                    candidates[b.item_idx]
                        .usage_boost
                        .cmp(&candidates[a.item_idx].usage_boost),
                )
                .then(a.item_idx.cmp(&b.item_idx))
        });
        (self.filtered, self.highlights) =
            scored.into_iter().map(|s| (s.item_idx, s.indices)).unzip();
    }

    pub fn item(&self, index: usize) -> Option<&SlashItem> {
        let items = if self.is_subcommand_mode() {
            &self.sub_items
        } else {
            &self.items
        };
        items.get(*self.filtered.get(index)?)
    }

    #[cfg(test)]
    pub fn matches(&self) -> Vec<&SlashItem> {
        (0..self.len())
            .filter_map(|index| self.item(index))
            .collect()
    }

    pub fn is_subcommand_mode(&self) -> bool {
        matches!(self.mode, Mode::Subcommand { .. })
    }

    /// Enter accepts the first registered command prefix, but a suggestion
    /// must never substitute a fuzzy match or an argument (e.g. "/allow ").
    pub fn enter_item(&self, draft: &str) -> Option<&SlashItem> {
        self.submission_item(draft, true)
    }

    /// Queueing keeps an ambiguous draft unchanged unless a row was selected.
    pub fn followup_item(&self, draft: &str) -> Option<&SlashItem> {
        self.submission_item(draft, false)
    }

    fn submission_item(&self, draft: &str, accept_ambiguous: bool) -> Option<&SlashItem> {
        let item = self.selected_item()?;
        if self.selected.is_some() || draft == item.name {
            return Some(item);
        }
        if self.is_subcommand_mode() {
            return None;
        }
        match crate::cli::command_registry::resolve_command(draft) {
            Ok(name) if name == item.name.as_ref() => Some(item),
            Err(candidates)
                if accept_ambiguous && draft != "/" && candidates.contains(&item.name.as_ref()) =>
            {
                Some(item)
            }
            _ => None,
        }
    }

    /// Per-match highlight indices.
    pub fn match_indices(&self) -> &[Vec<u32>] {
        &self.highlights
    }

    pub fn move_up(&mut self) {
        if let Some(i) = self.selected() {
            self.selected = Some(if i == 0 { self.len() - 1 } else { i - 1 });
        }
    }

    pub fn move_down(&mut self, draft: &str) {
        // On an open parent or an incomplete path, the first child is only
        // a Tab suggestion. The first Down must land on it, not skip it.
        if self.is_subcommand_mode() && self.enter_item(draft).is_none() {
            self.go_first();
        } else if let Some(i) = self.selected() {
            self.selected = Some((i + 1) % self.len());
        }
    }

    pub fn page_down(&mut self, n: usize) {
        self.selected = self
            .selected()
            .map(|i| i.saturating_add(n).min(self.len() - 1));
    }

    pub fn page_up(&mut self, n: usize) {
        self.selected = self.selected().map(|i| i.saturating_sub(n));
    }

    pub fn go_first(&mut self) {
        self.select(0);
    }

    pub fn go_last(&mut self) {
        self.select(self.len().saturating_sub(1));
    }

    pub fn selected(&self) -> Option<usize> {
        (!self.is_empty()).then_some(self.selected.unwrap_or(0))
    }

    pub fn select(&mut self, index: usize) -> bool {
        if index >= self.len() {
            return false;
        }
        self.selected = Some(index);
        true
    }

    pub fn selected_item(&self) -> Option<&SlashItem> {
        self.item(self.selected()?)
    }

    pub fn len(&self) -> usize {
        self.filtered.len()
    }

    pub fn is_empty(&self) -> bool {
        self.filtered.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_slash_keeps_search_only_commands_after_featured_actions() {
        let mut menu = SlashMenu::new(vec![
            SlashItem {
                name: Cow::Borrowed("/later"),
                primary: false,
                ..Default::default()
            },
            SlashItem {
                name: Cow::Borrowed("/featured"),
                primary: true,
                ..Default::default()
            },
            SlashItem {
                name: Cow::Borrowed("/also-later"),
                primary: false,
                ..Default::default()
            },
        ]);

        let names = |menu: &SlashMenu| {
            menu.matches()
                .iter()
                .map(|item| item.name.to_string())
                .collect::<Vec<_>>()
        };
        let expected = vec![
            "/featured".to_string(),
            "/later".to_string(),
            "/also-later".to_string(),
        ];
        assert_eq!(names(&menu), expected);

        menu.set_filter("/");
        assert_eq!(names(&menu), expected);
    }
}
