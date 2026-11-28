use std::{borrow::Cow, iter::Peekable, ops::Deref, path::Path, str::CharIndices};

type BashChars<'a> = Peekable<CharIndices<'a>>;

pub enum BashPathToken<'a> {
    Word(BashPathWord<'a>),
    Redirect(String),
}

pub struct BashPathWord<'a> {
    value: String,
    brace_source: Option<Box<BraceSource<'a>>>,
}

impl BashPathWord<'_> {
    pub fn as_str(&self) -> &str {
        &self.value
    }

    pub fn into_value(self) -> String {
        self.value
    }
}

impl Deref for BashPathWord<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

/// A workspace check examines shell path expressions. An operand check
/// separates redirections and passes the command's literal punctuation on
/// to the invoked program's operand grammar.
#[derive(Clone, Copy)]
pub enum BashPathScan {
    PathExpressions,
    CommandOperands,
}

/// Split shell words while keeping literal syntax distinct from expansion
/// syntax. This is a lexical view for path checks. Bash owns execution and
/// dynamic expansion.
pub fn bash_path_tokens(input: &str, scan: BashPathScan) -> Vec<BashPathToken<'_>> {
    use BashPathToken::{Redirect, Word};

    let mut tokens = Vec::new();
    let mut word = String::new();
    let mut word_start = None;
    let mut braces = BraceGroups::default();
    let mut plain_number = true;
    let mut chars = input.char_indices().peekable();
    let mut quote = None;
    let path_expressions = matches!(scan, BashPathScan::PathExpressions);

    let flush_word = |tokens: &mut Vec<_>,
                      word: &mut String,
                      start: &mut Option<usize>,
                      braces: &mut BraceGroups,
                      end| {
        if let Some(start) = start.take() {
            tokens.push(Word(BashPathWord {
                value: std::mem::take(word),
                brace_source: braces.finish(&input[start..end]).map(Box::new),
            }));
        }
    };

    while let Some((index, ch)) = chars.next() {
        match ch {
            '"' | '\'' if quote.is_none() || quote == Some(ch) => {
                quote = if quote.is_some() { None } else { Some(ch) };
                word_start.get_or_insert(index);
                plain_number = false;
            }
            '\\' if quote != Some('\'') => {
                if quote == Some('"')
                    && chars
                        .peek()
                        .is_some_and(|&(_, next)| !matches!(next, '$' | '`' | '"' | '\\' | '\n'))
                {
                    word.push(ch);
                } else if let Some((_, next)) = chars.next() {
                    if matches!(next, '\n' | '\r') {
                        continue;
                    }
                    push_literal(&mut word, next);
                }
                word_start.get_or_insert(index);
                plain_number = false;
            }
            '$' if quote != Some('\'') => {
                push_parameter_or_dollar(&mut word, &mut chars, quote);
                word_start.get_or_insert(index);
                plain_number = false;
            }
            '(' | ')' | ';' if !path_expressions && quote.is_none() => {
                word.push(LITERAL);
                word.push(ch);
                word_start.get_or_insert(index);
                plain_number = false;
            }
            '>' | '<' if !path_expressions && quote.is_none() => {
                let mut op = String::new();
                if plain_number && !word.is_empty() {
                    op.push_str(&word);
                    word.clear();
                    word_start = None;
                } else {
                    flush_word(&mut tokens, &mut word, &mut word_start, &mut braces, index);
                }
                plain_number = true;
                op.push(ch);
                if chars.next_if(|&(_, next)| next == ch).is_some() {
                    op.push(ch);
                }
                let operator = op.trim_start_matches(|ch: char| ch.is_ascii_digit());
                let suffix = match operator {
                    "<<" => Some('<'),
                    "<" => Some('>'),
                    ">" => Some('|'),
                    _ => None,
                };
                if let Some(suffix) = suffix
                    && chars.next_if(|&(_, next)| next == suffix).is_some()
                {
                    op.push(suffix);
                }
                if chars.next_if(|&(_, next)| next == '&').is_some() {
                    op.push('&');
                }
                tokens.push(Redirect(op));
            }
            ch if ch.is_whitespace() && quote.is_none() => {
                flush_word(&mut tokens, &mut word, &mut word_start, &mut braces, index);
                plain_number = true;
            }
            '{' | '}' | ',' if path_expressions && quote.is_none() => {
                let start = *word_start.get_or_insert(index);
                braces.observe(index - start, ch);
                word.push(ch);
                plain_number = false;
            }
            _ => {
                if quote.is_some()
                    || ch == '~' && (word_start.is_some() || !unquoted_tilde_prefix(chars.clone()))
                {
                    push_literal(&mut word, ch);
                } else {
                    word.push(ch);
                }
                word_start.get_or_insert(index);
                plain_number &= ch.is_ascii_digit() && quote.is_none();
            }
        }
    }

    flush_word(
        &mut tokens,
        &mut word,
        &mut word_start,
        &mut braces,
        input.len(),
    );
    tokens
}

struct BraceSource<'a> {
    word: &'a str,
    lists: BraceLists,
}

enum BraceLists {
    One(Vec<usize>),
    Multiple,
}

struct OpenBrace {
    start: usize,
    boundaries: Vec<usize>,
}

#[derive(Default)]
struct BraceGroups {
    open: Vec<OpenBrace>,
    lists: Option<BraceLists>,
}

impl BraceGroups {
    fn observe(&mut self, index: usize, ch: char) {
        match ch {
            '{' => self.open.push(OpenBrace {
                start: index,
                boundaries: Vec::new(),
            }),
            ',' => {
                if let Some(group) = self.open.last_mut() {
                    if group.boundaries.is_empty() {
                        group.boundaries.push(group.start);
                    }
                    group.boundaries.push(index);
                }
            }
            '}' => {
                if let Some(mut group) = self.open.pop()
                    && !group.boundaries.is_empty()
                {
                    group.boundaries.push(index);
                    self.lists = Some(match self.lists {
                        None => BraceLists::One(group.boundaries),
                        Some(_) => BraceLists::Multiple,
                    });
                }
            }
            _ => {}
        }
    }

    fn finish<'a>(&mut self, word: &'a str) -> Option<BraceSource<'a>> {
        self.open.clear();
        self.lists.take().map(|lists| BraceSource { word, lists })
    }
}

pub enum BashPathFormError<E> {
    UnresolvedBraceExpansion,
    Rejected(E),
}

impl BashPathWord<'_> {
    /// Visit the form used with brace expansion disabled, then each candidate
    /// of a bounded comma list. `path` is the whole word or its attached value.
    pub fn visit_path_forms<E>(
        &self,
        path: &str,
        mut visit: impl FnMut(&str) -> Result<(), E>,
    ) -> Result<(), BashPathFormError<E>> {
        use BashPathFormError::{Rejected, UnresolvedBraceExpansion};

        visit(path).map_err(Rejected)?;
        let Some(brace) = self.brace_source.as_deref() else {
            return Ok(());
        };
        let BraceLists::One(boundaries) = &brace.lists else {
            return Err(UnresolvedBraceExpansion);
        };
        let prefix = self
            .value
            .strip_suffix(path)
            .ok_or(UnresolvedBraceExpansion)?;
        let source = brace.word;
        let before = &source[..boundaries[0]];
        let after = &source[boundaries[boundaries.len() - 1] + 1..];
        let literal = source == self.value && !source.contains(['~', '$']);
        let mut candidate = String::new();
        for pair in boundaries.windows(2) {
            candidate.clear();
            candidate.push_str(before);
            candidate.push_str(&source[pair[0] + 1..pair[1]]);
            candidate.push_str(after);
            let tokens;
            let word = if literal {
                candidate.as_str()
            } else {
                tokens = bash_path_tokens(&candidate, BashPathScan::PathExpressions);
                match tokens.as_slice() {
                    [] => "",
                    [BashPathToken::Word(word)] => word.as_str(),
                    _ => return Err(UnresolvedBraceExpansion),
                }
            };
            visit(word.strip_prefix(prefix).ok_or(UnresolvedBraceExpansion)?).map_err(Rejected)?;
        }
        Ok(())
    }
}

/// Bash expands a tilde only when the whole prefix before the first
/// unquoted slash or word boundary is unquoted.
fn unquoted_tilde_prefix(mut tail: BashChars<'_>) -> bool {
    loop {
        skip_line_continuations(&mut tail);
        match tail.next().map(|(_, ch)| ch) {
            None | Some('/' | '|' | '&' | ';' | '(' | ')' | '<' | '>') => return true,
            Some(ch) if ch.is_whitespace() => return true,
            Some('\'' | '"' | '\\') => return false,
            Some(_) => {}
        }
    }
}

/// Consume a complete unbraced parameter before merging adjacent fragments.
/// A terminator keeps e.g. `$HO"ME"` distinct from `$HOME`.
fn push_parameter_or_dollar(word: &mut String, chars: &mut BashChars<'_>, quote: Option<char>) {
    skip_line_continuations(chars);
    let terminator = if quote.is_some() {
        QUOTED_PARAMETER
    } else {
        UNQUOTED_PARAMETER
    };
    match chars.peek().map(|&(_, ch)| ch) {
        Some(next) if next.is_ascii_alphabetic() || next == '_' => {
            word.push('$');
            push_parameter_name(word, chars);
            word.push_str(terminator);
        }
        Some(next)
            if next.is_ascii_digit() || matches!(next, '$' | '?' | '#' | '-' | '!' | '*' | '@') =>
        {
            word.push('$');
            word.push(next);
            chars.next();
        }
        Some('{') => {
            let mut fragment = chars.clone();
            fragment.next();
            let start = word.len();
            word.push_str("${");
            if push_parameter_name(word, &mut fragment)
                && fragment.next_if(|&(_, ch)| ch == '}').is_some()
            {
                word.push('}');
                word.push_str(terminator);
                *chars = fragment;
            } else {
                word.truncate(start);
                word.push('$');
            }
        }
        Some('(' | '[') => word.push('$'),
        Some('\'' | '"') if quote.is_none() => word.push('$'),
        _ => push_literal(word, '$'),
    }
}

fn skip_line_continuations(chars: &mut BashChars<'_>) {
    while chars.peek().is_some_and(|&(_, ch)| ch == '\\') {
        let mut rest = chars.clone();
        rest.next();
        if !rest.next().is_some_and(|(_, ch)| ch == '\n') {
            break;
        }
        *chars = rest;
    }
}

fn push_parameter_name(word: &mut String, chars: &mut BashChars<'_>) -> bool {
    skip_line_continuations(chars);
    if !chars
        .peek()
        .is_some_and(|&(_, ch)| ch.is_ascii_alphabetic() || ch == '_')
    {
        return false;
    }
    while let Some((_, ch)) = chars.next_if(|&(_, ch)| ch.is_ascii_alphanumeric() || ch == '_') {
        word.push(ch);
        skip_line_continuations(chars);
    }
    true
}

// NUL cannot occur in an executable shell word. The two-byte annotations
// leave ordinary words unchanged and do not reserve any valid filename bytes.
const LITERAL: char = '\0';
const QUOTED_PARAMETER: &str = "\0q";
const UNQUOTED_PARAMETER: &str = "\0p";

/// Ignore shell control punctuation the lexer found at an operand's edges.
/// Quoted or escaped punctuation is part of the filename.
pub fn trim_bash_control_punctuation(mut word: &str) -> &str {
    const CONTROLS: [&str; 3] = ["\0(", "\0)", "\0;"];
    while let Some(rest) = CONTROLS
        .iter()
        .find_map(|control| word.strip_prefix(control))
    {
        word = rest;
    }
    while let Some(rest) = CONTROLS
        .iter()
        .find_map(|control| word.strip_suffix(control))
    {
        word = rest;
    }
    word
}

fn literal_tag(ch: char) -> Option<char> {
    Some(match ch {
        '~' => 't',
        '$' => 'd',
        _ => return None,
    })
}

fn push_literal(word: &mut String, ch: char) {
    if let Some(tag) = literal_tag(ch) {
        word.push(LITERAL);
        word.push(tag);
    } else {
        word.push(ch);
    }
}

/// Mark literal argv from a parser that has already removed shell quoting.
pub fn mark_literal_bash_path_word(word: &mut String) {
    if word.contains(['~', '$']) {
        let mut marked = String::with_capacity(word.len());
        for ch in word.chars() {
            push_literal(&mut marked, ch);
        }
        *word = marked;
    }
}

/// The suffix of a recognized home-directory reference, before literal
/// annotations are decoded. An empty suffix denotes the home itself.
pub fn bash_home_suffix(word: &str) -> Option<&str> {
    word.strip_prefix('~')
        .and_then(directory_suffix)
        .or_else(|| {
            let (name, suffix, _) = parameter_parts(word)?;
            (name == "HOME").then(|| directory_suffix(suffix)).flatten()
        })
}

fn parameter_parts(word: &str) -> Option<(&str, &str, bool)> {
    let reference = word.strip_prefix('$')?;
    let variable = reference.strip_prefix('{').unwrap_or(reference);
    let end = variable
        .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        .unwrap_or(variable.len());
    let (name, mut suffix) = variable.split_at(end);
    if reference.starts_with('{') {
        suffix = suffix.strip_prefix('}')?;
    }
    if let Some(suffix) = suffix.strip_prefix(QUOTED_PARAMETER) {
        Some((name, suffix, true))
    } else {
        Some((name, suffix.strip_prefix(UNQUOTED_PARAMETER)?, false))
    }
}

fn directory_suffix(suffix: &str) -> Option<&str> {
    match suffix {
        "" => Some(""),
        tail => Some(tail.strip_prefix('/')?.trim_start_matches('/')),
    }
}

/// Expand statically known directory anchors in an already lexed path. The
/// workspace executor supplies directory values from its launch context.
pub fn resolve_bash_path_word<'a, 'dir>(
    word: &'a str,
    mut directory: impl FnMut(&str) -> Option<&'dir Path>,
) -> Result<Cow<'a, str>, &'static str> {
    if !word.starts_with('~') && !word.contains('$') {
        return Ok(decode_bash_path_word(word));
    }

    let mut rest = word;
    let mut output = String::new();
    let mut anchored = false;
    if let Some(tilde) = word.strip_prefix('~') {
        let name = tilde.split('/').next().unwrap_or_default();
        let anchor = match name {
            "" => Some("HOME"),
            "+" => Some("PWD"),
            "-" => Some("OLDPWD"),
            _ if !name.starts_with(['+', '-'])
                && name
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.')) =>
            {
                return Err("~user home-directory expansion");
            }
            _ => None,
        };
        if let Some(prefix) = anchor.and_then(&mut directory) {
            output.push_str(&prefix.to_string_lossy());
            rest = &tilde[name.len()..];
            anchored = true;
        }
    }

    while let Some(index) = rest.find('$') {
        let (prefix, reference) = rest.split_at(index);
        output.push_str(&decode_bash_path_word(prefix));
        if let Some((name, suffix, quoted)) = parameter_parts(reference)
            && let Some(value) = directory(name)
        {
            let value = value.to_string_lossy();
            if !quoted && value.contains([' ', '\t', '\n', '*', '?', '[']) {
                return Err("shell variable expansion that may produce multiple paths");
            }
            anchored |=
                rest.len() == word.len() && prefix.is_empty() && directory_suffix(suffix).is_some();
            output.push_str(&value);
            rest = suffix;
            continue;
        }
        if reference.as_bytes().get(1).is_some_and(|ch| {
            ch.is_ascii_alphanumeric()
                || matches!(
                    ch,
                    b'{' | b'_' | b'*' | b'@' | b'#' | b'?' | b'-' | b'$' | b'!'
                )
        }) {
            // The leading anchor still gives the lexical check a path prefix
            // when the running shell supplies the suffix.
            if !anchored {
                return Err("shell variable expansion");
            }
            rest = reference;
            break;
        }
        output.push('$');
        rest = &reference[1..];
    }
    output.push_str(&decode_bash_path_word(rest));
    Ok(Cow::Owned(output))
}

/// Decode the lexical annotations before using a word as a filename or
/// passing the decoded text to a nested shell parser.
pub fn decode_bash_path_word(word: &str) -> Cow<'_, str> {
    if !word.contains(LITERAL) {
        return Cow::Borrowed(word);
    }

    let mut decoded = String::with_capacity(word.len());
    let mut chars = word.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == LITERAL && chars.next_if(|next| matches!(next, 'q' | 'p')).is_some() {
            continue;
        }
        if ch == LITERAL
            && let Some(literal) = match chars.peek() {
                Some('t') => Some('~'),
                Some('d') => Some('$'),
                Some(control @ ('(' | ')' | ';')) => Some(*control),
                _ => None,
            }
        {
            chars.next();
            decoded.push(literal);
        } else {
            decoded.push(ch);
        }
    }
    Cow::Owned(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn brace_paths_keep_the_source_boundaries_of_attached_values() {
        let tokens = bash_path_tokens(
            r#"-f{plain,"draft,review"}.sed"#,
            BashPathScan::PathExpressions,
        );
        let [BashPathToken::Word(word)] = tokens.as_slice() else {
            panic!("expected one word");
        };
        let path = word.strip_prefix("-f").unwrap();
        let mut paths = Vec::new();
        assert!(
            word.visit_path_forms(path, |path| {
                paths.push(path.to_owned());
                Ok::<_, ()>(())
            })
            .is_ok()
        );
        assert_eq!(
            paths,
            ["{plain,draft,review}.sed", "plain.sed", "draft,review.sed"]
        );
    }

    #[test]
    fn home_reference_depends_on_source_syntax() {
        for (source, expected) in [
            ("~", Some("")),
            (r#"~/"fixture""#, Some("fixture")),
            (r#"~"/fixture""#, None),
            (r#"~\/fixture"#, None),
            (r#"~""/fixture"#, None),
            ("~\\\n/fixture", Some("fixture")),
            (r#""$HOME"/fixture"#, Some("fixture")),
            (r#""${HOME}/fixture""#, Some("fixture")),
            (
                concat!(r#""${H"#, "\\", "\n", r#"OME}//fixture""#),
                Some("fixture"),
            ),
            ("~//fixture", Some("fixture")),
            (r#""$"'HOME/fixture'"#, None),
            (r#"$HO"ME/fixture""#, None),
            (r#"$HO\ME/fixture"#, None),
            ("$HO\\\nME/fixture", Some("fixture")),
            (r#""$$HOME/fixture""#, None),
        ] {
            for scan in [BashPathScan::PathExpressions, BashPathScan::CommandOperands] {
                let tokens = bash_path_tokens(source, scan);
                let [BashPathToken::Word(word)] = tokens.as_slice() else {
                    panic!("expected one word for {source:?}");
                };
                assert_eq!(bash_home_suffix(word), expected, "{source:?}");
            }
        }
    }
}
