//! Operand roles shared by shell risk analysis and protected path checks.

pub fn is_gnu_grep(command: &str) -> bool {
    matches!(command, "grep" | "egrep" | "fgrep")
}

#[derive(Clone, Copy)]
pub enum GrepFlagValue {
    Pattern,
    PatternFile,
    File,
    PathSelector,
    Data,
    Directories,
}

/// Outer `None` means the option's operand effect is unknown.
pub fn grep_option<'a>(
    command: &str,
    arg: &'a str,
    recursive: &mut bool,
) -> Option<Option<(GrepFlagValue, Option<&'a str>)>> {
    use GrepFlagValue::{Data, Directories, File, PathSelector, Pattern, PatternFile};
    let gnu = is_gnu_grep(command);
    let ripgrep = command == "rg";
    if let Some(long) = arg.strip_prefix("--") {
        let (name, attached) = match long.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (long, None),
        };
        let kind = match name {
            "regexp" => Pattern,
            "match" if command == "ack" => Pattern,
            "file" if gnu || ripgrep => PatternFile,
            "exclude-from" if gnu => File,
            "ignore-file" if ripgrep => File,
            "directories" if gnu => Directories,
            "recursive" | "dereference-recursive" if gnu => {
                *recursive = true;
                return Some(None);
            }
            "include" if gnu => PathSelector,
            "binary-files" | "devices" | "label" | "exclude" | "exclude-dir"
            | "group-separator"
                if gnu =>
            {
                Data
            }
            "glob" | "iglob" if ripgrep => PathSelector,
            "color" | "colors" | "encoding" | "replace" if ripgrep => Data,
            "hidden" | "no-hidden" | "heading" | "no-heading" if ripgrep && attached.is_none() => {
                return Some(None);
            }
            "after-context" | "before-context" | "context" | "max-count" => Data,
            "ignore-case" | "invert-match" | "line-number" | "with-filename" | "no-filename"
            | "fixed-strings" | "count" | "quiet" | "word-regexp" | "line-regexp"
            | "byte-offset" | "only-matching" | "color" => {
                return Some(None);
            }
            "colour"
            | "extended-regexp"
            | "basic-regexp"
            | "perl-regexp"
            | "no-ignore-case"
            | "null-data"
            | "no-messages"
            | "silent"
            | "line-buffered"
            | "text"
            | "files-without-match"
            | "files-with-matches"
            | "initial-tab"
            | "null"
            | "no-group-separator"
            | "binary"
                if gnu =>
            {
                return Some(None);
            }
            _ => return None,
        };
        return Some(Some((kind, attached)));
    }

    let short = arg.strip_prefix('-')?;
    for (index, flag) in short.char_indices() {
        let kind = match flag {
            'e' => Pattern,
            'f' if gnu || ripgrep => PatternFile,
            'f' if command == "ag" => continue,
            'A' | 'B' | 'C' | 'm' => Data,
            'd' if gnu => Directories,
            'D' if gnu => Data,
            'r' | 'R' if gnu => {
                *recursive = true;
                continue;
            }
            'E'
            | 'P'
            | 'G'
            | 'a'
            | 'H'
            | 'h'
            | 'L'
            | 's'
            | 'b'
            | 'I'
            | 'T'
            | 'Z'
            | 'z'
            | 'U'
            | 'V'
            | '0'..='9'
                if gnu =>
            {
                continue;
            }
            'g' if ripgrep => PathSelector,
            'E' | 'r' if ripgrep => Data,
            'b' | 'H' | 'N' | 'P' | 's' | 'S' | 'u' | 'U' if ripgrep => continue,
            'i' | 'v' | 'n' | 'F' | 'c' | 'q' | 'w' | 'x' | 'l' | 'o' => continue,
            _ => return None,
        };
        // A value-taking letter consumes the rest of the cluster as data.
        if !gnu && !ripgrep && (!matches!(kind, Pattern | PatternFile) || short.len() != 1) {
            return None;
        }
        let rest = &short[index + flag.len_utf8()..];
        return Some(Some((kind, (!rest.is_empty()).then_some(rest))));
    }
    Some(None)
}
