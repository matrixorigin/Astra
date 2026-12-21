//! Read `[@namespace/status] body` entries in CLI previews and edge context.
//! Ordinary memory tool writes do not require a tag. The body is opaque here.

#[derive(Debug, PartialEq, Eq)]
pub struct MemoryEntry<'a> {
    pub ns: &'a str,
    pub status: &'a str,
    pub body: &'a str,
}

impl<'a> MemoryEntry<'a> {
    pub fn parse(content: &'a str) -> Option<Self> {
        let (tag, body) = content.trim_start().strip_prefix("[@")?.split_once(']')?;
        let (ns, status) = tag.split_once('/')?;
        Some(Self {
            ns,
            status,
            body: body.trim(),
        })
    }

    pub fn memory_type(&self) -> &'static str {
        match self.ns {
            "task" | "swap" | "session" => "working",
            "plan" => "procedural",
            "episode" => "episodic",
            "pref" => "profile",
            _ => "semantic",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_tag_without_rewriting_the_body() {
        let content = "  [@pref/active]  项目摘要\n\n补充详情\n<!--layer:detail-->\n[a/b]  ";
        let entry = MemoryEntry::parse(content).unwrap();
        assert_eq!(entry.ns, "pref");
        assert_eq!(entry.status, "active");
        assert_eq!(
            entry.body,
            "项目摘要\n\n补充详情\n<!--layer:detail-->\n[a/b]"
        );
        assert_eq!(MemoryEntry::parse("[@task/done]").unwrap().body, "");
    }

    #[test]
    fn untagged_or_incomplete_entries_have_no_protocol_label() {
        for content in ["", "plain text", "[@noslash] body", "[@pref/active"] {
            assert!(MemoryEntry::parse(content).is_none(), "{content}");
        }
    }

    #[test]
    fn namespace_selects_the_memory_type() {
        for (ns, kind) in [
            ("task", "working"),
            ("swap", "working"),
            ("session", "working"),
            ("plan", "procedural"),
            ("episode", "episodic"),
            ("pref", "profile"),
            ("fact", "semantic"),
            ("knowledge", "semantic"),
            ("insight", "semantic"),
            ("lesson", "semantic"),
            ("feedback", "semantic"),
            ("unknown", "semantic"),
            ("", "semantic"),
        ] {
            let content = format!("[@{ns}/active] body");
            assert_eq!(MemoryEntry::parse(&content).unwrap().memory_type(), kind);
        }
    }
}
