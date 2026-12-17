export type SkillMentionPart =
  | { kind: 'text'; text: string }
  | { kind: 'skill'; text: string; skillName: string };

const SKILL_NAME_BOUNDARY = /[A-Za-z0-9_.-]/;

export function normalizeSkillMentionNames(skills?: string[]) {
  if (!Array.isArray(skills)) {
    return [];
  }

  const seen = new Set<string>();
  const result: string[] = [];
  for (const skill of skills) {
    const normalized = skill.trim().replace(/^\/+/, '');
    if (!normalized || seen.has(normalized)) {
      continue;
    }
    seen.add(normalized);
    result.push(normalized);
  }
  return result;
}

export function splitSkillMentions(content: string, skills?: string[]): SkillMentionPart[] {
  const names = normalizeSkillMentionNames(skills);

  if (!content || names.length === 0) {
    return [{ kind: 'text', text: content }];
  }

  const candidates = names.map((name) => ({
    name,
    needle: `/${name.toLowerCase()}`,
  })).sort((left, right) =>
    right.needle.length - left.needle.length || right.name.length - left.name.length,
  );
  const folded = content.toLowerCase();
  const contextual = content.includes('Σ');
  // Only allocate a boundary map if lowercase expands the original text.
  // Leave offsets inside an expansion unmapped (e.g. /i must not match /İ).
  let offsets: number[] | undefined;
  if (folded.length !== content.length) {
    offsets = [0];
    let source = 0;
    let target = 0;
    for (const char of content) {
      source += char.length;
      target += char.toLowerCase().length;
      offsets[target] = source;
    }
  }
  const parts: SkillMentionPart[] = [];
  let cursor = 0;
  let textStart = 0;

  while (cursor < folded.length) {
    const slash = folded.indexOf('/', cursor);
    if (slash < 0) {
      break;
    }
    cursor = slash + 1;
    const start = offsets ? offsets[slash] : slash;
    // Greek final sigma depends on surrounding letters. Fold each distinct
    // source span once in isolation when that context can affect a match.
    const local = contextual ? new Map<number, string>() : null;
    for (const candidate of candidates) {
      const foldedEnd = slash + candidate.needle.length;
      const end = offsets ? offsets[foldedEnd] : foldedEnd;
      if (end === undefined || end > content.length || (content[end] && SKILL_NAME_BOUNDARY.test(content[end]))) {
        continue;
      }
      if (local) {
        if (!local.has(end)) {
          local.set(end, content.slice(start, end).toLowerCase());
        }
        if (local.get(end) !== candidate.needle) {
          continue;
        }
      } else if (!folded.startsWith(candidate.needle, slash)) {
        continue;
      }
      if (textStart < start) {
        parts.push({ kind: 'text', text: content.slice(textStart, start) });
      }
      parts.push({ kind: 'skill', text: content.slice(start, end), skillName: candidate.name });
      cursor = foldedEnd;
      textStart = end;
      break;
    }
  }

  if (textStart < content.length) {
    parts.push({ kind: 'text', text: content.slice(textStart) });
  }

  return parts.length ? parts : [{ kind: 'text', text: content }];
}
