export type ThinkingSplit = {
  visibleText: string;
  reasoning: string;
  hasThinking: boolean;
  reasoningOpen: boolean;
};

const DSML_PREFIX = "[|\\uFF5C]{2}DSML[|\\uFF5C]{2}";
const DSML_TOOL_CALL_OPEN_RE = new RegExp(
  `<\\s*${DSML_PREFIX}tool_calls\\s*>`,
  "i",
);
const DSML_TOOL_CALL_CLOSE_RE = new RegExp(
  `<\\s*\\/\\s*${DSML_PREFIX}tool_calls\\s*>`,
  "i",
);

export function mergeTextDelta(current: string, delta: string) {
  if (!delta || current === delta || current.endsWith(delta)) {
    return current;
  }
  if (delta.slice(0, current.length) === current) {
    return delta;
  }
  return `${current}${delta}`;
}

export function stripDsmlToolCallBlocks(text: string) {
  let cursor = 0;
  let visible = "";

  for (;;) {
    const tail = text.slice(cursor);
    const open = DSML_TOOL_CALL_OPEN_RE.exec(tail);
    if (!open || open.index === undefined) {
      visible += tail;
      break;
    }

    const openStart = cursor + open.index;
    visible += text.slice(cursor, openStart);
    const bodyStart = openStart + open[0].length;
    const close = DSML_TOOL_CALL_CLOSE_RE.exec(text.slice(bodyStart));
    if (!close || close.index === undefined) {
      cursor = text.length;
      break;
    }
    cursor = bodyStart + close.index + close[0].length;
  }

  return visible.replace(/[ \t]+\n/g, "\n").replace(/\n{3,}/g, "\n\n").trim();
}

export function splitThinkingTags(text: string): ThinkingSplit {
  let visibleText = "";
  let reasoning = "";
  let cursor = 0;
  let open: string | null = null;
  let hasThinking = false;

  // Match on the original text. Folding the whole string can change UTF-16
  // offsets. Process markers in wire order, including an initial orphan close.
  for (const match of text.matchAll(/<(\/?)(think(?:ing)?)>/giu)) {
    const closing = match[1] === "/";
    const tag = match[2].toLowerCase();
    if (open && (!closing || tag !== open)) continue;
    const chunk = text.slice(cursor, match.index);
    if (closing) {
      reasoning += chunk;
      open = null;
    } else {
      visibleText += chunk;
      open = tag;
    }
    hasThinking = true;
    cursor = match.index + match[0].length;
  }
  if (open) reasoning += text.slice(cursor);
  else visibleText += text.slice(cursor);

  // Keep the stream's trimmed tail, but preserve Markdown indentation,
  // hard breaks and blank code lines when no protocol blocks were removed.
  const plainMarkdown = !hasThinking && !DSML_TOOL_CALL_OPEN_RE.test(text);
  return {
    visibleText: plainMarkdown ? text.trimEnd() : stripDsmlToolCallBlocks(visibleText),
    reasoning: stripDsmlToolCallBlocks(reasoning),
    hasThinking,
    reasoningOpen: open !== null,
  };
}
