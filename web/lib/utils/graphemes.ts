export const graphemeSegmenter = typeof Intl.Segmenter === 'function'
  ? new Intl.Segmenter(undefined, { granularity: 'grapheme' })
  : null;

// The budget is in UTF-16 units. Keep the cluster straddling the cut intact.
export function graphemePrefix(text: string, limit: number) {
  if (text.length <= limit) return text;
  const boundary = graphemeSegmenter?.segment(text).containing(limit);
  if (boundary) return text.slice(0, boundary.index);

  // Older browsers can still avoid splitting surrogate pairs.
  const end = text.charCodeAt(limit);
  return text.slice(0, end >= 0xdc00 && end <= 0xdfff ? limit - 1 : limit);
}

export function graphemeSuffix(text: string, limit: number) {
  if (text.length <= limit) return text;
  const start = text.length - limit;
  // Skip the last discarded cluster, including any part that crosses the cut.
  const boundary = graphemeSegmenter?.segment(text).containing(start - 1);
  if (boundary) return text.slice(boundary.index + boundary.segment.length);

  const first = text.charCodeAt(start);
  return text.slice(first >= 0xdc00 && first <= 0xdfff ? start + 1 : start);
}
