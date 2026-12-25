export type DiffLineKind = 'addition' | 'deletion' | 'meta' | 'hunk' | 'context'

export function diffLineKind(line: string): DiffLineKind {
  if (line.startsWith('@@')) return 'hunk'
  if (line.startsWith('+++') || line.startsWith('---') || /^(diff |index |new file |deleted file |rename |similarity |old mode |new mode |Binary )/.test(line)) return 'meta'
  if (line.startsWith('+')) return 'addition'
  if (line.startsWith('-')) return 'deletion'
  return 'context'
}
