export function insertVoiceTranscript(current: string, transcript: string, start = current.length, end = start): string {
  const text = transcript.trim()
  if (!text) return current
  const safeStart = Math.max(0, Math.min(start, current.length))
  const safeEnd = Math.max(safeStart, Math.min(end, current.length))
  const before = current.slice(0, safeStart).replace(/\n+$/, '')
  const after = current.slice(safeEnd).replace(/^\n+/, '')
  return [before, text, after].filter(Boolean).join('\n')
}
