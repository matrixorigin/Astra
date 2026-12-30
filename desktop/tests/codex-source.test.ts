import { describe, expect, it, vi } from 'vitest'

vi.mock('electron', () => ({ app: { getPath: () => '/tmp/astra-test' } }))

import { isArchivedCodexRollout, isCodexImportConversationPath } from '../src/main/codex-import'

describe('Codex archived session detection', () => {
  it('recognizes absolute and relative archived rollout paths', () => {
    expect(isArchivedCodexRollout('/tmp/codex', '/tmp/codex/archived_sessions/2026/11/session.jsonl')).toBe(true)
    expect(isArchivedCodexRollout('/tmp/codex', 'archived_sessions/2026/11/session.jsonl')).toBe(true)
  })

  it('keeps active sessions and similarly named directories', () => {
    expect(isArchivedCodexRollout('/tmp/codex', '/tmp/codex/sessions/2026/11/session.jsonl')).toBe(false)
    expect(isArchivedCodexRollout('/tmp/codex', '/tmp/codex/archived_sessions_backup/session.jsonl')).toBe(false)
  })

  it('only treats app-owned Codex snapshot files as deletable copies', () => {
    expect(isCodexImportConversationPath('/tmp/astra-test/imports/codex/conversations/session.json')).toBe(true)
    expect(isCodexImportConversationPath('/tmp/codex/sessions/session.jsonl')).toBe(false)
    expect(isCodexImportConversationPath('/tmp/astra-test/imports/codex/conversations/../manifest.json')).toBe(false)
  })
})
