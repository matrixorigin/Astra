import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, it } from 'vitest'
import { isAstraJournalPath, listAstraJournals, readAstraJournal, resolveAstraJournalSelection } from '../src/main/journal'

describe('Astra journal import', () => {
  it('reads turns, tools and usage directly from local JSONL', async () => {
    const directory = await mkdtemp(path.join(os.tmpdir(), 'astra-desktop-journal-'))
    const filePath = path.join(directory, 'session-1.jsonl')
    try {
      await writeFile(filePath, [
        JSON.stringify({ type: 'session_start', ts: '2026-11-26T07:00:00Z', session_id: 'session-1' }),
        JSON.stringify({ type: 'pipeline_feedback', ts: '2026-11-26T07:00:01Z', turn: 1, metadata: { runtime_feedback: { run_usage: { prompt: 100, completion: 20, cache_read: 30 } } } }),
        JSON.stringify({
          type: 'turn', ts: '2026-11-26T07:00:02Z', turn: 1, model: 'deepseek-v4.1-flash',
          user_input: 'Run pwd', assistant_output: '/workspace',
          tool_calls: [{ tool_call_id: 'tool-1', name: 'bash', ok: true, ms: 12, args_full: '{"command":"pwd"}', result_full: '/workspace' }],
        }),
        JSON.stringify({ type: 'transcript_item', ts: '2026-11-26T07:00:03Z', transcript_item: { message: { role: 'assistant', content: '/workspace' } } }),
      ].join('\n'))

      const journal = await readAstraJournal(filePath)
      expect(journal?.id).toBe('session-1')
      expect(journal?.title).toBe('Run pwd')
      expect(journal?.messages).toHaveLength(2)
      expect(journal?.messages[1].tools[0]).toMatchObject({ id: 'tool-1', name: 'bash', status: 'completed', durationMs: 12 })
      expect(journal?.messages[1].usage).toEqual({ input: 100, output: 20 })
      expect(journal?.messages[1].model).toBe('deepseek-v4.1-flash')
    } finally {
      await rm(directory, { recursive: true, force: true })
    }
  })

  it('lists only direct session journals, not nested runtime artifacts', async () => {
    const previousRoot = process.env.ASTRA_LOCAL_STATE_ROOT
    const root = await mkdtemp(path.join(os.tmpdir(), 'astra-desktop-root-'))
    process.env.ASTRA_LOCAL_STATE_ROOT = root
    try {
      const sessionsRoot = path.join(root, 'sessions', 'v1', 'users', 'account', 'sessions')
      const journalPath = path.join(sessionsRoot, 'session-1.jsonl')
      const nestedPath = path.join(sessionsRoot, 'session-1', 'step_events.jsonl')
      await mkdir(path.dirname(nestedPath), { recursive: true })
      await writeFile(journalPath, '{}\n')
      await writeFile(nestedPath, '{}\n')

      expect(isAstraJournalPath(journalPath)).toBe(true)
      expect(isAstraJournalPath(nestedPath)).toBe(false)
      expect(await listAstraJournals()).toEqual([journalPath])
    } finally {
      if (previousRoot === undefined) delete process.env.ASTRA_LOCAL_STATE_ROOT
      else process.env.ASTRA_LOCAL_STATE_ROOT = previousRoot
      await rm(root, { recursive: true, force: true })
    }
  })

  it('imports only discovered journals that were explicitly selected', () => {
    const available = ['/source/selected.jsonl', '/source/unselected.jsonl']

    expect(resolveAstraJournalSelection(available, ['/source/selected.jsonl', '/outside/other.jsonl'])).toEqual(['/source/selected.jsonl'])
    expect(resolveAstraJournalSelection(available, [])).toEqual([])
    expect(() => resolveAstraJournalSelection(available, undefined)).toThrow('请选择要导入的 Astra 会话。')
  })
})
