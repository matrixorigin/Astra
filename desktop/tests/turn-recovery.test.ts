import { afterEach, describe, expect, it, vi } from 'vitest'
import { describeTurnError, isActiveRunError, isIntentionalInterruption, withActiveRunRetry } from '../src/main/turn-recovery'

afterEach(() => {
  vi.useRealTimers()
})

describe('turn recovery', () => {
  it('recognizes App Server active-run conflicts', () => {
    expect(isActiveRunError(new Error('[invalid_request] Error: session already has an active run'))).toBe(true)
    expect(isActiveRunError(new Error('thread already has an active run'))).toBe(true)
    expect(isActiveRunError(new Error('model unavailable'))).toBe(false)
  })

  it('treats provider failure text after a user stop as an interruption', () => {
    expect(isIntentionalInterruption('failed', true)).toBe(true)
    expect(isIntentionalInterruption('interrupted', true)).toBe(true)
    expect(isIntentionalInterruption('failed', false)).toBe(false)
    expect(isIntentionalInterruption('completed', true)).toBe(false)
  })

  it('retries active-run conflicts with backoff', async () => {
    vi.useFakeTimers()
    const operation = vi.fn()
      .mockRejectedValueOnce(new Error('session already has an active run'))
      .mockRejectedValueOnce(new Error('session already has an active run'))
      .mockResolvedValueOnce('started')

    const result = withActiveRunRetry(operation, 3, 100)
    await vi.advanceTimersByTimeAsync(100)
    await vi.advanceTimersByTimeAsync(200)

    await expect(result).resolves.toBe('started')
    expect(operation).toHaveBeenCalledTimes(3)
  })

  it('does not retry unrelated failures', async () => {
    const operation = vi.fn().mockRejectedValue(new Error('model unavailable'))
    await expect(withActiveRunRetry(operation, 3, 1)).rejects.toThrow('model unavailable')
    expect(operation).toHaveBeenCalledTimes(1)
  })

  it('returns actionable Chinese messages for known failures', () => {
    expect(describeTurnError(new Error('session already has an active run'))).toContain('结束上一个任务')
    expect(describeTurnError(new Error('turn/start timed out.'))).toContain('响应超时')
    expect(describeTurnError(new Error('model unavailable'))).toBe('model unavailable')
  })
})
