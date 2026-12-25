import { describe, expect, it, vi } from 'vitest'
import type { AuthInfo } from '../src/shared/types'
import { AstraLoginFlow } from '../src/main/auth-login'

function status(signedIn: boolean): AuthInfo {
  return {
    signedIn,
    summary: signedIn ? 'Signed in to MOI.' : 'Not signed in to MOI.',
    loginState: 'idle',
  }
}

describe('AstraLoginFlow', () => {
  it('starts one login, then connects after the CLI finishes and confirms authorization', async () => {
    const login = Promise.withResolvers<void>()
    const launch = vi.fn(() => login.promise)
    const readStatus = vi.fn().mockResolvedValueOnce(status(false)).mockResolvedValueOnce(status(true))
    const onChange = vi.fn()
    const flow = new AstraLoginFlow({ readStatus, onChange, launch })

    const first = flow.start('/test/astra')
    await flow.start('/test/astra')
    expect(flow.pending).toBe(true)
    await vi.waitFor(() => expect(launch).toHaveBeenCalledTimes(1))
    expect(launch).toHaveBeenCalledWith('/test/astra', expect.any(AbortSignal))
    expect(onChange).toHaveBeenLastCalledWith(expect.objectContaining({ loginState: 'waiting' }))

    login.resolve()
    await first
    expect(readStatus).toHaveBeenCalledTimes(2)
    expect(onChange).toHaveBeenLastCalledWith(status(true))
    expect(flow.pending).toBe(false)
  })

  it('reuses an authenticated CLI session', async () => {
    const launch = vi.fn()
    const onChange = vi.fn()
    const flow = new AstraLoginFlow({ readStatus: async () => status(true), onChange, launch })

    await flow.start('/test/astra')
    expect(launch).not.toHaveBeenCalled()
    expect(onChange).toHaveBeenLastCalledWith(status(true))
  })

  it('shows a retryable error when the CLI exits without an authenticated session', async () => {
    const readStatus = vi.fn()
      .mockResolvedValueOnce(status(false)).mockResolvedValueOnce(status(false))
      .mockResolvedValueOnce(status(false)).mockResolvedValueOnce(status(true))
    const onChange = vi.fn()
    const flow = new AstraLoginFlow({ readStatus, onChange, launch: async () => {} })

    await flow.start('/test/astra')
    expect(onChange).toHaveBeenLastCalledWith(expect.objectContaining({ signedIn: false, loginState: 'error' }))
    expect(flow.pending).toBe(false)

    await flow.start('/test/astra')
    expect(onChange).toHaveBeenLastCalledWith(status(true))
  })

  it('cancels the CLI on shutdown and ignores a late completion', async () => {
    const login = Promise.withResolvers<void>()
    const launch = vi.fn((_executable: string, _signal: AbortSignal) => login.promise)
    const readStatus = vi.fn().mockResolvedValue(status(false))
    const onChange = vi.fn()
    const flow = new AstraLoginFlow({ readStatus, onChange, launch })

    const running = flow.start('/test/astra')
    await vi.waitFor(() => expect(launch).toHaveBeenCalledTimes(1))
    flow.stop()
    expect(launch.mock.calls[0][1].aborted).toBe(true)

    login.resolve()
    await running
    expect(readStatus).toHaveBeenCalledTimes(1)
    expect(onChange).toHaveBeenCalledTimes(1)
    expect(flow.pending).toBe(false)
  })
})
