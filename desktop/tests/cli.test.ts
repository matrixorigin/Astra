import { describe, expect, it, vi } from 'vitest'
import { isProfileLoginError, startThreadWithAuthRecovery } from '../src/main/cli'

const profileError = "profile 'moi-environment-ext_account' is not logged in"

describe('startThreadWithAuthRecovery', () => {
  it('waits for credential refresh and retries a rejected thread start once', async () => {
    const request = vi.fn()
      .mockRejectedValueOnce(new Error(profileError))
      .mockResolvedValueOnce({ thread: { id: 'thread-recovered' } })
    const refresh = vi.fn().mockResolvedValue(undefined)

    await expect(startThreadWithAuthRecovery({ request }, refresh)).resolves.toEqual({
      thread: { id: 'thread-recovered' },
    })
    expect(refresh).toHaveBeenCalledTimes(1)
    expect(request).toHaveBeenCalledTimes(2)
    expect(request).toHaveBeenNthCalledWith(1, 'thread/start', {})
    expect(request).toHaveBeenNthCalledWith(2, 'thread/start', {})
  })

  it('does not retry thread creation when credential recovery fails', async () => {
    const request = vi.fn().mockRejectedValue(new Error(profileError))
    const refresh = vi.fn().mockRejectedValue(new Error('previous token rotation was interrupted; run astra login'))

    await expect(startThreadWithAuthRecovery({ request }, refresh)).rejects.toThrow('run astra login')
    expect(refresh).toHaveBeenCalledTimes(1)
    expect(request).toHaveBeenCalledTimes(1)
  })

  it('does not refresh or retry for unrelated thread start failures', async () => {
    const request = vi.fn().mockRejectedValue(new Error('service unavailable'))
    const refresh = vi.fn()

    await expect(startThreadWithAuthRecovery({ request }, refresh)).rejects.toThrow('service unavailable')
    expect(refresh).not.toHaveBeenCalled()
    expect(request).toHaveBeenCalledTimes(1)
  })

  it('matches only the CLI pre-admission profile login failure', () => {
    expect(isProfileLoginError(new Error(profileError))).toBe(true)
    expect(isProfileLoginError(new Error('MOI session is logged out; run astra login'))).toBe(false)
    expect(isProfileLoginError(new Error('profile has no server-issued account_id'))).toBe(false)
  })
})
