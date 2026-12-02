import { describe, expect, it, vi } from 'vitest'
import { findExecutable, isProfileLoginError, parseAuthStatus, requireSupportedVersion, startThreadWithAuthRecovery } from '../src/main/cli'

const profileError = "profile 'moi-environment-ext_account' is not logged in"

describe('CLI compatibility', () => {
  it.each(['astra 0.2.15', 'astra 0.2.16', 'astra 0.3.0'])('accepts %s', (output) => {
    expect(requireSupportedVersion(output)).toBe(output.slice(6))
  })

  it.each(['astra 0.1.99', 'astra 0.2.4', 'unknown version'])('provides installation guidance for %s', (output) => {
    expect(() => requireSupportedVersion(output)).toThrow(/0\.2\.15.*ASTRA_DESKTOP_BIN/)
  })

  it('reports an invalid configured executable instead of silently falling back to PATH', async () => {
    vi.stubEnv('ASTRA_DESKTOP_BIN', '/dev/null/not-an-astra-executable')
    try {
      await expect(findExecutable()).rejects.toThrow('ASTRA_DESKTOP_BIN 指向的 Astra CLI 不可执行')
    } finally {
      vi.unstubAllEnvs()
    }
  })
})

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


describe('Astra CLI authentication status', () => {
  it.each([
    ['{"version":1,"state":"signed_in"}', true],
    ['{"version":1,"state":"refresh_in_progress"}', true],
    ['{"version":1,"state":"reauthentication_required"}', false],
    ['{"version":1,"state":"not_configured"}', false],
    ['{"version":1,"state":"signed_out","subject":"signed in fixture"}', false],
    ['{"version":1,"state":"future_state","subject":"signed in fixture"}', false],
    ['Signed in to MOI.\nAccount: example', true],
    ['Logged in to MOI.', true],
    ['Not signed in to MOI.\nRun astra login.', false],
    ['Profile is not logged in.', false],
    ['Signed in to MOI.\nSession expired.', false],
    ['Logged out.', false],
  ])('reads the CLI result for %s', (output, signedIn) => {
    expect(parseAuthStatus(output)).toMatchObject({ signedIn, loginState: 'idle' })
  })
})
