import { describe, expect, it, vi } from 'vitest'
import { AppCloseGuard } from '../src/main/app-close-guard'

function event() {
  return { preventDefault: vi.fn() }
}

describe('AppCloseGuard', () => {
  it('allows closing without a confirmation when no tasks are running', () => {
    const confirm = vi.fn()
    const guard = new AppCloseGuard({
      runningTaskCount: () => 0,
      confirm,
      pauseTasks: vi.fn(),
      quit: vi.fn(),
      reportPauseError: vi.fn(),
    })
    const closeEvent = event()

    expect(guard.handleClose(closeEvent)).toBe(false)
    expect(closeEvent.preventDefault).not.toHaveBeenCalled()
    expect(confirm).not.toHaveBeenCalled()
  })

  it('keeps the app open when the user cancels', async () => {
    const pauseTasks = vi.fn()
    const quit = vi.fn()
    const guard = new AppCloseGuard({
      runningTaskCount: () => 2,
      confirm: vi.fn().mockResolvedValue(false),
      pauseTasks,
      quit,
      reportPauseError: vi.fn(),
    })
    const closeEvent = event()

    expect(guard.handleClose(closeEvent)).toBe(true)
    await guard.requestClose()

    expect(closeEvent.preventDefault).toHaveBeenCalledOnce()
    expect(pauseTasks).not.toHaveBeenCalled()
    expect(quit).not.toHaveBeenCalled()
  })

  it('pauses before quitting and allows the confirmed quit to proceed', async () => {
    const calls: string[] = []
    const guard = new AppCloseGuard({
      runningTaskCount: () => 1,
      confirm: vi.fn().mockImplementation(async () => {
        calls.push('confirm')
        return true
      }),
      pauseTasks: vi.fn().mockImplementation(async () => {
        calls.push('pause')
      }),
      quit: vi.fn().mockImplementation(() => {
        calls.push('quit')
      }),
      reportPauseError: vi.fn(),
    })

    await guard.requestClose()
    const confirmedQuit = event()

    expect(calls).toEqual(['confirm', 'pause', 'quit'])
    expect(guard.handleClose(confirmedQuit)).toBe(false)
    expect(confirmedQuit.preventDefault).not.toHaveBeenCalled()
  })

  it('reports a pause failure without quitting and permits a later retry', async () => {
    const reportPauseError = vi.fn()
    const quit = vi.fn()
    const pauseTasks = vi.fn()
      .mockRejectedValueOnce(new Error('interrupt timed out'))
      .mockResolvedValueOnce(undefined)
    const guard = new AppCloseGuard({
      runningTaskCount: () => 1,
      confirm: vi.fn().mockResolvedValue(true),
      pauseTasks,
      quit,
      reportPauseError,
    })

    await guard.requestClose()
    expect(reportPauseError).toHaveBeenCalledWith(new Error('interrupt timed out'))
    expect(quit).not.toHaveBeenCalled()

    await guard.requestClose()
    expect(pauseTasks).toHaveBeenCalledTimes(2)
    expect(quit).toHaveBeenCalledOnce()
  })

  it('shares one confirmation and keeps intercepting close while settlement is pending', async () => {
    let finishPause: (() => void) | undefined
    let running = 1
    const confirm = vi.fn().mockResolvedValue(true)
    const pauseTasks = vi.fn().mockImplementation(() => new Promise<void>((resolve) => {
      running = 0
      finishPause = resolve
    }))
    const quit = vi.fn()
    const guard = new AppCloseGuard({
      runningTaskCount: () => running,
      confirm,
      pauseTasks,
      quit,
      reportPauseError: vi.fn(),
    })

    const firstClose = event()
    guard.handleClose(firstClose)
    await vi.waitFor(() => expect(pauseTasks).toHaveBeenCalledOnce())

    const secondClose = event()
    expect(guard.handleClose(secondClose)).toBe(true)
    expect(secondClose.preventDefault).toHaveBeenCalledOnce()
    expect(confirm).toHaveBeenCalledOnce()
    expect(quit).not.toHaveBeenCalled()

    finishPause?.()
    await guard.requestClose()
    expect(quit).toHaveBeenCalledOnce()
  })
})
