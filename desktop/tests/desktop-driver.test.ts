import { beforeEach, describe, expect, it, vi } from 'vitest'

const execFileMock = vi.hoisted(() => vi.fn())

vi.mock('node:child_process', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:child_process')>()
  return { ...actual, execFile: execFileMock }
})

vi.mock('electron', () => ({
  app: { isPackaged: false },
  screen: { getPrimaryDisplay: () => ({ size: { width: 1440, height: 900 }, scaleFactor: 2 }) },
}))

import { appleScriptString, buildClickScript, buildKeyScript, buildPasteScript, DesktopAutomationDriver, toDesktopPoint } from '../src/main/desktop-driver'

beforeEach(() => {
  execFileMock.mockReset()
  execFileMock.mockImplementation((_file: string, _args: string[], _options: unknown, callback: (error: Error | null, stdout: string, stderr: string) => void) => {
    callback(null, '', '')
  })
})

describe('desktop automation driver', () => {
  it('escapes AppleScript strings instead of interpolating executable syntax', () => {
    expect(appleScriptString('say "hello"\nnext')).toBe('"say \\"hello\\"\\nnext"')
    expect(buildPasteScript()).toBe('tell application "System Events" to key code 9 using {command down}')
    expect(buildClickScript(120, 80)).toBe('tell application "System Events" to click at {120, 80}')
  })

  it('builds validated key combinations', () => {
    expect(buildKeyScript('c', ['command'])).toBe('tell application "System Events" to key code 8 using {command down}')
    expect(buildKeyScript('return', [])).toBe('tell application "System Events" to key code 36')
    expect(() => buildKeyScript('c', ['command down'])).toThrow('修饰符无效')
    expect(() => buildKeyScript('not-a-key', [])).toThrow('按键')
  })

  it('keeps the desktop target isolated per conversation', async () => {
    const driver = new DesktopAutomationDriver()
    await driver.activate('TextEdit', undefined, 'conversation-a')
    await driver.activate('Mail', undefined, 'conversation-b')
    execFileMock.mockClear()

    await driver.key('a', ['command'], undefined, 'conversation-a')
    expect(execFileMock).toHaveBeenCalledTimes(1)
    const script = String(execFileMock.mock.calls[0]?.[1]?.[1])
    expect(script).toContain('tell application "TextEdit" to activate')
    expect(script).not.toContain('tell application "Mail" to activate')
  })

  it('does not restore a conversation target after its process is released', async () => {
    const driver = new DesktopAutomationDriver()
    let finishActivation: ((error: Error | null, stdout: string, stderr: string) => void) | undefined
    execFileMock.mockImplementation((_file: string, _args: string[], _options: unknown, callback: (error: Error | null, stdout: string, stderr: string) => void) => {
      finishActivation = callback
    })
    const pending = driver.activate('TextEdit', undefined, 'conversation-a')
    const rejection = expect(pending).rejects.toThrow('会话已关闭')
    await vi.waitFor(() => expect(execFileMock).toHaveBeenCalled())

    driver.releaseConversation('conversation-a')
    finishActivation?.(null, '', '')
    await rejection
    await expect(driver.key('a', [], undefined, 'conversation-a')).rejects.toThrow('desktop_activate')
  })

  it('requires each conversation to activate an app before desktop input', async () => {
    const driver = new DesktopAutomationDriver()
    await expect(driver.key('a', [], undefined, 'conversation-a')).rejects.toThrow('desktop_activate')
    expect(execFileMock).not.toHaveBeenCalled()
  })

  it('converts physical screenshot coordinates to macOS screen points', async () => {
    expect(toDesktopPoint(2000, 1000, 2, 'physical')).toEqual({ x: 1000, y: 500 })
    const driver = new DesktopAutomationDriver()
    await expect(driver.click(2000, 1000, undefined, '', 'physical')).resolves.toEqual({ x: 1000, y: 500 })
    expect(() => driver.click(1440, 900)).toThrow('超出屏幕范围')
  })

  it('blocks automatic input while the user has taken over', async () => {
    const driver = new DesktopAutomationDriver()
    expect(driver.takeover().mode).toBe('human')
    await expect(driver.type('should not run')).rejects.toThrow('人工接管')
    expect(driver.resume().mode).toBe('idle')
    expect(driver.stop().mode).toBe('stopped')
    await expect(driver.type('should not run')).rejects.toThrow('已停止')
    expect(driver.resume().mode).toBe('idle')
  })
})
