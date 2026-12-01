import { describe, expect, it, vi } from 'vitest'
import type { BrowserManager } from '../src/main/browser'
import type { DesktopAutomationDriver } from '../src/main/desktop-driver'
import { AutomationService } from '../src/main/automation-service'

function browserMock() {
  return {
    open: vi.fn().mockResolvedValue({ url: 'https://example.com' }),
    navigateAndWait: vi.fn().mockResolvedValue({ url: 'https://example.com' }),
    readPage: vi.fn().mockResolvedValue({ text: 'page' }),
    screenshot: vi.fn().mockResolvedValue({ path: '/app/screenshot.png' }),
    click: vi.fn().mockResolvedValue({ x: 10, y: 20 }),
    type: vi.fn().mockResolvedValue({ length: 5 }),
    download: vi.fn().mockResolvedValue({ path: '/app/download.txt' }),
  }
}

function desktopMock() {
  return {
    listApps: vi.fn().mockResolvedValue(['TextEdit']),
    activate: vi.fn().mockResolvedValue({ app: 'TextEdit' }),
    screenshot: vi.fn().mockResolvedValue({ path: '/app/desktop.png' }),
    click: vi.fn().mockResolvedValue({ x: 10, y: 20 }),
    type: vi.fn().mockResolvedValue({ length: 5 }),
    key: vi.fn().mockResolvedValue({ key: 'c' }),
    takeover: vi.fn().mockReturnValue({ mode: 'human' }),
    stop: vi.fn().mockReturnValue({ mode: 'idle' }),
  }
}

describe('AutomationService', () => {
  it('keeps model browser actions in the background', async () => {
    const browser = browserMock()
    const desktop = desktopMock()
    const service = new AutomationService(browser as unknown as BrowserManager, desktop as unknown as DesktopAutomationDriver)
    const signal = new AbortController().signal

    await service.execute('browser_navigate', { url: 'https://example.com' }, signal, 'conversation-a')
    await service.execute('browser_click', { text: 'Continue' }, signal, 'conversation-a')
    expect(browser.navigateAndWait).toHaveBeenCalledWith('https://example.com', signal, { visible: false })
    expect(browser.click).toHaveBeenCalledWith({ selector: undefined, text: 'Continue', x: undefined, y: undefined }, signal, { visible: false })
  })

  it('routes desktop input and takeover to the isolated conversation driver', async () => {
    const browser = browserMock()
    const desktop = desktopMock()
    const service = new AutomationService(browser as unknown as BrowserManager, desktop as unknown as DesktopAutomationDriver)
    const signal = new AbortController().signal

    await service.execute('desktop_activate', { app: 'TextEdit' }, signal, 'conversation-a')
    await service.execute('desktop_key', { key: 'c', modifiers: ['command'] }, signal, 'conversation-a')
    expect(desktop.activate).toHaveBeenCalledWith('TextEdit', signal, 'conversation-a')
    expect(desktop.key).toHaveBeenCalledWith('c', ['command'], signal, 'conversation-a')
    await expect(service.execute('desktop_takeover', {}, signal, 'conversation-a')).resolves.toEqual({ mode: 'human' })
    await expect(service.execute('desktop_type', {}, signal, 'conversation-a')).rejects.toThrow('文本无效')
  })

  it('does not start browser actions after cancellation', async () => {
    const browser = browserMock()
    const desktop = desktopMock()
    const service = new AutomationService(browser as unknown as BrowserManager, desktop as unknown as DesktopAutomationDriver)
    const controller = new AbortController()
    controller.abort()

    await expect(service.execute('browser_click', { text: 'Continue' }, controller.signal, 'conversation-a')).rejects.toThrow('已取消')
    expect(browser.click).not.toHaveBeenCalled()
  })

  it('forwards physical screenshot coordinates to the desktop driver', async () => {
    const desktop = desktopMock()
    const service = new AutomationService(browserMock() as unknown as BrowserManager, desktop as unknown as DesktopAutomationDriver)
    const signal = new AbortController().signal

    await service.execute('desktop_click', { x: 2000, y: 1000, coordinateSpace: 'physical' }, signal, 'conversation-a')
    expect(desktop.click).toHaveBeenCalledWith(2000, 1000, signal, 'conversation-a', 'physical')
  })
})
