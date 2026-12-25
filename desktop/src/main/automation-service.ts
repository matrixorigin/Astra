import type { BrowserManager } from './browser'
import type { DesktopAutomationDriver } from './desktop-driver'
import type { DesktopCoordinateSpace } from '@shared/automation'

export class AutomationService {
  constructor(
    private readonly browser: BrowserManager,
    private readonly desktop: DesktopAutomationDriver,
  ) {}

  async execute(action: string, input: Record<string, unknown>, signal?: AbortSignal, conversationId = ''): Promise<unknown> {
    const args = objectArgs(input)
    throwIfAborted(signal)
    switch (action) {
      case 'browser_open':
        return this.browser.open(optionalUrl(args.url), signal, { visible: false })
      case 'browser_navigate':
        return this.browser.navigateAndWait(requiredString(args.url, '网址'), signal, { visible: false })
      case 'browser_read':
        return this.browser.readPage(signal, { visible: false })
      case 'browser_screenshot':
        return this.browser.screenshot(signal, { visible: false })
      case 'browser_click':
        return this.browser.click({
          selector: optionalString(args.selector),
          text: optionalString(args.text),
          x: optionalNumber(args.x),
          y: optionalNumber(args.y),
        }, signal, { visible: false })
      case 'browser_type':
        return this.browser.type({
          selector: requiredString(args.selector, '选择器'),
          text: requiredString(args.text, '文本', 20_000, false),
          clear: args.clear === true,
        }, signal, { visible: false })
      case 'browser_download':
        return this.browser.download({
          url: optionalUrl(args.url),
          selector: optionalString(args.selector),
        }, signal, { visible: false })
      case 'desktop_list_apps':
        return this.desktop.listApps(signal)
      case 'desktop_activate':
        return this.desktop.activate(requiredString(args.app, '应用名称'), signal, conversationId)
      case 'desktop_screenshot':
        return this.desktop.screenshot(signal)
      case 'desktop_click':
        return this.desktop.click(
          requiredNumber(args.x, 'x'),
          requiredNumber(args.y, 'y'),
          signal,
          conversationId,
          desktopCoordinateSpace(args.coordinateSpace),
        )
      case 'desktop_type':
        return this.desktop.type(requiredString(args.text, '文本', 4000, false), signal, conversationId)
      case 'desktop_key':
        return this.desktop.key(requiredString(args.key, '按键'), stringArray(args.modifiers), signal, conversationId)
      case 'desktop_takeover':
        return this.desktop.takeover()
      case 'desktop_stop':
        return this.desktop.stop()
      default:
        throw new Error(`未知自动化动作：${action}`)
    }
  }
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw new Error('浏览器自动化已取消。')
}

function desktopCoordinateSpace(value: unknown): DesktopCoordinateSpace {
  if (value === undefined) return 'dip'
  if (value === 'dip' || value === 'physical') return value
  throw new Error('桌面点击坐标空间无效。')
}

function objectArgs(value: Record<string, unknown>): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : {}
}

function requiredString(value: unknown, label: string, maxLength = 2000, allowEmpty = true): string {
  if (typeof value !== 'string' || (!allowEmpty && !value)) throw new Error(`${label}无效。`)
  if (value.length > maxLength) throw new Error(`${label}长度无效。`)
  return value
}

function optionalString(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined
}

function optionalUrl(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined
}

function requiredNumber(value: unknown, label: string): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) throw new Error(`${label}坐标无效。`)
  return value
}

function optionalNumber(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined
}

function stringArray(value: unknown): string[] {
  if (value === undefined) return []
  if (!Array.isArray(value) || value.some((item) => typeof item !== 'string')) throw new Error('按键修饰符无效。')
  return value as string[]
}
