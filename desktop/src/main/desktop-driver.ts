import { execFile, spawn } from 'node:child_process'
import { mkdir } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'
import { app, screen } from 'electron'
import type { AutomationState, DesktopCoordinateSpace, DesktopScreenshotResult } from '@shared/automation'
import { automationScreenshotRoot } from './automation-paths'

const execute = promisify(execFile)
const KEY_CODES: Record<string, number> = {
  a: 0, b: 11, c: 8, d: 2, e: 14, f: 3, g: 5, h: 4, i: 34, j: 38,
  k: 40, l: 37, m: 46, n: 45, o: 31, p: 35, q: 12, r: 15, s: 1, t: 17,
  u: 32, v: 9, w: 13, x: 7, y: 16, z: 6,
  '0': 29, '1': 18, '2': 19, '3': 20, '4': 21, '5': 23, '6': 22, '7': 26, '8': 28, '9': 25,
  return: 36,
  enter: 36,
  tab: 48,
  escape: 53,
  space: 49,
  delete: 51,
  backspace: 51,
  forwarddelete: 117,
  home: 115,
  end: 119,
  pageup: 116,
  pagedown: 121,
  left: 123,
  right: 124,
  down: 125,
  up: 126,
}
const MODIFIERS = new Set(['command', 'option', 'control', 'shift'])

export function appleScriptString(value: string): string {
  return `"${value.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\r', '\\r').replaceAll('\n', '\\n')}"`
}

export function buildClickScript(x: number, y: number): string {
  return `tell application "System Events" to click at {${x}, ${y}}`
}

export function buildPasteScript(): string {
  return 'tell application "System Events" to key code 9 using {command down}'
}

export function buildKeyScript(key: string, modifiers: string[]): string {
  const normalizedKey = key.toLowerCase()
  const normalizedModifiers = [...new Set(modifiers.map((modifier) => modifier.toLowerCase()))]
  if (normalizedModifiers.some((modifier) => !MODIFIERS.has(modifier))) throw new Error('桌面按键修饰符无效。')
  const using = normalizedModifiers.length
    ? ` using {${normalizedModifiers.map((modifier) => `${modifier} down`).join(', ')}}`
    : ''
  if (KEY_CODES[normalizedKey] !== undefined) {
    return `tell application "System Events" to key code ${KEY_CODES[normalizedKey]}${using}`
  }
  if (normalizedKey.length !== 1) throw new Error('桌面按键必须是单字符或受支持的按键名。')
  return `tell application "System Events" to keystroke ${appleScriptString(key)}${using}`
}

export function toDesktopPoint(x: number, y: number, scaleFactor: number, coordinateSpace: DesktopCoordinateSpace): { x: number; y: number } {
  const divisor = coordinateSpace === 'physical' ? scaleFactor : 1
  return { x: x / divisor, y: y / divisor }
}

function runDesktopInputHelper(executable: string, args: string[], input: Buffer = Buffer.alloc(0)): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const child = spawn(executable, args, { stdio: ['pipe', 'pipe', 'pipe'] })
    const chunks: Buffer[] = []
    let size = 0
    let stderr = ''
    let settled = false
    const fail = (error: Error): void => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      reject(error)
    }
    const timer = setTimeout(() => {
      child.kill('SIGKILL')
      fail(new Error('桌面输入助手超时。'))
    }, 10_000)
    child.stdout.on('data', (chunk: Buffer) => {
      size += chunk.length
      if (size > 32 * 1024 * 1024) {
        child.kill('SIGKILL')
        fail(new Error('剪贴板快照超过 32 MB 限制。'))
      } else chunks.push(chunk)
    })
    child.stderr.on('data', (chunk: Buffer) => { stderr = (stderr + chunk.toString('utf8')).slice(-8_000) })
    child.on('error', fail)
    child.on('close', (code) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      if (code === 0) resolve(Buffer.concat(chunks))
      else reject(new Error(stderr.trim() || `桌面输入助手退出，代码 ${code ?? 'unknown'}。`))
    })
    child.stdin.on('error', fail)
    child.stdin.end(input)
  })
}

export class DesktopAutomationDriver {
  private state: AutomationState = { mode: 'idle', activeApp: '', lastAction: '', error: '' }
  private queue: Promise<unknown> = Promise.resolve()
  private suspended = false
  private revision = 0
  private readonly activeApps = new Map<string, string>()
  private readonly conversationEpochs = new Map<string, number>()
  private readonly listeners = new Set<(state: AutomationState) => void>()

  constructor(private readonly onStateChange: (state: AutomationState) => void = () => undefined) {}

  getState(): AutomationState {
    return { ...this.state }
  }

  subscribe(listener: (state: AutomationState) => void): () => void {
    this.listeners.add(listener)
    listener(this.getState())
    return () => this.listeners.delete(listener)
  }

  takeover(): AutomationState {
    this.suspended = true
    this.revision += 1
    this.update({ mode: 'human', lastAction: '用户已人工接管，自动鼠标和键盘操作已暂停。', error: '' })
    return this.getState()
  }

  resume(): AutomationState {
    this.suspended = false
    this.revision += 1
    this.update({ mode: 'idle', lastAction: '用户已恢复桌面自动化。', error: '' })
    return this.getState()
  }

  stop(): AutomationState {
    this.suspended = true
    this.revision += 1
    this.activeApps.clear()
    this.conversationEpochs.clear()
    this.update({ mode: 'stopped', activeApp: '', lastAction: '桌面自动化已停止。', error: '' })
    return this.getState()
  }

  releaseConversation(conversationId: string): void {
    this.activeApps.delete(conversationId)
    this.conversationEpochs.set(conversationId, (this.conversationEpochs.get(conversationId) || 0) + 1)
  }

  reportError(message: string): AutomationState {
    this.update({ mode: 'idle', error: message })
    return this.getState()
  }

  listApps(signal?: AbortSignal): Promise<string[]> {
    const revision = this.revision
    return this.run('列出运行中的应用', async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      const { stdout } = await execute('/usr/bin/osascript', ['-e', 'tell application "System Events" to get name of every application process'], { timeout: 10_000 })
      return [...new Set(stdout.split(',').map((name) => name.trim()).filter(Boolean))].sort((a, b) => a.localeCompare(b, 'zh-CN'))
    }, revision, signal)
  }

  activate(app: string, signal?: AbortSignal, conversationId = ''): Promise<{ app: string }> {
    const name = app.trim()
    if (!name || name.length > 160) throw new Error('应用名称无效。')
    const revision = this.revision
    const conversationEpoch = conversationId ? this.conversationEpochs.get(conversationId) || 0 : 0
    return this.run(`激活应用 ${name}`, async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      await execute('/usr/bin/osascript', ['-e', `tell application ${appleScriptString(name)} to activate`], { timeout: 10_000 })
      await new Promise((resolve) => setTimeout(resolve, 250))
      this.assertActive(revision, signal)
      if (conversationId && (this.conversationEpochs.get(conversationId) || 0) !== conversationEpoch) {
        throw new Error('桌面自动化会话已关闭。')
      }
      if (conversationId) this.activeApps.set(conversationId, name)
      this.update({ activeApp: name })
      return { app: name }
    }, revision, signal)
  }

  screenshot(signal?: AbortSignal): Promise<DesktopScreenshotResult> {
    const revision = this.revision
    return this.run('截取桌面屏幕', async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      const root = automationScreenshotRoot()
      await mkdir(root, { recursive: true })
      const filePath = path.join(root, `desktop-${crypto.randomUUID()}.png`)
      await execute('/usr/sbin/screencapture', ['-x', '-t', 'png', filePath], { timeout: 15_000 })
      const display = screen.getPrimaryDisplay()
      return {
        path: filePath,
        width: Math.round(display.size.width * display.scaleFactor),
        height: Math.round(display.size.height * display.scaleFactor),
        scaleFactor: display.scaleFactor,
      }
    }, revision, signal)
  }

  click(x: number, y: number, signal?: AbortSignal, conversationId = '', coordinateSpace: DesktopCoordinateSpace = 'dip'): Promise<{ x: number; y: number }> {
    const display = screen.getPrimaryDisplay()
    const scale = coordinateSpace === 'physical' ? display.scaleFactor : 1
    const width = display.size.width * scale
    const height = display.size.height * scale
    if (!Number.isFinite(x) || !Number.isFinite(y) || x < 0 || y < 0 || x >= width || y >= height) {
      throw new Error('桌面点击坐标超出屏幕范围。')
    }
    const point = toDesktopPoint(x, y, display.scaleFactor, coordinateSpace)
    const revision = this.revision
    return this.run(`点击桌面坐标 ${Math.round(point.x)}, ${Math.round(point.y)}`, async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      this.assertActive(revision, signal)
      const script = this.desktopInputScript(buildClickScript(Math.round(point.x), Math.round(point.y)), conversationId)
      await execute('/usr/bin/osascript', ['-e', script], { timeout: 10_000 })
      return { x: Math.round(point.x), y: Math.round(point.y) }
    }, revision, signal)
  }

  type(text: string, signal?: AbortSignal, conversationId = ''): Promise<{ length: number }> {
    if (!text || text.length > 4000) throw new Error('桌面输入文本长度无效。')
    const revision = this.revision
    return this.run('向桌面应用输入文本', async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      const helper = app.isPackaged
        ? path.join(process.resourcesPath, 'app.asar.unpacked', 'out', 'main', 'desktop-input')
        : path.join(__dirname, 'desktop-input')
      const snapshot = await runDesktopInputHelper(helper, ['snapshot'])
      this.assertActive(revision, signal)
      let expectedCount = 0n
      try {
        const count = await runDesktopInputHelper(helper, ['set'], Buffer.from(text, 'utf8'))
        expectedCount = BigInt(count.toString('ascii').trim())
        this.assertActive(revision, signal)
        const script = this.desktopInputScript(buildPasteScript(), conversationId)
        await execute('/usr/bin/osascript', ['-e', script], { timeout: 10_000 })
        await new Promise((resolve) => setTimeout(resolve, 150))
        this.assertActive(revision, signal)
      } finally {
        const restore = Buffer.alloc(8 + snapshot.length)
        restore.writeBigUInt64LE(expectedCount, 0)
        snapshot.copy(restore, 8)
        await runDesktopInputHelper(helper, ['restore'], restore)
      }
      return { length: text.length }
    }, revision, signal)
  }

  key(key: string, modifiers: string[] = [], signal?: AbortSignal, conversationId = ''): Promise<{ key: string; modifiers: string[] }> {
    const script = buildKeyScript(key, modifiers)
    const revision = this.revision
    return this.run(`发送桌面按键 ${key}`, async () => {
      if (process.platform !== 'darwin') throw new Error('通用桌面自动化目前仅支持 macOS。')
      this.assertActive(revision, signal)
      const inputScript = this.desktopInputScript(script, conversationId)
      await execute('/usr/bin/osascript', ['-e', inputScript], { timeout: 10_000 })
      return { key, modifiers }
    }, revision, signal)
  }

  private desktopInputScript(script: string, conversationId: string): string {
    const name = conversationId ? this.activeApps.get(conversationId) || '' : this.state.activeApp
    if (!name) {
      if (conversationId) throw new Error('请先为当前会话调用 desktop_activate。')
      return script
    }
    return `tell application ${appleScriptString(name)} to activate\ndelay 0.15\n${script}`
  }

  private run<T>(description: string, action: (revision: number, signal?: AbortSignal) => Promise<T>, expectedRevision: number, signal?: AbortSignal): Promise<T> {
    const executeAction = async (): Promise<T> => {
      if (signal?.aborted || expectedRevision !== this.revision) throw new Error('桌面自动化已停止。')
      if (this.suspended || this.state.mode === 'human') throw new Error(this.suspended && this.state.mode === 'human' ? '用户正在人工接管，请等待用户恢复桌面自动化。' : '桌面自动化已停止。')
      const revision = this.revision
      this.update({ mode: 'running', lastAction: description, error: '' })
      try {
        const result = await action(revision, signal)
        this.assertActive(revision, signal)
        return result
      } catch (error) {
        if (revision === this.revision && !this.suspended && this.getState().mode !== 'human' && this.getState().mode !== 'stopped') {
          this.update({ mode: 'idle', error: error instanceof Error ? error.message : String(error) })
        }
        throw error
      } finally {
        if (this.getState().mode !== 'human' && this.getState().mode !== 'stopped') this.update({ mode: 'idle' })
      }
    }
    const result = this.queue.then(executeAction, executeAction)
    this.queue = result.then(() => undefined, () => undefined)
    return result
  }

  private assertActive(revision: number, signal?: AbortSignal): void {
    if (signal?.aborted || this.suspended || this.state.mode === 'human' || revision !== this.revision) {
      throw new Error(this.state.mode === 'human' ? '用户正在人工接管，请等待用户恢复桌面自动化。' : '桌面自动化已停止。')
    }
  }

  private update(patch: Partial<AutomationState>): void {
    this.state = { ...this.state, ...patch }
    const snapshot = this.getState()
    this.onStateChange(snapshot)
    for (const listener of this.listeners) listener(snapshot)
  }
}
