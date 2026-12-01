import { ipcMain, type BrowserWindow } from 'electron'
import type { AstraEvent, DesktopApi, DesktopSnapshot, MessageStreamDelta } from '@shared/types'

export type DesktopCommands = Omit<DesktopApi, Extract<keyof DesktopApi, `on${string}`>>

export class DesktopIpc {
  private revision = 0

  constructor(private readonly currentWindow: () => BrowserWindow | null) {}

  register({ browser, ...commands }: DesktopCommands): void {
    this.registerCommands('astra:', commands)
    this.registerCommands('astra:browser.', browser)
  }

  nextRevision(): number {
    return ++this.revision
  }

  async publishSnapshot(read: () => Promise<DesktopSnapshot>): Promise<void> {
    if (!this.availableWindow()) return
    this.send('astra:snapshot', await read())
  }

  publishAstraEvent(conversationId: string, method: string, params: Record<string, unknown>, delta?: MessageStreamDelta): void {
    const event: AstraEvent = { conversationId, method, params }
    if (delta) event.messageDelta = { ...delta, revision: this.nextRevision() }
    this.send('astra:event', event)
  }

  send(channel: string, value: unknown): void {
    this.availableWindow()?.webContents.send(channel, value)
  }

  private availableWindow(): BrowserWindow | null {
    const window = this.currentWindow()
    return window && !window.isDestroyed() ? window : null
  }

  private registerCommands(prefix: string, commands: object): void {
    for (const [name, command] of Object.entries(commands)) {
      ipcMain.handle(`${prefix}${name}`, async (_event, ...args: unknown[]) => {
        try {
          return await (command as (...input: unknown[]) => Promise<unknown>)(...args)
        } catch (error) {
          throw new Error(error instanceof Error ? error.message : String(error))
        }
      })
    }
  }
}
