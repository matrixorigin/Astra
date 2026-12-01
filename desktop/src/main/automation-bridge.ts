import { createHmac } from 'node:crypto'
import { chmod, mkdir, rm, writeFile } from 'node:fs/promises'
import net from 'node:net'
import path from 'node:path'
import type { AutomationService } from './automation-service'
import { automationRoot, automationRuntimePath, automationSocketPath, automationWrapperPath } from './automation-paths'

type BridgeRequest = {
  method?: string
  params?: { token?: string; action?: string; args?: Record<string, unknown>; conversationId?: string }
}

export class AutomationBridge {
  private readonly server = net.createServer()
  private readonly sockets = new Set<net.Socket>()
  private readonly token = crypto.randomUUID()
  private started = false

  constructor(
    private readonly service: AutomationService,
    private readonly authorize: (conversationId: string) => Promise<boolean>,
  ) {}

  async start(): Promise<void> {
    if (this.started) return
    const root = automationRoot()
    const socketPath = automationSocketPath()
    const runtimePath = automationRuntimePath()
    const wrapperPath = automationWrapperPath()
    await mkdir(root, { recursive: true, mode: 0o700 })
    await mkdir(path.dirname(wrapperPath), { recursive: true, mode: 0o700 })
    await rm(socketPath, { force: true })
    await writeFile(runtimePath, `${JSON.stringify({ socketPath }, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 })
    const cliPath = path.join(__dirname, 'automation-cli.js')
    const wrapper = [
      '#!/bin/sh',
      'set -eu',
      'export ELECTRON_RUN_AS_NODE=1',
      `export ASTRA_DESKTOP_AUTOMATION_RUNTIME=${shellQuote(runtimePath)}`,
      `exec ${shellQuote(process.execPath)} ${shellQuote(cliPath)} "$@"`,
      '',
    ].join('\n')
    await writeFile(wrapperPath, wrapper, { encoding: 'utf8', mode: 0o700 })
    await chmod(wrapperPath, 0o700)
    this.server.on('connection', (socket) => {
      this.sockets.add(socket)
      socket.once('close', () => this.sockets.delete(socket))
      this.handleConnection(socket)
    })
    try {
      await new Promise<void>((resolve, reject) => {
        this.server.once('error', reject)
        this.server.listen(socketPath, () => {
          this.server.off('error', reject)
          resolve()
        })
      })
    } catch (error) {
      if (this.server.listening) await new Promise<void>((resolve) => this.server.close(() => resolve()))
      await rm(socketPath, { force: true })
      throw error
    }
    await chmod(socketPath, 0o600)
    this.started = true
  }

  async stop(): Promise<void> {
    this.started = false
    for (const socket of this.sockets) socket.destroy()
    this.sockets.clear()
    if (this.server.listening) await new Promise<void>((resolve) => this.server.close(() => resolve()))
    await rm(automationSocketPath(), { force: true })
    await rm(automationRuntimePath(), { force: true })
  }

  tokenFor(conversationId: string): string {
    return createHmac('sha256', this.token).update(conversationId).digest('hex')
  }

  private handleConnection(socket: net.Socket): void {
    const controller = new AbortController()
    let buffer = ''
    socket.setEncoding('utf8')
    socket.on('error', () => undefined)
    socket.on('close', () => controller.abort())
    socket.on('data', (chunk: string) => {
      buffer += chunk
      if (buffer.length > 64 * 1024) {
        socket.destroy()
        return
      }
      let newline = buffer.indexOf('\n')
      while (newline >= 0) {
        const line = buffer.slice(0, newline).trim()
        buffer = buffer.slice(newline + 1)
        if (line) void this.handleLine(socket, line, controller.signal)
        newline = buffer.indexOf('\n')
      }
    })
  }

  private async handleLine(socket: net.Socket, line: string, signal: AbortSignal): Promise<void> {
    let request: BridgeRequest
    try {
      request = JSON.parse(line) as BridgeRequest
    } catch {
      this.send(socket, { ok: false, error: '自动化请求格式无效。' })
      return
    }
    if (request.method !== 'execute' || !request.params?.action) {
      this.send(socket, { ok: false, error: '未知自动化请求。' })
      return
    }
    try {
      const conversationId = request.params.conversationId || ''
      if (!conversationId || !await this.authorize(conversationId)) throw new Error('自动化会话不存在或已关闭。')
      if (request.params.token !== this.tokenFor(conversationId)) throw new Error('自动化桥接认证失败。')
      if (signal.aborted) throw new Error('自动化调用已取消。')
      const result = await this.service.execute(request.params.action, request.params.args || {}, signal, conversationId)
      this.send(socket, { ok: true, result })
    } catch (error) {
      this.send(socket, { ok: false, error: error instanceof Error ? error.message : String(error) })
    }
  }

  private send(socket: net.Socket, value: unknown): void {
    if (!socket.destroyed) socket.write(`${JSON.stringify(value)}\n`)
  }
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`
}
