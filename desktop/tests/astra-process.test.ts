import { EventEmitter } from 'node:events'
import { PassThrough, Writable } from 'node:stream'
import type { ChildProcessWithoutNullStreams, SpawnOptionsWithoutStdio } from 'node:child_process'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { AstraProcess, serveArgs, turnParams } from '../src/main/astra-process'

class FakeChild extends EventEmitter {
  stdin = new Writable({
    write: (chunk, _encoding, callback) => {
      const frame = JSON.parse(String(chunk)) as { id: number; method: string }
      const result = frame.method === 'initialize'
        ? { serverInfo: { name: 'astra-test', version: '0.2.15' } }
        : frame.method === 'thread/start'
          ? { thread: { id: 'thread-1' } }
          : { turn: { id: 'turn-1' } }
      queueMicrotask(() => {
        this.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: frame.id, result })}\n`)
      })
      callback()
    },
  })
  stdout = new PassThrough()
  stderr = new PassThrough()
  exitCode: number | null = null
  kill() {
    this.exitCode = 0
    this.emit('exit', 0)
    return true
  }
}

class ConcurrentChild extends EventEmitter {
  stdin = new Writable({
    write: (chunk, _encoding, callback) => {
      const frame = JSON.parse(String(chunk)) as { id: number; method: string }
      if (frame.method === 'initialize') {
        queueMicrotask(() => this.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: frame.id, result: {} })}\n`))
      } else {
        this.requests.push(frame)
      }
      callback()
    },
  })
  stdout = new PassThrough()
  stderr = new PassThrough()
  requests: Array<{ id: number; method: string; params?: Record<string, unknown> }> = []
  exitCode: number | null = null
  respond(frame: { id: number }, result: Record<string, unknown>) {
    this.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: frame.id, result })}\n`)
  }
  kill() {
    this.exitCode = 0
    this.emit('exit', 0)
    return true
  }
}

class SlowExitChild extends EventEmitter {
  stdin = new Writable({
    write: (chunk, _encoding, callback) => {
      const frame = JSON.parse(String(chunk)) as { id: number }
      queueMicrotask(() => this.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', id: frame.id, result: {} })}\n`))
      callback()
    },
  })
  stdout = new PassThrough()
  stderr = new PassThrough()
  exitCode: number | null = null
  signals: NodeJS.Signals[] = []

  kill(signal: NodeJS.Signals = 'SIGTERM') {
    this.signals.push(signal)
    if (signal === 'SIGKILL') queueMicrotask(() => this.emit('exit', null, signal))
    return true
  }
}

function fakeLauncher(_command: string, _args: string[], _options: SpawnOptionsWithoutStdio): ChildProcessWithoutNullStreams {
  return new FakeChild() as unknown as ChildProcessWithoutNullStreams
}

afterEach(() => {
  vi.useRealTimers()
})

describe('AstraProcess', () => {
  it('starts the App Server in the supplied Astra workspace directory', async () => {
    let cwd = ''
    const client = new AstraProcess('/test/astra', '/app/workspaces/codex/copy', 'test-model', (_command, _args, options) => {
      cwd = String(options.cwd)
      return new FakeChild() as unknown as ChildProcessWithoutNullStreams
    })
    await client.start()
    expect(cwd).toBe('/app/workspaces/codex/copy')
    await client.stop()
  })

  it('passes the private automation command path and conversation context to Astra', async () => {
    let options: SpawnOptionsWithoutStdio | undefined
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', (_command, _args, input) => {
      options = input
      return new FakeChild() as unknown as ChildProcessWithoutNullStreams
    }, [], {}, { PATH: '/app/bin', ASTRA_DESKTOP_AUTOMATION_CONVERSATION: 'conversation-1' })
    await client.start()
    expect(options?.env?.PATH).toBe('/app/bin')
    expect(options?.env?.ASTRA_DESKTOP_AUTOMATION_CONVERSATION).toBe('conversation-1')
    await client.stop()
  })

  it('initializes and correlates JSON-RPC responses with requests', async () => {
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', fakeLauncher)
    await client.start()
    await expect(client.request('thread/start', {})).resolves.toEqual({ thread: { id: 'thread-1' } })
    await expect(client.request('turn/start', { threadId: 'thread-1' })).resolves.toEqual({ turn: { id: 'turn-1' } })
    await client.stop()
  })

  it('correlates concurrent requests independently', async () => {
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', () => new ConcurrentChild() as unknown as ChildProcessWithoutNullStreams)
    await client.start()
    const child = (client as unknown as { child: ConcurrentChild }).child
    const first = client.request('turn/start', { threadId: 'thread-a' })
    const second = client.request('turn/start', { threadId: 'thread-b' })
    await vi.waitFor(() => expect(child.requests).toHaveLength(2))
    child.respond(child.requests[1], { turn: { id: 'turn-b' } })
    child.respond(child.requests[0], { turn: { id: 'turn-a' } })
    await expect(first).resolves.toEqual({ turn: { id: 'turn-a' } })
    await expect(second).resolves.toEqual({ turn: { id: 'turn-b' } })
    await client.stop()
  })

  it('emits streamed notifications without treating them as responses', async () => {
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', fakeLauncher)
    const deltas: string[] = []
    client.events.on('notification', (method: string, params: { delta?: string }) => {
      if (method === 'item/agentMessage/delta' && params.delta) deltas.push(params.delta)
    })
    await client.start()
    const child = (client as unknown as { child: FakeChild }).child
    child.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: '你好' } })}\n`)
    child.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'item/agentMessage/delta', params: { delta: '，Astra' } })}\n`)
    await client.request('thread/start', {})
    expect(deltas).toEqual(['你好', '，Astra'])
    await client.stop()
  })

  it('rejects pending requests when the child exits', async () => {
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', fakeLauncher)
    await client.start()
    const child = (client as unknown as { child: FakeChild }).child
    const pending = client.request('thread/resume', { threadId: 'missing' })
    child.exitCode = 1
    child.emit('exit', 1)
    await expect(pending).rejects.toThrow('Astra exited with code 1')
  })

  it('waits for exit and escalates when the child ignores SIGTERM', async () => {
    vi.useFakeTimers()
    const child = new SlowExitChild()
    const client = new AstraProcess('/test/astra', '/tmp', 'test-model', () => child as unknown as ChildProcessWithoutNullStreams)
    await client.start()

    const stopping = client.stop()
    await vi.advanceTimersByTimeAsync(800)
    expect(child.signals).toEqual(['SIGTERM'])

    await vi.advanceTimersByTimeAsync(1_000)
    expect(child.signals).toEqual(['SIGTERM', 'SIGKILL'])
    await stopping
  })
})

describe('serveArgs', () => {
  it('grants read access to the app-owned attachment directory and keeps instructions enabled', () => {
    expect(serveArgs('glm-5.3', ['/app/attachments'])).toEqual([
      '--model', 'glm-5.3', '--add-dir=/app/attachments', 'serve', 'stdio',
    ])
  })

  it('disables workspace instruction loading when requested', () => {
    expect(serveArgs('glm-5.3', [], { instructionsEnabled: false })).toEqual([
      '--model', 'glm-5.3', '--no-instructions', 'serve', 'stdio',
    ])
  })
})

describe('turnParams', () => {
  it('includes automation instructions only when supplied', () => {
    expect(turnParams('thread-1', '检查项目', {
      model: 'glm-5.3',
      permissionMode: 'accept_edits',
      developerInstructions: 'Use astra-desktop-automate.',
    })).toEqual({
      threadId: 'thread-1',
      input: [{ type: 'text', text: '检查项目' }],
      model: 'glm-5.3',
      permissionMode: 'accept_edits',
      developerInstructions: 'Use astra-desktop-automate.',
    })
  })

  it('uses the exact App Server field names and selected safeguards', () => {
    expect(turnParams('thread-1', '检查项目', { model: 'glm-5.3', permissionMode: 'accept_edits', reasoningEffort: 'low' })).toEqual({
      threadId: 'thread-1',
      input: [{ type: 'text', text: '检查项目' }],
      model: 'glm-5.3(thinking:low)',
      permissionMode: 'accept_edits',
    })
  })

  it('omits reasoning effort when no level is selected', () => {
    expect(turnParams('thread-1', '检查项目', { model: 'glm-5.3', permissionMode: 'accept_edits' }))
      .not.toHaveProperty('reasoningEffort')
  })

  it('passes workspace instructions through the App Server developer channel', () => {
    expect(turnParams('thread-1', '检查项目', {
      model: 'glm-5.3',
      permissionMode: 'accept_edits',
      workspaceInstructions: '只使用 pnpm',
    })).toMatchObject({ developerInstructions: '只使用 pnpm' })
  })

  it('combines automation and workspace instructions without dropping either', () => {
    expect(turnParams('thread-1', '检查项目', {
      model: 'glm-5.3',
      permissionMode: 'accept_edits',
      developerInstructions: 'Use astra-desktop-automate.',
      workspaceInstructions: '只使用 pnpm',
    })).toMatchObject({ developerInstructions: 'Use astra-desktop-automate.\n\n只使用 pnpm' })
  })
})
