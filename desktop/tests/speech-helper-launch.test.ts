import { EventEmitter } from 'node:events'
import { mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { createConnection } from 'node:net'
import type { Socket } from 'node:net'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { launchSpeechHelperProcess, speechHelperBundlePath } from '../src/main/speech-helper-process'
import type { SpeechLaunchProcess } from '../src/main/speech-helper-process'
import { VoiceInputService } from '../src/main/speech-recognition'

class FakeLauncher extends EventEmitter implements SpeechLaunchProcess {
  killed = false

  kill(): boolean {
    this.killed = true
    return true
  }
}

const roots: string[] = []

function temporaryRoot(): string {
  const root = mkdtempSync(path.join(tmpdir(), 'astra-speech-launch-test-'))
  roots.push(root)
  return root
}

function helperFixture(root: string): string {
  const bundle = path.join(root, 'astra-speech.app')
  const executableDirectory = path.join(bundle, 'Contents', 'MacOS')
  mkdirSync(executableDirectory, { recursive: true })
  const helperPath = path.join(executableDirectory, 'astra-speech')
  writeFileSync(helperPath, 'fixture')
  return helperPath
}

afterEach(() => {
  vi.useRealTimers()
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true })
})

describe('speech helper system launch', () => {
  it('launches a new background app instance and exchanges the voice protocol over a private socket', async () => {
    const root = temporaryRoot()
    const helperPath = helperFixture(root)
    const launcher = new FakeLauncher()
    let launchedSocket: Socket | undefined
    let launchedSocketPath = ''
    let resolveClosed: () => void = () => {}
    const closed = new Promise<void>(resolve => { resolveClosed = resolve })
    const commands: object[] = []
    const service = new VoiceInputService({
      helperPath,
      env: {},
      tempRoot: root,
      launchApplication: (bundlePath, args) => {
        expect(bundlePath).toBe(speechHelperBundlePath(helperPath))
        expect(args.slice(0, 3)).toEqual(['-n', '-a', bundlePath])
        expect(args).toContain('--stderr')
        expect(args.slice(-3)).toEqual(['--args', '--socket', expect.any(String)])
        launchedSocketPath = args.at(-1)!
        launchedSocket = createConnection(launchedSocketPath)
        let buffer = ''
        launchedSocket.on('connect', () => launchedSocket!.write('{"type":"ready"}\n'))
        launchedSocket.on('data', chunk => {
          buffer += chunk.toString()
          let newline = buffer.indexOf('\n')
          while (newline >= 0) {
            const command = JSON.parse(buffer.slice(0, newline))
            commands.push(command)
            buffer = buffer.slice(newline + 1)
            if (command.type === 'start') launchedSocket!.write('{"type":"recording","locale":"zh-CN","elapsedMs":0}\n')
            if (command.type === 'stop') {
              launchedSocket!.write('{"type":"result","text":"系统启动语音测试","durationMs":1234}\n')
              launchedSocket!.end()
            }
            if (command.type === 'cancel') {
              launchedSocket!.write('{"type":"cancelled"}\n')
              launchedSocket!.end()
            }
            newline = buffer.indexOf('\n')
          }
        })
        launchedSocket.on('close', resolveClosed)
        return launcher
      },
    })

    await expect(service.start('zh-CN')).resolves.toMatchObject({ status: 'recording' })
    await expect(service.stop()).resolves.toEqual({ text: '系统启动语音测试', durationMs: 1234 })
    await closed
    await vi.waitFor(() => expect(readdirSync(root)).toEqual(['astra-speech.app']))
    expect(commands).toEqual([{ type: 'start', locale: 'zh-CN' }, { type: 'stop' }])
    expect(launchedSocketPath).toContain('astra-speech-')
    service.dispose()
  })

  it('surfaces system launcher failures without leaving a socket directory behind', async () => {
    const root = temporaryRoot()
    const launcher = new FakeLauncher()

    await expect(launchSpeechHelperProcess(helperFixture(root), {
      tempRoot: root,
      startupTimeoutMs: 100,
      launchApplication: () => {
        setImmediate(() => launcher.emit('error', new Error('open failed')))
        return launcher
      },
    })).rejects.toThrow('open failed')
    expect(readdirSync(root)).toEqual(['astra-speech.app'])
    expect(launcher.killed).toBe(true)
  })

  it('times out when the launched helper never connects and cleans its private directory', async () => {
    const root = temporaryRoot()
    const helperPath = helperFixture(root)

    await expect(launchSpeechHelperProcess(helperPath, {
      tempRoot: root,
      startupTimeoutMs: 20,
      launchApplication: () => new FakeLauncher(),
    })).rejects.toThrow('did not connect')
    expect(readdirSync(root)).toEqual([path.basename(speechHelperBundlePath(helperPath))])
  })
})
