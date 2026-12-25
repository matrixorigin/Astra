import { spawn } from 'node:child_process'
import { EventEmitter } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import type { Socket } from 'node:net'
import { tmpdir } from 'node:os'
import path from 'node:path'
import type { SpeechHelperProcess } from './speech-recognition'

export interface SpeechLaunchProcess extends EventEmitter {
  kill(signal?: NodeJS.Signals | number): boolean
}

export type SpeechApplicationLauncher = (bundlePath: string, args: readonly string[]) => SpeechLaunchProcess

const launchWithSystem = (_bundlePath: string, args: readonly string[]): SpeechLaunchProcess => {
  return spawn('/usr/bin/open', [...args], { stdio: 'ignore' })
}

export interface SpeechHelperLaunchOptions {
  tempRoot?: string
  launchApplication?: SpeechApplicationLauncher
  startupTimeoutMs?: number
}

export function speechHelperBundlePath(helperPath: string): string {
  return path.dirname(path.dirname(path.dirname(helperPath)))
}

class SocketSpeechProcess extends EventEmitter implements SpeechHelperProcess {
  constructor(
    private readonly socket: Socket,
    cleanup: () => void,
    stderrPath: string,
  ) {
    super()
    socket.once('close', () => {
      void readFile(stderrPath, 'utf8')
        .then(stderr => this.emit('close', null, null, stderr))
        .catch(() => this.emit('close', null, null, ''))
        .finally(cleanup)
    })
  }

  get stdout(): Socket {
    return this.socket
  }

  get stdin(): Socket {
    return this.socket
  }

  kill(): boolean {
    this.socket.end()
    return true
  }
}

export async function launchSpeechHelperProcess(
  helperPath: string,
  options: SpeechHelperLaunchOptions = {},
): Promise<SpeechHelperProcess> {
  const root = mkdtempSync(path.join(options.tempRoot ?? tmpdir(), 'astra-speech-'))
  const socketPath = path.join(root, 's')
  const stderrPath = path.join(root, 'stderr')
  const server = createServer()
  let launcher: SpeechLaunchProcess | undefined
  let startupTimer: ReturnType<typeof setTimeout> | undefined
  let cleaned = false

  const cleanup = (): void => {
    if (cleaned) return
    cleaned = true
    if (startupTimer) clearTimeout(startupTimer)
    if (server.listening) server.close()
    rmSync(root, { recursive: true, force: true })
  }

  try {
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(socketPath, () => {
        server.off('error', reject)
        resolve()
      })
    })

    const process = await new Promise<SpeechHelperProcess>((resolve, reject) => {
      let connected = false
      const fail = (error: unknown): void => {
        if (connected) return
        connected = true
        cleanup()
        reject(error)
      }
      server.once('connection', socket => {
        if (connected) {
          socket.destroy()
          return
        }
        connected = true
        if (startupTimer) clearTimeout(startupTimer)
        resolve(new SocketSpeechProcess(socket, cleanup, stderrPath))
      })
      startupTimer = setTimeout(() => {
        fail(new Error('The speech helper did not connect to Astra Desktop.'))
      }, options.startupTimeoutMs ?? 15_000)
      const args = [
        '-n', '-a', speechHelperBundlePath(helperPath),
        '--stderr', stderrPath,
        '--args', '--socket', socketPath,
      ]
      try {
        launcher = (options.launchApplication ?? launchWithSystem)(speechHelperBundlePath(helperPath), args)
      } catch (error) {
        fail(error)
        return
      }
      launcher.once('error', fail)
      launcher.once('close', code => {
        if (!connected && code !== 0) fail(new Error(`The speech helper launcher exited with status ${code ?? 1}.`))
      })
    })
    return process
  } catch (error) {
    launcher?.kill('SIGTERM')
    cleanup()
    throw error
  }
}
