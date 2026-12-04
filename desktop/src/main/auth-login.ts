import { execFile } from 'node:child_process'
import type { AuthInfo } from '@shared/types'

type LaunchLogin = (executable: string, signal: AbortSignal) => Promise<void>

interface AstraLoginFlowOptions {
  readStatus: (executable: string) => Promise<AuthInfo>
  onChange: (auth: AuthInfo) => void | Promise<void>
  launch?: LaunchLogin
}

function launchLogin(executable: string, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = execFile(executable, ['login'], { signal, timeout: 5 * 60_000 }, (error) => {
      if (!error) {
        resolve()
      } else if (error.killed) {
        reject(new Error('等待浏览器授权超时，请重新登录。'))
      } else {
        // CLI output may include a sign-in URL or account details.
        reject(new Error('Astra CLI 登录未完成。请重试，或在终端运行 astra login。'))
      }
    })
    child.stdin?.end()
  })
}

export class AstraLoginFlow {
  private attempt?: AbortController

  constructor(private readonly options: AstraLoginFlowOptions) {}

  get pending(): boolean {
    return Boolean(this.attempt)
  }

  async start(executable: string): Promise<void> {
    if (this.attempt) return
    const attempt = new AbortController()
    this.attempt = attempt

    try {
      await this.options.onChange({
        signedIn: false,
        summary: '请在浏览器中完成 Astra 授权，桌面会自动连接。',
        loginState: 'waiting',
      })
      let auth = await this.options.readStatus(executable)
      if (attempt.signal.aborted) return
      if (!auth.signedIn) {
        await (this.options.launch || launchLogin)(executable, attempt.signal)
        if (attempt.signal.aborted) return
        auth = await this.options.readStatus(executable)
      }
      if (attempt.signal.aborted) return
      if (!auth.signedIn) throw new Error('CLI 尚未确认登录。请重试，或在终端运行 astra auth status。')
      await this.options.onChange(auth)
    } catch (error) {
      if (attempt.signal.aborted) return
      await this.options.onChange({
        signedIn: false,
        summary: error instanceof Error ? error.message : 'Astra 登录未完成，请重试。',
        loginState: 'error',
      })
    } finally {
      if (this.attempt === attempt) this.attempt = undefined
    }
  }

  stop(): void {
    this.attempt?.abort()
    this.attempt = undefined
  }
}
