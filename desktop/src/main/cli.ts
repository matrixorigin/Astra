import { execFile } from 'node:child_process'
import { constants } from 'node:fs'
import { access } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import type { AuthInfo, ModelInfo } from '@shared/types'

const execute = promisify(execFile)
export const MINIMUM_ASTRA_CLI_VERSION = '0.2.15'

export interface CliResult {
  stdout: string
  stderr: string
}

interface ThreadProcess {
  request(method: string, params: Record<string, unknown>): Promise<Record<string, unknown>>
}

export function runCli(executable: string, args: string[], cwd?: string, timeout = 15_000): Promise<CliResult> {
  return execute(executable, args, { cwd, timeout, maxBuffer: 4 * 1024 * 1024 })
}

export async function findExecutable(): Promise<string> {
  const configured = process.env.ASTRA_DESKTOP_BIN?.trim()
  if (configured) {
    const executable = path.resolve(configured)
    try {
      await access(executable, constants.X_OK)
      return executable
    } catch (error) {
      throw new Error('ASTRA_DESKTOP_BIN 指向的 Astra CLI 不可执行。请检查路径和执行权限。', { cause: error })
    }
  }
  const home = os.homedir()
  const candidates = [
    ...(process.env.PATH || '').split(path.delimiter).filter(Boolean).map((directory) => path.join(directory, 'astra')),
    path.join(home, '.local/bin/astra'),
    path.join(home, '.local/share/moi/client/bin/astra'),
    '/usr/local/bin/astra',
    '/opt/homebrew/bin/astra',
  ]
  for (const candidate of new Set(candidates)) {
    try {
      await access(candidate, constants.X_OK)
      return candidate
    } catch {
      continue
    }
  }
  throw new Error('找不到 Astra CLI。请先安装 Astra CLI，或设置 ASTRA_DESKTOP_BIN 指向可执行文件。')
}

export function requireSupportedVersion(output: string): string {
  const version = output.trim().replace(/^astra\s+/i, '')
  const parts = /^(\d+)\.(\d+)\.(\d+)(?:[-+][\w.+-]+)?$/.exec(version)
  if (parts) {
    const current = parts.slice(1).map(Number)
    const minimum = MINIMUM_ASTRA_CLI_VERSION.split('.').map(Number)
    const difference = current.findIndex((part, index) => part !== minimum[index])
    if (difference < 0 || current[difference] > minimum[difference]) return version
  }
  throw new Error(`Astra CLI 版本不兼容（${parts ? version : '无法识别'}）。请安装 ${MINIMUM_ASTRA_CLI_VERSION} 或更新版本，并确认 ASTRA_DESKTOP_BIN 指向该版本。`)
}

export async function readSupportedVersion(executable: string): Promise<string> {
  const result = await runCli(executable, ['--version']).catch((error) => {
    throw new Error('无法读取 Astra CLI 版本。请确认 ASTRA_DESKTOP_BIN 指向可执行的 Astra CLI。', { cause: error })
  })
  return requireSupportedVersion(result.stdout)
}

export function cliError(error: unknown): Error {
  const stderr = typeof error === 'object' && error !== null && 'stderr' in error
    ? String((error as { stderr: unknown }).stderr)
    : ''
  const message = stderr.trim() || (error instanceof Error ? error.message : 'Astra command failed.')
  return new Error(message)
}

export function isProfileLoginError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /profile '[^']+' is not logged in/i.test(message)
}

export async function refreshCredentials(executable: string, cwd: string): Promise<void> {
  try {
    await runCli(executable, ['refresh'], cwd, 35_000)
  } catch (error) {
    throw cliError(error)
  }
}

export async function startThreadWithAuthRecovery(
  current: ThreadProcess,
  refresh: () => Promise<void>,
): Promise<Record<string, unknown>> {
  try {
    return await current.request('thread/start', {})
  } catch (error) {
    if (!isProfileLoginError(error)) throw error
    // This error occurs before remote thread creation when a native token
    // rotation is pending. The refresh command waits for that rotation.
    await refresh()
    return current.request('thread/start', {})
  }
}

export async function readAuth(executable: string): Promise<AuthInfo> {
  try {
    const { stdout } = await runCli(executable, ['auth', 'status', '--json'])
    return parseAuthStatus(stdout)
  } catch (error) {
    return { signedIn: false, summary: cliError(error).message, loginState: 'idle' }
  }
}

export function parseAuthStatus(stdout: string): AuthInfo {
  let parsed: { state?: unknown } | undefined
  try {
    parsed = JSON.parse(stdout)
  } catch {
    // Some CLI wrappers return the human-readable status.
  }
  switch (parsed?.state) {
    case 'signed_in':
      return { signedIn: true, summary: '已登录 MOI。', loginState: 'idle' }
    case 'refresh_in_progress':
      return { signedIn: true, summary: 'CLI 正在刷新登录状态。', loginState: 'idle' }
    case 'reauthentication_required':
      return { signedIn: false, summary: '登录已失效，请重新授权。', loginState: 'idle' }
    case 'signed_out':
    case 'not_configured':
      return { signedIn: false, summary: '请登录 Astra 并连接到 MOI。', loginState: 'idle' }
  }
  if (parsed !== undefined) return { signedIn: false, summary: '无法识别 CLI 登录状态。', loginState: 'idle' }
  const signedOut = /not\s+(?:signed|logged)\s+in|signed\s+out|logged\s+out|\bexpired\b/i.test(stdout)
  const signedIn = !signedOut && /\b(?:signed|logged)\s+in\b/i.test(stdout)
  const summary = stdout.split('\n')
    .filter((line) => /signed\s+(?:in|out)|logged\s+(?:in|out)|expired|login/i.test(line))
    .join(' · ')
  return {
    signedIn,
    summary: summary || 'Sign-in status unavailable.',
    loginState: 'idle',
  }
}

export async function readModels(executable: string): Promise<ModelInfo[]> {
  const { stdout } = await runCli(executable, ['model', 'list'])
  const catalog = JSON.parse(stdout) as {
    items?: Array<{
      name: string
      description?: string
      context_window?: number
      max_completion_tokens?: number
      supported_reasoning_efforts?: string[]
      supportedReasoningEfforts?: string[]
      reasoning_efforts?: string[]
      thinking_capability?: { supported_efforts?: string[]; supportedReasoningEfforts?: string[] } | null
      is_active?: boolean
    }>
  }
  return (catalog.items || []).map((item) => {
    const capability = item.thinking_capability || {}
    const efforts = item.supported_reasoning_efforts
      || item.supportedReasoningEfforts
      || item.reasoning_efforts
      || capability.supported_efforts
      || capability.supportedReasoningEfforts
      || []
    return {
      name: item.name,
      description: item.description || '',
      contextWindow: item.context_window || 0,
      maxCompletionTokens: item.max_completion_tokens || 0,
      reasoningEfforts: [...new Set(efforts.filter((effort): effort is string => typeof effort === 'string' && Boolean(effort)))],
      active: item.is_active !== false,
    }
  })
}
