import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import type { AuthInfo, ModelInfo } from '@shared/types'

const execute = promisify(execFile)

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
    const { stdout } = await runCli(executable, ['auth', 'status'])
    const signedIn = /signed in/i.test(stdout)
    const summary = stdout.split('\n').filter((line) => /signed in|not signed|expired|login/i.test(line)).join(' · ')
    return { signedIn, summary: summary || (signedIn ? 'Signed in to MOI.' : 'Sign-in status unavailable.') }
  } catch (error) {
    return { signedIn: false, summary: cliError(error).message }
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
