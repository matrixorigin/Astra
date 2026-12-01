export const ACTIVE_RUN_RETRY_ATTEMPTS = 3
export const ACTIVE_RUN_RETRY_DELAY_MS = 300

export function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds))
}

export function isActiveRunError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /already has an active run/i.test(message)
}

export function isIntentionalInterruption(status: string, requested: boolean): boolean {
  return status === 'interrupted' || (status !== 'completed' && requested)
}

export function describeTurnError(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error)
  if (isActiveRunError(error)) return 'Astra 仍在结束上一个任务，请稍后重试。'
  if (/timed out/i.test(message)) return 'Astra 响应超时，任务已停止。请重试。'
  return message
}

export async function withActiveRunRetry<T>(
  operation: () => Promise<T>,
  attempts = ACTIVE_RUN_RETRY_ATTEMPTS,
  delayMs = ACTIVE_RUN_RETRY_DELAY_MS,
): Promise<T> {
  let lastError: unknown
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    try {
      return await operation()
    } catch (error) {
      lastError = error
      if (!isActiveRunError(error) || attempt === attempts) throw error
      await delay(delayMs * attempt)
    }
  }
  throw lastError
}
