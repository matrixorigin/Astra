import { app } from 'electron'
import { createHash } from 'node:crypto'
import os from 'node:os'
import path from 'node:path'

export function automationRoot(): string {
  return path.join(app.getPath('userData'), 'automation')
}

export function automationScreenshotRoot(): string {
  return path.join(automationRoot(), 'screenshots')
}

export function automationDownloadRoot(): string {
  return path.join(automationRoot(), 'downloads')
}

export function automationRuntimePath(): string {
  return path.join(automationRoot(), 'runtime.json')
}

export function automationSocketPath(): string {
  const identity = createHash('sha256').update(app.getPath('userData')).digest('hex').slice(0, 24)
  return path.join(os.tmpdir(), `astra-desktop-${identity}.sock`)
}

export function automationWrapperPath(): string {
  return path.join(app.getPath('userData'), 'bin', 'astra-desktop-automate')
}
