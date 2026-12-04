import { constants } from 'node:fs'
import { access } from 'node:fs/promises'
import os from 'node:os'
import type { DocumentsAccessStatus, FileAccessSnapshot } from '@shared/types'

const MODERN_SETTINGS_URL = 'x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_FilesAndFolders'
const LEGACY_SETTINGS_URL = 'x-apple.systempreferences:com.apple.preference.security?Privacy_FilesAndFolders'

export function fileAccessSnapshot(
  platform: NodeJS.Platform,
  documents: DocumentsAccessStatus,
  guideCompleted: boolean,
): FileAccessSnapshot {
  const supported = platform === 'darwin'
  return {
    supported,
    documents: supported ? documents : 'unknown',
    showGuide: supported && !guideCompleted && documents !== 'granted',
  }
}

export async function inspectDocumentsAccess(documentsPath: string): Promise<DocumentsAccessStatus> {
  try {
    await access(documentsPath, constants.R_OK)
    return 'granted'
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code
    return code === 'EACCES' || code === 'EPERM' ? 'denied' : 'unavailable'
  }
}

export function filesAndFoldersSettingsUrl(release = os.release()): string {
  return Number.parseInt(release.split('.')[0], 10) >= 22 ? MODERN_SETTINGS_URL : LEGACY_SETTINGS_URL
}

export async function openFilesAndFoldersSettings(
  openExternal: (url: string) => Promise<void>,
  release = os.release(),
): Promise<void> {
  const url = filesAndFoldersSettingsUrl(release)
  try {
    await openExternal(url)
  } catch (error) {
    if (url === LEGACY_SETTINGS_URL) throw error
    await openExternal(LEGACY_SETTINGS_URL)
  }
}
