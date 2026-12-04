import { beforeEach, describe, expect, it, vi } from 'vitest'
import { constants } from 'node:fs'

const accessMock = vi.hoisted(() => vi.fn())
vi.mock('node:fs/promises', () => ({ access: accessMock }))

import { fileAccessSnapshot, filesAndFoldersSettingsUrl, inspectDocumentsAccess, openFilesAndFoldersSettings } from '../src/main/file-access'

describe('macOS file access', () => {
  beforeEach(() => {
    accessMock.mockReset()
  })

  it('shows the first-run guide only on macOS until it is completed', () => {
    expect(fileAccessSnapshot('darwin', 'unknown', false)).toEqual({ supported: true, documents: 'unknown', showGuide: true })
    expect(fileAccessSnapshot('darwin', 'unknown', true)).toEqual({ supported: true, documents: 'unknown', showGuide: false })
    expect(fileAccessSnapshot('darwin', 'granted', false)).toEqual({ supported: true, documents: 'granted', showGuide: false })
    expect(fileAccessSnapshot('linux', 'unknown', false)).toEqual({ supported: false, documents: 'unknown', showGuide: false })
  })

  it('checks Documents only when explicitly requested', async () => {
    accessMock.mockResolvedValue(undefined)
    await expect(inspectDocumentsAccess('/Users/test/Documents')).resolves.toBe('granted')
    expect(accessMock).toHaveBeenCalledOnce()
    expect(accessMock).toHaveBeenCalledWith('/Users/test/Documents', constants.R_OK)
  })

  it.each(['EACCES', 'EPERM'])('maps %s to a recoverable denied state', async (code) => {
    accessMock.mockRejectedValue(Object.assign(new Error('denied'), { code }))
    await expect(inspectDocumentsAccess('/Users/test/Documents')).resolves.toBe('denied')
  })

  it('distinguishes an unavailable directory from denied permission', async () => {
    accessMock.mockRejectedValue(Object.assign(new Error('missing'), { code: 'ENOENT' }))
    await expect(inspectDocumentsAccess('/Users/test/Documents')).resolves.toBe('unavailable')
  })

  it('uses the settings deep link for the running macOS generation', () => {
    expect(filesAndFoldersSettingsUrl('25.1.0')).toBe('x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_FilesAndFolders')
    expect(filesAndFoldersSettingsUrl('22.6.0')).toBe('x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_FilesAndFolders')
    expect(filesAndFoldersSettingsUrl('21.6.0')).toBe('x-apple.systempreferences:com.apple.preference.security?Privacy_FilesAndFolders')
  })

  it('falls back to the legacy settings deep link', async () => {
    const openExternal = vi.fn()
      .mockRejectedValueOnce(new Error('unsupported'))
      .mockResolvedValueOnce(undefined)
    await openFilesAndFoldersSettings(openExternal, '25.1.0')
    expect(openExternal).toHaveBeenNthCalledWith(1, 'x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_FilesAndFolders')
    expect(openExternal).toHaveBeenNthCalledWith(2, 'x-apple.systempreferences:com.apple.preference.security?Privacy_FilesAndFolders')
  })
})
