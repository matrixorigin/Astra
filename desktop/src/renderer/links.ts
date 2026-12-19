import { classifyFile } from '@shared/files'

export type LinkAction = 'open-file' | 'preview-app' | 'choose-application' | 'save-as' | 'copy-path' | 'copy-content' | 'reveal' | 'open-external' | 'open-embedded' | 'copy-link'

export type LinkActionContext = {
  href: string
  filePath: string | null
}

export function canCopyDocumentContent(filePath: string): boolean {
  return classifyFile(filePath)?.kind === 'text'
}

export function isExternalLink(href: string): boolean {
  try {
    const url = new URL(href)
    return url.protocol === 'http:' || url.protocol === 'https:'
  } catch {
    return false
  }
}

export function resolveDocumentPath(href: string, baseDirectory: string): string | null {
  const value = href.trim()
  if (!value || value.startsWith('#') || isExternalLink(value)) return null

  const decoded = (() => {
    try {
      return decodeURIComponent(value)
    } catch {
      return value
    }
  })()

  if (/^file:/i.test(decoded)) {
    try {
      return decodeURIComponent(new URL(decoded).pathname)
    } catch {
      return null
    }
  }

  if (decoded.startsWith('/') || /^[a-z]:[\\/]/i.test(decoded)) return decoded
  if (!baseDirectory) return null
  return `${baseDirectory.replace(/[\\/]+$/, '')}/${decoded.replace(/^\.\//, '')}`
}
