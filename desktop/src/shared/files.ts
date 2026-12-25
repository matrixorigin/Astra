import { MAX_FILE_BYTES, MAX_IMAGE_BYTES } from '@shared/constants'

export type FileAttachmentKind = 'image' | 'document' | 'text'

const EXTENSIONS: Record<string, { mimeType: string; kind: FileAttachmentKind }> = {
  png: { mimeType: 'image/png', kind: 'image' },
  jpg: { mimeType: 'image/jpeg', kind: 'image' },
  jpeg: { mimeType: 'image/jpeg', kind: 'image' },
  webp: { mimeType: 'image/webp', kind: 'image' },
  gif: { mimeType: 'image/gif', kind: 'image' },
  pdf: { mimeType: 'application/pdf', kind: 'document' },
  doc: { mimeType: 'application/msword', kind: 'document' },
  docx: { mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document', kind: 'document' },
  rtf: { mimeType: 'application/rtf', kind: 'document' },
  odt: { mimeType: 'application/vnd.oasis.opendocument.text', kind: 'document' },
  xlsx: { mimeType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', kind: 'document' },
  pptx: { mimeType: 'application/vnd.openxmlformats-officedocument.presentationml.presentation', kind: 'document' },
  txt: { mimeType: 'text/plain', kind: 'text' },
  md: { mimeType: 'text/markdown', kind: 'text' },
  markdown: { mimeType: 'text/markdown', kind: 'text' },
  csv: { mimeType: 'text/csv', kind: 'text' },
  tsv: { mimeType: 'text/tab-separated-values', kind: 'text' },
  json: { mimeType: 'application/json', kind: 'text' },
  jsonl: { mimeType: 'application/x-ndjson', kind: 'text' },
  xml: { mimeType: 'application/xml', kind: 'text' },
  yaml: { mimeType: 'application/yaml', kind: 'text' },
  yml: { mimeType: 'application/yaml', kind: 'text' },
  log: { mimeType: 'text/plain', kind: 'text' },
  html: { mimeType: 'text/html', kind: 'text' },
  htm: { mimeType: 'text/html', kind: 'text' },
  css: { mimeType: 'text/css', kind: 'text' },
  js: { mimeType: 'text/javascript', kind: 'text' },
  mjs: { mimeType: 'text/javascript', kind: 'text' },
  cjs: { mimeType: 'text/javascript', kind: 'text' },
  ts: { mimeType: 'text/typescript', kind: 'text' },
  tsx: { mimeType: 'text/typescript', kind: 'text' },
  jsx: { mimeType: 'text/javascript', kind: 'text' },
  py: { mimeType: 'text/x-python', kind: 'text' },
  go: { mimeType: 'text/x-go', kind: 'text' },
  rs: { mimeType: 'text/x-rust', kind: 'text' },
  java: { mimeType: 'text/x-java', kind: 'text' },
  c: { mimeType: 'text/x-c', kind: 'text' },
  h: { mimeType: 'text/x-c', kind: 'text' },
  cpp: { mimeType: 'text/x-c++', kind: 'text' },
  hpp: { mimeType: 'text/x-c++', kind: 'text' },
  cs: { mimeType: 'text/x-csharp', kind: 'text' },
  rb: { mimeType: 'text/x-ruby', kind: 'text' },
  php: { mimeType: 'text/x-php', kind: 'text' },
  sql: { mimeType: 'application/sql', kind: 'text' },
  sh: { mimeType: 'text/x-shellscript', kind: 'text' },
  toml: { mimeType: 'application/toml', kind: 'text' },
  ini: { mimeType: 'text/plain', kind: 'text' },
}

export const FILE_ACCEPT = Object.keys(EXTENSIONS).map((extension) => `.${extension}`).join(',')

export function classifyFile(name: string, mimeType = ''): { mimeType: string; kind: FileAttachmentKind; extension: string } | null {
  const extension = name.split('.').at(-1)?.toLowerCase() || ''
  const known = EXTENSIONS[extension]
  if (known) return { ...known, extension }
  if (mimeType.startsWith('image/')) {
    const image = Object.values(EXTENSIONS).find((item) => item.kind === 'image' && item.mimeType === mimeType.toLowerCase())
    if (image) return { ...image, extension: image.mimeType.split('/')[1].replace('jpeg', 'jpg') }
  }
  if (mimeType.startsWith('text/') || ['application/json', 'application/xml', 'application/javascript', 'application/sql'].includes(mimeType)) {
    return { mimeType, kind: 'text', extension: extension || 'txt' }
  }
  return null
}

export function maxBytesForFile(name: string, mimeType = ''): number {
  return classifyFile(name, mimeType)?.kind === 'image' ? MAX_IMAGE_BYTES : MAX_FILE_BYTES
}

export function formatFileSize(size: number): string {
  if (size < 1024) return `${size} B`
  if (size < 1024 * 1024) return `${(size / 1024).toFixed(1)} KB`
  return `${(size / (1024 * 1024)).toFixed(1)} MB`
}
