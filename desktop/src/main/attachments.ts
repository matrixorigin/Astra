import { app, protocol } from 'electron'
import { mkdir, readFile, unlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { MAX_FILE_ATTACHMENTS } from '@shared/constants'
import type { FileAttachment, FileAttachmentInput } from '@shared/types'
import { analyzeDocument } from './document-analysis'
import { attachmentProtocolUrl, parseFileDataUrl, sanitizeAttachmentName } from './file-policy'
import { analyzeImage } from './image-ocr'

const ATTACHMENT_SCHEME = 'astra-attachment'
const MIME_TYPES: Record<string, string> = {
  png: 'image/png',
  jpg: 'image/jpeg',
  jpeg: 'image/jpeg',
  webp: 'image/webp',
  gif: 'image/gif',
}

export function attachmentRoot(): string {
  return path.join(app.getPath('userData'), 'attachments')
}

export function isAttachmentPath(filePath: string): boolean {
  return path.dirname(path.resolve(filePath)) === attachmentRoot()
}

export function registerAttachmentProtocol(): void {
  protocol.handle(ATTACHMENT_SCHEME, async (request) => {
    if (request.method !== 'GET') return new Response(null, { status: 405 })
    const url = new URL(request.url)
    if (url.hostname !== 'image') return new Response(null, { status: 404 })
    let fileName: string
    try {
      fileName = decodeURIComponent(url.pathname.slice(1))
    } catch {
      return new Response(null, { status: 400 })
    }
    const root = attachmentRoot()
    const filePath = path.resolve(root, fileName)
    if (path.dirname(filePath) !== root || !MIME_TYPES[path.extname(fileName).slice(1).toLowerCase()]) {
      return new Response(null, { status: 404 })
    }
    try {
      const body = await readFile(filePath)
      return new Response(body, {
        headers: { 'Content-Type': MIME_TYPES[path.extname(fileName).slice(1).toLowerCase()], 'Cache-Control': 'private, max-age=31536000, immutable' },
      })
    } catch {
      return new Response(null, { status: 404 })
    }
  })
}

export async function saveFileAttachments(files: FileAttachmentInput[]): Promise<FileAttachment[]> {
  if (!Array.isArray(files)) throw new Error('文件附件格式无效。')
  if (files.length > MAX_FILE_ATTACHMENTS) throw new Error('每条消息最多添加 4 个文件。')
  const prepared = files.map((file) => ({ ...parseFileDataUrl(file), name: sanitizeAttachmentName(String(file.name || 'file')) }))
  if (prepared.length === 0) return []
  const root = attachmentRoot()
  await mkdir(root, { recursive: true })
  const created: string[] = []
  try {
    const attachments: FileAttachment[] = []
    for (const file of prepared) {
      const id = crypto.randomUUID()
      const fileName = `${id}.${file.extension}`
      const filePath = path.join(root, fileName)
      await writeFile(filePath, file.buffer, { flag: 'wx' })
      created.push(filePath)
      const analysis = file.kind === 'image'
        ? await analyzeImage(filePath)
        : await analyzeDocument(filePath, file.extension)
      attachments.push({
        id,
        name: file.name,
        mimeType: file.mimeType,
        size: file.buffer.length,
        path: filePath,
        kind: file.kind,
        ...(file.kind === 'image' ? { url: attachmentProtocolUrl(fileName) } : {}),
        extractedText: analysis.extractedText,
        ...('imageLabels' in analysis ? { imageLabels: analysis.imageLabels } : {}),
        ...('pageCount' in analysis ? { pageCount: analysis.pageCount } : {}),
      })
    }
    return attachments
  } catch (error) {
    await Promise.all(created.map((filePath) => unlink(filePath).catch(() => undefined)))
    throw error
  }
}
