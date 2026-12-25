import { copyFile, readFile, realpath, stat } from 'node:fs/promises'
import path from 'node:path'
import { classifyFile } from '@shared/files'
import type { DocumentOpenTarget } from '@shared/types'
import { resolveDocumentFile } from './document-preview'

const MAX_COPY_CONTENT_BYTES = 2_000_000

export async function readWorkspaceDocumentContent(workspacePath: string, value: string): Promise<string> {
  const resolved = await resolveDocumentFile(workspacePath, value)
  if (classifyFile(resolved)?.kind !== 'text') throw new Error('只有文本类文档支持复制内容。')
  const info = await stat(resolved)
  if (info.size > MAX_COPY_CONTENT_BYTES) throw new Error('文档超过 2 MB，暂不支持复制内容。')
  return readFile(resolved, 'utf8')
}

export async function copyWorkspaceDocument(workspacePath: string, value: string, destination: string): Promise<string> {
  const resolved = await resolveDocumentFile(workspacePath, value)
  const target = path.resolve(destination)
  const targetDirectory = await realpath(path.dirname(target)).catch(() => path.dirname(target))
  if (path.join(targetDirectory, path.basename(target)) === resolved) throw new Error('请选择不同的保存位置。')
  await copyFile(resolved, target)
  return target
}

export function documentOpenCommand(target: DocumentOpenTarget, resolved: string, application?: string): { executable: string; args: string[] } | null {
  if (target === 'default') return null
  if (target === 'preview') return { executable: '/usr/bin/open', args: ['-a', 'Preview', resolved] }
  if (target !== 'choose') throw new Error('打开方式无效。')
  if (!application) throw new Error('请选择用于打开文档的应用。')
  return { executable: '/usr/bin/open', args: ['-a', application, resolved] }
}
