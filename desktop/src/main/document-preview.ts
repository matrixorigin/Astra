import { readFile, realpath, stat } from 'node:fs/promises'
import path from 'node:path'
import type { DocumentPreview } from '@shared/types'

const DOCUMENT_EXTENSIONS = new Set([
  '.md', '.markdown', '.txt', '.json', '.log', '.csv',
  '.ts', '.tsx', '.js', '.jsx', '.py', '.html', '.css',
  '.xml', '.yaml', '.yml', '.sh',
])
const MAX_DOCUMENT_BYTES = 2_000_000

export function isPathInside(parent: string, candidate: string): boolean {
  const relative = path.relative(parent, candidate)
  return relative === '' || (!relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative))
}

export async function resolveDocumentFile(workspacePath: string, value: string): Promise<string> {
  const workspaceRoot = await realpath(workspacePath)
  let resolved: string
  try {
    resolved = await realpath(path.resolve(workspacePath, value))
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') throw new Error('文档不存在。')
    throw error
  }
  if (!isPathInside(workspaceRoot, resolved)) throw new Error('只能预览当前工作区内的文档。')
  const info = await stat(resolved)
  if (!info.isFile()) throw new Error('目标不是文件。')
  return resolved
}

export async function readDocumentPreview(workspacePath: string, value: string): Promise<DocumentPreview> {
  const resolved = await resolveDocumentFile(workspacePath, value)
  const info = await stat(resolved)
  if (info.size > MAX_DOCUMENT_BYTES) throw new Error('文档超过 2 MB，暂不支持内嵌预览。')
  const extension = path.extname(resolved).toLowerCase()
  if (!DOCUMENT_EXTENSIONS.has(extension)) throw new Error('该文件类型暂不支持内嵌预览。')
  const content = await readFile(resolved, 'utf8')
  return {
    name: path.basename(resolved),
    path: resolved,
    content,
    kind: extension === '.md' || extension === '.markdown' ? 'markdown' : 'text',
    truncated: false,
  }
}
