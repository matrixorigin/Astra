import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { copyWorkspaceDocument, documentOpenCommand, readWorkspaceDocumentContent } from '../src/main/document-actions'

const roots: string[] = []

async function temporaryDirectory() {
  const root = await mkdtemp(path.join(os.tmpdir(), 'astra-document-actions-'))
  roots.push(root)
  return root
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
})

describe('document actions', () => {
  it('copies a document without changing the source', async () => {
    const workspace = await temporaryDirectory()
    const destination = path.join(await temporaryDirectory(), '下载.md')
    const source = path.join(workspace, '验收.md')
    await writeFile(source, '# 验收内容\n')
    await expect(copyWorkspaceDocument(workspace, source, destination)).resolves.toBe(destination)
    await expect(readFile(destination, 'utf8')).resolves.toBe('# 验收内容\n')
    await expect(readFile(source, 'utf8')).resolves.toBe('# 验收内容\n')
  })

  it('rejects copying onto the source or escaping the workspace', async () => {
    const workspace = await temporaryDirectory()
    const outside = await temporaryDirectory()
    const source = path.join(workspace, '验收.md')
    const external = path.join(outside, '外部.md')
    await writeFile(source, 'source')
    await writeFile(external, 'outside')
    await expect(copyWorkspaceDocument(workspace, source, source)).rejects.toThrow('请选择不同的保存位置')
    await expect(copyWorkspaceDocument(workspace, external, path.join(outside, 'copy.md'))).rejects.toThrow('只能预览当前工作区内的文档')
  })

  it('reads text content and rejects binary documents', async () => {
    const workspace = await temporaryDirectory()
    await writeFile(path.join(workspace, 'notes.md'), '# Notes\n')
    await writeFile(path.join(workspace, 'table.xlsx'), 'binary')
    await expect(readWorkspaceDocumentContent(workspace, 'notes.md')).resolves.toBe('# Notes\n')
    await expect(readWorkspaceDocumentContent(workspace, 'table.xlsx')).rejects.toThrow('只有文本类文档支持复制内容')
  })

  it('maps Preview and chosen-application opens without shell interpolation', () => {
    expect(documentOpenCommand('default', '/tmp/a file.md')).toBeNull()
    expect(documentOpenCommand('preview', '/tmp/a file.md')).toEqual({ executable: '/usr/bin/open', args: ['-a', 'Preview', '/tmp/a file.md'] })
    expect(documentOpenCommand('choose', '/tmp/a file.md', '/Applications/TextEdit.app')).toEqual({ executable: '/usr/bin/open', args: ['-a', '/Applications/TextEdit.app', '/tmp/a file.md'] })
  })
})
