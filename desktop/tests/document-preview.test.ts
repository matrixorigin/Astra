import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { isPathInside, readDocumentPreview } from '../src/main/document-preview'

const roots: string[] = []

async function workspace() {
  const root = await mkdtemp(path.join(os.tmpdir(), 'astra-document-preview-'))
  roots.push(root)
  return root
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
})

describe('document preview', () => {
  it('reads markdown inside the workspace', async () => {
    const root = await workspace()
    await mkdir(path.join(root, 'docs'))
    await writeFile(path.join(root, 'docs', '验收清单.md'), '# 验收清单\n\n- 双机联机')
    await expect(readDocumentPreview(root, 'docs/验收清单.md')).resolves.toMatchObject({
      name: '验收清单.md',
      kind: 'markdown',
      content: '# 验收清单\n\n- 双机联机',
    })
  })

  it('rejects paths outside the workspace', async () => {
    const root = await workspace()
    const outside = await workspace()
    const file = path.join(outside, 'secret.md')
    await writeFile(file, 'secret')
    await expect(readDocumentPreview(root, file)).rejects.toThrow('只能预览当前工作区内的文档')
  })

  it('rejects symlink escapes', async () => {
    const root = await workspace()
    const outside = await workspace()
    await writeFile(path.join(outside, 'secret.md'), 'secret')
    await symlink(path.join(outside, 'secret.md'), path.join(root, 'linked.md'))
    await expect(readDocumentPreview(root, path.join(root, 'linked.md'))).rejects.toThrow('只能预览当前工作区内的文档')
  })

  it('reports missing documents clearly', async () => {
    const root = await workspace()
    await expect(readDocumentPreview(root, 'docs/missing.md')).rejects.toThrow('文档不存在')
  })

  it('rejects unsupported file types', async () => {
    const root = await workspace()
    const file = path.join(root, 'archive.zip')
    await writeFile(file, 'zip')
    await expect(readDocumentPreview(root, file)).rejects.toThrow('暂不支持内嵌预览')
  })

  it('checks path boundaries without prefix false positives', () => {
    expect(isPathInside('/workspace', '/workspace/docs/file.md')).toBe(true)
    expect(isPathInside('/workspace', '/workspace-other/file.md')).toBe(false)
  })
})
