import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { beforeEach, describe, expect, it, vi } from 'vitest'

const state = vi.hoisted(() => ({ userData: '', handler: (request: Request) => Promise.resolve(new Response()) }))
vi.mock('electron', () => ({
  app: { getPath: () => state.userData },
  protocol: { handle: (_scheme: string, handler: (request: Request) => Promise<Response>) => { state.handler = handler } },
}))

import { registerAttachmentProtocol } from '../src/main/attachments'

describe('attachment protocol', () => {
  beforeEach(() => {
    state.userData = ''
  })

  it('serves JPEG attachments with either common extension', async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'astra-attachments-'))
    state.userData = root
    try {
      await mkdir(path.join(root, 'attachments'), { recursive: true })
      registerAttachmentProtocol()
      for (const extension of ['jpg', 'jpeg']) {
        const file = `image.${extension}`
        await writeFile(path.join(root, 'attachments', file), Buffer.from([0xff, 0xd8, 0xff]))
        const response = await state.handler(new Request(`astra-attachment://image/${file}`))
        expect(response.status).toBe(200)
        expect(response.headers.get('content-type')).toBe('image/jpeg')
      }
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  })
})
