import { createHash } from 'node:crypto'
import http from 'node:http'
import { mkdir, mkdtemp, readFile, rename, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { authorizeAndSaveMcpOAuth, authorizeMcpOAuth } from '../src/main/mcp-oauth'

const servers = new Set<http.Server>()

async function listen(handler: http.RequestListener): Promise<string> {
  const server = http.createServer(handler)
  servers.add(server)
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()))
  const address = server.address()
  if (typeof address !== 'object' || !address) throw new Error('No test port')
  return `http://127.0.0.1:${address.port}`
}

afterEach(async () => {
  await Promise.all([...servers].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))))
  servers.clear()
})

describe('MCP OAuth PKCE', () => {
  it.each(['switch', 'remove', 'replace', 'cancel'] as const)('keeps project OAuth bound to the initiating workspace (%s)', async (scenario) => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'astra-oauth-target-'))
    const projectA = { id: 'a', name: 'A', path: path.join(root, 'a') }
    const projectB = { id: 'b', name: 'B', path: path.join(root, 'b') }
    const workspaces = new Map([[projectA.id, projectA], [projectB.id, projectB]])
    let active = projectA
    const controller = new AbortController()
    try {
      await Promise.all([mkdir(projectA.path), mkdir(projectB.path)])
      const provider = await listen((_request, response) => {
        response.writeHead(200, { 'content-type': 'application/json' }).end('{"access_token":"fixture-token"}')
      })
      const authorization = authorizeAndSaveMcpOAuth({
        name: 'example', scope: 'project', enabled: true, config: '{"url":"https://example.invalid/mcp"}',
        oauth: { authorizationUrl: `${provider}/authorize`, tokenUrl: `${provider}/token`, clientId: 'fixture' },
      }, active, (id) => workspaces.get(id), {
        signal: controller.signal,
        openExternal: async (value) => {
          active = projectB
          if (scenario === 'remove') workspaces.delete(projectA.id)
          if (scenario === 'replace') {
            await rename(projectA.path, path.join(root, 'old-a'))
            await mkdir(projectA.path)
          }
          if (scenario === 'cancel') {
            controller.abort()
            return
          }
          const url = new URL(value)
          const callback = new URL(url.searchParams.get('redirect_uri')!)
          callback.searchParams.set('code', 'fixture-code')
          callback.searchParams.set('state', url.searchParams.get('state')!)
          await fetch(callback)
        },
      })
      const savedA = path.join(projectA.path, '.astra', 'mcp.json')
      if (scenario !== 'switch') {
        await expect(authorization).rejects.toThrow(scenario === 'cancel' ? /取消/ : /发起授权的工作区/)
        await expect(readFile(savedA)).rejects.toMatchObject({ code: 'ENOENT' })
      } else {
        await expect(authorization).resolves.toBe('Bearer')
        expect(JSON.parse(await readFile(savedA, 'utf8')).mcpServers.example.auth_token).toBe('fixture-token')
      }
      expect(active).toBe(projectB)
      await expect(readFile(path.join(projectB.path, '.astra', 'mcp.json'))).rejects.toMatchObject({ code: 'ENOENT' })
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  })

  it('opens a PKCE authorization URL, handles the loopback callback, and exchanges the code', async () => {
    let tokenBody = ''
    let expectedChallenge = ''
    const provider = await listen(async (request, response) => {
      if (!request.url?.startsWith('/token')) {
        response.writeHead(404).end()
        return
      }
      for await (const chunk of request) tokenBody += chunk
      response.writeHead(200, { 'content-type': 'application/json' })
      response.end(JSON.stringify({ access_token: 'dummy-access-token', token_type: 'Bearer' }))
    })

    const result = await authorizeMcpOAuth({
      authorizationUrl: `${provider}/authorize`,
      tokenUrl: `${provider}/token`,
      clientId: 'desktop-client',
      clientSecret: 'dummy-client-secret',
      scope: 'read write',
    }, {
      openExternal: async (value) => {
        const url = new URL(value)
        expect(url.searchParams.get('response_type')).toBe('code')
        expect(url.searchParams.get('code_challenge_method')).toBe('S256')
        expect(url.searchParams.get('scope')).toBe('read write')
        expectedChallenge = url.searchParams.get('code_challenge') || ''
        const callback = new URL(url.searchParams.get('redirect_uri') || '')
        callback.searchParams.set('code', 'dummy-code')
        callback.searchParams.set('state', url.searchParams.get('state') || '')
        await fetch(callback)
      },
    })

    expect(result).toEqual({ accessToken: 'dummy-access-token', tokenType: 'Bearer' })
    const body = new URLSearchParams(tokenBody)
    expect(body.get('grant_type')).toBe('authorization_code')
    expect(body.get('code')).toBe('dummy-code')
    expect(body.get('client_secret')).toBe('dummy-client-secret')
    const verifier = body.get('code_verifier') || ''
    expect(createHash('sha256').update(verifier).digest('base64url')).toBe(expectedChallenge)
  })

  it('rejects a callback with the wrong state before contacting the token endpoint', async () => {
    const provider = await listen((_request, response) => {
      response.writeHead(200, { 'content-type': 'application/json' }).end('{}')
    })
    await expect(authorizeMcpOAuth({
      authorizationUrl: `${provider}/authorize`,
      tokenUrl: `${provider}/token`,
      clientId: 'desktop-client',
    }, {
      openExternal: async (value) => {
        const url = new URL(value)
        const callback = new URL(url.searchParams.get('redirect_uri') || '')
        callback.searchParams.set('code', 'dummy-code')
        callback.searchParams.set('state', 'wrong-state')
        await expect(fetch(callback)).resolves.toMatchObject({ status: 400 })
      },
    })).rejects.toThrow('state')
  })

  it('requires HTTPS except for loopback test providers', async () => {
    await expect(authorizeMcpOAuth({
      authorizationUrl: 'http://example.invalid/authorize',
      tokenUrl: 'https://example.invalid/token',
      clientId: 'desktop-client',
    }, { openExternal: async () => undefined })).rejects.toThrow('HTTPS')
  })
})
