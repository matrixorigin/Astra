import { createHash, randomBytes } from 'node:crypto'
import http from 'node:http'
import { realpath, stat } from 'node:fs/promises'
import type { McpOAuthConfigurationInput, Workspace } from '@shared/types'
import { configureMcpCredential } from './mcp'

interface OAuthDependencies {
  openExternal: (url: string) => Promise<unknown>
  fetchImpl?: typeof fetch
  signal?: AbortSignal
}

interface OAuthToken {
  accessToken: string
  tokenType: string
}

const workspaceUnavailable = '发起授权的工作区已删除或不可用。请重新选择工作区后授权。'

async function oauthWorkspaceIdentity(directory: string): Promise<{ path: string; device: bigint; inode: bigint }> {
  try {
    const resolved = await realpath(directory)
    const entry = await stat(resolved, { bigint: true })
    if (entry.isDirectory()) return { path: resolved, device: entry.dev, inode: entry.ino }
  } catch {
    throw new Error(workspaceUnavailable)
  }
  throw new Error(workspaceUnavailable)
}

export async function authorizeAndSaveMcpOAuth(
  input: McpOAuthConfigurationInput,
  workspace: Workspace | undefined,
  findWorkspace: (id: string) => Workspace | undefined,
  dependencies: OAuthDependencies,
): Promise<string> {
  const target = input.scope === 'project' && workspace ? { id: workspace.id, path: workspace.path } : undefined
  if (input.scope === 'project' && (!target || workspace?.available === false)) throw new Error(workspaceUnavailable)
  const directory = target ? await oauthWorkspaceIdentity(target.path) : undefined
  const token = await authorizeMcpOAuth(input.oauth, dependencies)
  if (dependencies.signal?.aborted) throw abortError()
  if (target && directory) {
    const identity = await oauthWorkspaceIdentity(target.path)
    const current = findWorkspace(target.id)
    if (!current || current.path !== target.path || current.available === false
      || identity.path !== directory.path || identity.device !== directory.device || identity.inode !== directory.inode) {
      throw new Error(workspaceUnavailable)
    }
  }
  if (dependencies.signal?.aborted) throw abortError()
  await configureMcpCredential(directory?.path || '', {
    ...input,
    credential: { kind: 'auth_token', name: 'auth_token', value: token.accessToken },
  })
  return token.tokenType
}

function oauthUrl(value: string, label: string): URL {
  const url = new URL(value)
  const loopback = ['127.0.0.1', 'localhost', '::1'].includes(url.hostname)
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback)) {
    throw new Error(`${label}必须使用 HTTPS；本地测试仅允许 loopback HTTP。`)
  }
  return url
}

function abortError(): Error {
  return new Error('OAuth 授权已取消。')
}

export async function authorizeMcpOAuth(oauth: McpOAuthConfigurationInput['oauth'], dependencies: OAuthDependencies): Promise<OAuthToken> {
  const authorizationUrl = oauthUrl(oauth.authorizationUrl, 'OAuth 授权地址')
  const tokenUrl = oauthUrl(oauth.tokenUrl, 'OAuth Token 地址')
  if (!oauth.clientId.trim()) throw new Error('请输入 OAuth Client ID。')
  if (dependencies.signal?.aborted) throw abortError()

  const state = randomBytes(24).toString('base64url')
  const verifier = randomBytes(32).toString('base64url')
  const challenge = createHash('sha256').update(verifier).digest('base64url')
  const fetchImpl = dependencies.fetchImpl || fetch
  let settle: (result: { code: string } | { error: Error }) => void = () => undefined
  const callback = new Promise<{ code: string } | { error: Error }>((resolve) => {
    settle = resolve
  })
  const server = http.createServer((request, response) => {
    const callbackUrl = new URL(request.url || '/', 'http://127.0.0.1')
    if (callbackUrl.pathname !== '/oauth/callback') {
      response.writeHead(404).end('Not found')
      return
    }
    if (callbackUrl.searchParams.get('state') !== state) {
      response.writeHead(400, { 'content-type': 'text/plain; charset=utf-8' }).end('OAuth state mismatch')
      settle({ error: new Error('OAuth state 校验失败。') })
      return
    }
    const providerError = callbackUrl.searchParams.get('error')
    if (providerError) {
      response.writeHead(400, { 'content-type': 'text/plain; charset=utf-8' }).end('Authorization denied')
      settle({ error: new Error(`OAuth 授权被拒绝：${providerError}`) })
      return
    }
    const code = callbackUrl.searchParams.get('code') || ''
    response.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end('<!doctype html><meta charset="utf-8"><title>授权完成</title><p>授权完成，可以返回 Astra Desktop。</p>')
    settle(code ? { code } : { error: new Error('OAuth 回调缺少授权码。') })
  })
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => resolve())
  })
  const address = server.address()
  const port = typeof address === 'object' && address ? address.port : 0
  if (!port) {
    server.close()
    throw new Error('无法启动 OAuth 本地回调。')
  }
  const redirectUri = `http://127.0.0.1:${port}/oauth/callback`
  authorizationUrl.searchParams.set('response_type', 'code')
  authorizationUrl.searchParams.set('client_id', oauth.clientId.trim())
  authorizationUrl.searchParams.set('redirect_uri', redirectUri)
  authorizationUrl.searchParams.set('state', state)
  authorizationUrl.searchParams.set('code_challenge', challenge)
  authorizationUrl.searchParams.set('code_challenge_method', 'S256')
  if (oauth.scope?.trim()) authorizationUrl.searchParams.set('scope', oauth.scope.trim())

  const onAbort = () => settle({ error: abortError() })
  const timeout = setTimeout(() => settle({ error: new Error('OAuth 授权等待超时，请重试。') }), 5 * 60_000)
  dependencies.signal?.addEventListener('abort', onAbort, { once: true })
  try {
    await dependencies.openExternal(authorizationUrl.toString())
    const result = await callback
    if ('error' in result) throw result.error
    if (dependencies.signal?.aborted) throw abortError()

    const body = new URLSearchParams({
      grant_type: 'authorization_code',
      code: result.code,
      redirect_uri: redirectUri,
      client_id: oauth.clientId.trim(),
      code_verifier: verifier,
    })
    if (oauth.clientSecret) body.set('client_secret', oauth.clientSecret)
    const response = await fetchImpl(tokenUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/json' },
      body,
      signal: dependencies.signal,
    })
    if (!response.ok) throw new Error(`OAuth Token 交换失败（HTTP ${response.status}）。`)
    const token = await response.json() as { access_token?: unknown; token_type?: unknown }
    if (typeof token.access_token !== 'string' || !token.access_token) throw new Error('OAuth Token 响应缺少 access_token。')
    return { accessToken: token.access_token, tokenType: typeof token.token_type === 'string' && token.token_type ? token.token_type : 'Bearer' }
  } finally {
    clearTimeout(timeout)
    dependencies.signal?.removeEventListener('abort', onAbort)
    server.close()
  }
}
