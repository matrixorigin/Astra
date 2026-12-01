import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { on, once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { AstraProcess, turnParams } from '../src/main/astra-process.ts'

const [binary, sessionMode] = process.argv.slice(2)
assert(binary, 'Pass the path to the Astra CLI binary.')
const root = await mkdtemp(path.join(os.tmpdir(), 'astra-stdio-'))
const accountId = '70a430e2-1517-4ce5-94de-9e90accf62bf'
const sessionId = '3a0f0ac1-0cc5-45c9-89b2-e0af9ed1a01c'
if (sessionMode === '--expect-server-session') {
  await writeFile(path.join(root, 'credentials.json'), JSON.stringify({
    current_profile: 'desktop-stdio-check',
    profiles: { 'desktop-stdio-check': { username: 'stdio-check', account_id: accountId, access_token: 'fixture-bearer' } },
  }), { mode: 0o600 })
}

const requests = []
const server = createServer((req, res) => {
  requests.push([req.method, req.url])
  const route = new URL(req.url, 'http://127.0.0.1').pathname
  req.resume()
  res.setHeader('content-type', 'application/json')
  if (req.method === 'POST' && route === '/sessions') {
    res.writeHead(201)
    res.end(JSON.stringify({ session_id: sessionId }))
  } else if (req.method === 'GET' && route === '/auth/me') {
    res.end(JSON.stringify({ id: accountId, account_id: accountId, user_id: accountId, username: 'stdio-check' }))
  } else if (req.method === 'GET' && route === '/skills') {
    res.end(JSON.stringify({ items: [], next_cursor: null, limit: 500, total: 0 }))
  } else {
    res.writeHead(403)
    res.end(JSON.stringify({ message: 'offline fixture refused execution', error: 'offline fixture refused execution' }))
  }
})
server.listen(0, '127.0.0.1')
await once(server, 'listening')
const isolatedLauncher = (command, args, options) => {
  delete options.env.ASTRA_ACCESS_TOKEN
  return spawn(command, args, options)
}
const client = new AstraProcess(path.resolve(binary), root, 'fixture-model', isolatedLauncher, [], { instructionsEnabled: false }, {
  ASTRA_API_URL: `http://127.0.0.1:${server.address().port}`,
  ASTRA_CLI_CREDENTIALS_DIR: root,
  ASTRA_LOCAL_STATE_ROOT: path.join(root, 'state'),
  ASTRA_PROFILE: 'desktop-stdio-check',
  HOME: root,
  XDG_CACHE_HOME: path.join(root, 'cache'),
  XDG_CONFIG_HOME: path.join(root, 'config'),
  XDG_DATA_HOME: path.join(root, 'data'),
  NO_PROXY: '127.0.0.1,localhost',
})

try {
  await client.start()
  const { serverInfo } = await client.request('initialize', {}, 10_000)
  assert.equal(serverInfo?.name, 'astra-cli')
  const { thread } = await client.request('thread/start', {}, 10_000)
  assert(thread?.id, 'The CLI did not yield a session ID.')
  if (sessionMode === '--expect-server-session') {
    assert(requests.some(([method, url]) => method === 'POST' && url.startsWith('/sessions')))
    assert.equal(thread.id, sessionId)
  }
  // Install the terminal listener before turn/start: a CLI may emit during the same stdout read.
  const frames = on(client.events, 'notification', { signal: AbortSignal.timeout(20_000) })
  try {
    const { turn } = await client.request('turn/start', turnParams(thread.id, 'Verify the stdio failure result.', {
      model: 'fixture-model', permissionMode: 'prompt',
    }), 10_000)
    assert(turn?.id, 'The CLI did not admit a desktop turn.')
    let started = false
    for await (const [method, result] of frames) {
      if (method === 'turn/started') started ||= result.turn?.id === turn.id
      if (method !== 'turn/completed') continue
      assert(started, 'The CLI emitted a terminal result without a matching start notification.')
      assert.equal(result.turn?.id, turn.id)
      assert.equal(result.status, 'failed')
      break
    }
  } finally {
    await frames.return()
  }
  console.log('Real Astra CLI stdio initialization, session creation, turn admission, and failure completion passed.')
} catch (error) {
  console.error('Loopback requests:', requests)
  throw error
} finally {
  await client.stop()
  server.closeAllConnections()
  await new Promise((resolve) => server.close(resolve))
  await rm(root, { recursive: true, force: true })
}
