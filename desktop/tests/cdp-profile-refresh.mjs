import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import electron from 'electron'

const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-profile-refresh-'))
const userData = path.join(temporary, 'user-data')
const stateRoot = path.join(temporary, 'local-state')
const workspace = path.join(temporary, 'workspace')
const profileState = path.join(temporary, 'profile-state')
const profileLog = path.join(temporary, 'profile-log')
await mkdir(userData, { recursive: true })
await mkdir(stateRoot, { recursive: true })
await mkdir(workspace, { recursive: true })
await writeFile(profileState, 'pending')
await writeFile(profileLog, '')
await writeFile(path.join(userData, 'workspace.json'), JSON.stringify({
  workspaces: [{ id: 'workspace', path: workspace, name: 'profile-refresh', available: true }],
  conversations: [],
  collaborationTasks: [],
  subagents: [],
  works: [],
  scheduledTasks: [],
  scheduledRuns: [],
  codexImport: null,
  fileAccessGuideCompleted: true,
  restrictWorkspaces: false,
  deletedConversationIds: [],
  settings: {
    model: 'test-model',
    permissionMode: 'prompt',
    activeWorkspaceId: 'workspace',
    activeConversationId: null,
    notificationsEnabled: false,
    notificationDoNotDisturb: true,
  },
}))

const portServer = createServer()
portServer.listen(0, '127.0.0.1')
await once(portServer, 'listening')
const address = portServer.address()
assert(address && typeof address === 'object')
const port = address.port
await new Promise((resolve) => portServer.close(resolve))

const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: root,
  detached: true,
  env: {
    ...process.env,
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: stateRoot,
    CODEX_HOME: path.join(temporary, 'codex'),
    ASTRA_FAKE_PROFILE_STATE: profileState,
    ASTRA_FAKE_PROFILE_LOG: profileLog,
  },
  stdio: ['ignore', 'pipe', 'pipe'],
})
let processOutput = ''
child.stdout.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })
child.stderr.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })

let socket
try {
  let target
  for (let attempt = 0; attempt < 150 && !target; attempt += 1) {
    try {
      const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
    } catch {
      // Electron may still be starting.
    }
    if (!target) await new Promise((resolve) => setTimeout(resolve, 200))
  }
  assert(target, `Astra Desktop did not start.\n${processOutput}`)
  socket = new WebSocket(target.webSocketDebuggerUrl)
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true })
    socket.addEventListener('error', reject, { once: true })
  })
  let nextId = 1
  const pending = new Map()
  const errors = []
  socket.addEventListener('message', (event) => {
    const frame = JSON.parse(String(event.data))
    if (frame.id && pending.has(frame.id)) {
      const { resolve, reject } = pending.get(frame.id)
      pending.delete(frame.id)
      frame.error ? reject(new Error(JSON.stringify(frame.error))) : resolve(frame.result)
    }
    if (frame.method === 'Runtime.exceptionThrown') errors.push(frame.params)
    if (frame.method === 'Runtime.consoleAPICalled' && frame.params.type === 'error') errors.push(frame.params)
  })
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = nextId++
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
  const evaluate = async (expression) => {
    const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
    return result.result.value
  }

  await send('Runtime.enable')
  const deadline = Date.now() + 30_000
  while (!await evaluate('window.astraDesktop?.getSnapshot().then((snapshot) => Boolean(snapshot.astraVersion && snapshot.auth.signedIn))')) {
    assert(Date.now() < deadline, 'Timed out waiting for the desktop CLI connection.')
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  const conversation = await evaluate('window.astraDesktop.newConversation()')
  assert(conversation.id.startsWith('fake-thread-'))
  const snapshot = await evaluate('window.astraDesktop.getSnapshot()')
  assert.equal(snapshot.settings.activeConversationId, conversation.id)
  assert.equal(snapshot.conversations.filter((item) => item.id === conversation.id).length, 1)
  assert.equal(snapshot.auth.signedIn, true)
  assert.deepEqual((await readFile(profileLog, 'utf8')).trim().split('\n'), ['rejected', 'refresh', 'started'])
  assert.equal(await readFile(profileState, 'utf8'), 'ready')
  assert.deepEqual(errors, [])
  console.log(JSON.stringify({ conversationCreated: true, recovery: ['rejected', 'refresh', 'started'], rendererErrors: errors.length }))
} finally {
  socket?.close()
  if (child.exitCode === null && !child.signalCode) {
    const exited = once(child, 'exit')
    try { process.kill(-child.pid, 'SIGTERM') } catch { /* Already exited. */ }
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))])
    if (child.exitCode === null && !child.signalCode) {
      try { process.kill(-child.pid, 'SIGKILL') } catch { /* Already exited. */ }
      await exited
    }
  }
  await rm(temporary, { recursive: true, force: true })
}
