import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import net from 'node:net'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import electron from 'electron'
import { openAppNavigation, sendSelectedMessage } from './cdp-navigation.mjs'

const worktree = fileURLToPath(new URL('../', import.meta.url))
const repo = process.env.QA_REPO
const evidence = process.env.QA_EVIDENCE
const port = Number(process.env.CDP_PORT || 9376)
assert(repo, 'QA_REPO must point to an isolated test workspace.')
assert(evidence, 'QA_EVIDENCE must point to a new isolated evidence directory.')
const userData = path.join(evidence, 'user-data')
const stateRoot = path.join(evidence, 'local-state')
const conversationRoot = path.join(stateRoot, 'conversations')
const turnLog = path.join(evidence, 'turns.jsonl')
const socketPath = path.join(userData, 'conversation-collaboration.sock')
const fakeAstra = path.join(worktree, 'tests/fixtures/fake-astra.mjs')
const now = new Date().toISOString()
const conversations = ['origin-a', 'origin-b', 'target-c', 'target-d'].map((id) => ({
  id,
  workspaceId: 'workspace',
  title: id,
  model: 'test-model',
  messages: [{
    id: `${id}-ready`,
    role: 'assistant',
    text: `${id} 已就绪。`,
    createdAt: now,
    status: 'completed',
    tools: [],
  }],
  createdAt: now,
  updatedAt: now,
  source: 'astra',
  sourcePath: path.join(conversationRoot, `${id}.json`),
}))

await mkdir(conversationRoot, { recursive: true })
await mkdir(userData, { recursive: true })
await mkdir(repo, { recursive: true })
for (const conversation of conversations) {
  await writeFile(conversation.sourcePath, `${JSON.stringify({
    version: 1,
    source: 'astra',
    id: conversation.id,
    title: conversation.title,
    model: conversation.model,
    createdAt: now,
    updatedAt: now,
    messages: conversation.messages,
  }, null, 2)}\n`)
}
await writeFile(path.join(userData, 'workspace.json'), `${JSON.stringify({
  workspaces: [{ id: 'workspace', path: repo, name: 'collaboration-reliability', available: true }],
  conversations,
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
    activeConversationId: 'origin-a',
    notificationsEnabled: false,
    notificationDoNotDisturb: true,
  },
}, null, 2)}\n`)
// A directory at the socket path deterministically forces the first startup to fail.
await mkdir(socketPath, { recursive: true })

let child
let socket
let nextId = 1
const pending = new Map()
const rendererErrors = []
let mainLog = ''

async function launch() {
  child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
    cwd: worktree,
    detached: true,
    env: {
      ...process.env,
      ASTRA_DESKTOP_BIN: fakeAstra,
      ASTRA_LOCAL_STATE_ROOT: stateRoot,
      ASTRA_FAKE_TURN_LOG: turnLog,
      ASTRA_FAKE_TURN_DELAY_MS: '1200',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  child.stdout.on('data', (chunk) => { mainLog = `${mainLog}${chunk}`.slice(-12_000) })
  child.stderr.on('data', (chunk) => { mainLog = `${mainLog}${chunk}`.slice(-12_000) })
  let targets
  const deadline = Date.now() + 45_000
  while (Date.now() < deadline) {
    try {
      targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      if (targets.some((item) => item.type === 'page' && item.title === 'Astra Desktop')) break
    } catch {
      // Electron is still starting.
    }
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  const target = targets?.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
  if (!target) throw new Error(`Astra Electron renderer not found.\n${mainLog}`)
  socket = new WebSocket(target.webSocketDebuggerUrl)
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true })
    socket.addEventListener('error', reject, { once: true })
  })
  socket.addEventListener('message', (event) => {
    const frame = JSON.parse(String(event.data))
    if (frame.id && pending.has(frame.id)) {
      const handlers = pending.get(frame.id)
      pending.delete(frame.id)
      frame.error ? handlers.reject(new Error(JSON.stringify(frame.error))) : handlers.resolve(frame.result)
    }
    if (frame.method === 'Runtime.exceptionThrown') rendererErrors.push(frame.params)
    if (frame.method === 'Runtime.consoleAPICalled' && frame.params.type === 'error') rendererErrors.push(frame.params)
  })
  await send('Runtime.enable')
  await send('Page.enable')
  await send('Page.bringToFront')
  await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', 45_000, 'desktop shell')
}

function send(method, params = {}) {
  const id = nextId++
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
}

async function evaluate(expression) {
  const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
  if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
  return result.result.value
}

async function waitFor(expression, timeout = 30_000, label = expression) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  throw new Error(`Timed out waiting for ${label}`)
}

async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
}

async function stop(signal = 'SIGTERM') {
  socket?.close()
  socket = undefined
  if (!child || child.exitCode !== null || child.signalCode) return
  const exited = new Promise((resolve) => child.once('exit', resolve))
  try { process.kill(-child.pid, signal) } catch { return }
  if (signal === 'SIGKILL') {
    await exited
    return
  }
  await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))])
  if (child.exitCode === null && !child.signalCode) {
    try { process.kill(-child.pid, 'SIGKILL') } catch { /* Already exited. */ }
    await exited
  }
}

async function snapshot() {
  return evaluate('window.astraDesktop.getSnapshot()')
}

async function dispatch(origin, target, instruction) {
  return evaluate(`window.astraDesktop.dispatchConversationInstruction(${JSON.stringify(origin)}, ${JSON.stringify(target)}, ${JSON.stringify(instruction)})`)
}

async function waitTask(id, status, timeout = 30_000) {
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.collaborationTasks.some((task) => task.id === ${JSON.stringify(id)} && task.status === ${JSON.stringify(status)}))`, timeout, `${id} ${status}`)
  const value = await snapshot()
  return value.collaborationTasks.find((task) => task.id === id)
}

async function turns() {
  const text = await readFile(turnLog, 'utf8').catch(() => '')
  return text.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line))
}

async function rawCollaborationRequest(request) {
  return new Promise((resolve, reject) => {
    const connection = net.createConnection(socketPath)
    let buffer = ''
    connection.setEncoding('utf8')
    connection.on('connect', () => connection.write(`${JSON.stringify(request)}\n`))
    connection.on('data', (chunk) => { buffer += chunk })
    connection.on('error', reject)
    connection.on('close', () => {
      try { resolve(JSON.parse(buffer)) } catch (error) { reject(error) }
    })
    connection.setTimeout(10_000, () => {
      connection.destroy()
      reject(new Error('Raw collaboration request timed out.'))
    })
  })
}

try {
  await launch()
  await openAppNavigation(evaluate, waitFor, '能力中心')
  await waitFor('Boolean(document.querySelector(".capability-view"))')
  await waitFor('window.astraDesktop.getCapabilityCenter().then((value) => value.collaborationService.state === "error")', 30_000, 'visible collaboration failure')
  await waitFor('document.querySelector(".capability-view")?.textContent.includes("协作服务不可用")')
  await screenshot('collaboration-service-error-1440')
  await screenshot('collaboration-service-error-390', 390, 844)
  const narrowOverflow = await evaluate('document.body.scrollWidth - window.innerWidth')
  assert(narrowOverflow <= 1, `Unexpected narrow overflow: ${narrowOverflow}`)
  await screenshot('collaboration-service-error-1440')
  await evaluate('window.astraDesktop.updateSettings({ themePreset: "ocean", themeMode: "dark" })')
  await waitFor('document.documentElement.dataset.themeMode === "dark"')
  await screenshot('collaboration-service-error-dark-1440')
  await screenshot('collaboration-service-error-dark-390', 390, 844)
  await evaluate('window.astraDesktop.updateSettings({ themePreset: "terracotta", themeMode: "light" })')
  await waitFor('document.documentElement.dataset.themeMode === "light"')

  await rm(socketPath, { recursive: true, force: true })
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9, nativeVirtualKeyCode: 48 })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Tab', code: 'Tab', windowsVirtualKeyCode: 9, nativeVirtualKeyCode: 48 })
  await evaluate('document.querySelector(\'[aria-label="重试协作服务"]\').focus()')
  await screenshot('collaboration-service-retry-focus-1440')
  assert.equal(await evaluate('document.activeElement?.getAttribute("aria-label")'), '重试协作服务')
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Enter', code: 'Enter', text: '\r', unmodifiedText: '\r', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 36 })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 36 })
  await waitFor('window.astraDesktop.getCapabilityCenter().then((value) => value.collaborationService.state === "running")', 30_000, 'collaboration service recovered')
  await waitFor('document.querySelector(".capability-summary")?.textContent.includes("协作服务") && document.querySelector(".capability-summary")?.textContent.includes("正常")')
  await screenshot('collaboration-service-running-1440')

  const rejected = await rawCollaborationRequest({
    originConversationId: 'origin-a',
    sessionToken: 'forged-token',
    command: 'list',
    args: [],
    requestId: randomUUID(),
  })
  assert.equal(rejected.ok, false)
  assert.match(rejected.error, /身份验证失败/)

  await evaluate('window.astraDesktop.selectConversation("origin-a")')
  await sendSelectedMessage(evaluate, "[collaboration-cli-list]")
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
    const conversation = value.conversations.find((item) => item.id === 'origin-a');
    return conversation?.messages.some((message) => message.role === 'assistant' && message.status === 'completed' && message.text.includes('"self": true'));
  })`, 30_000, 'authenticated CLI list')

  const [parallelA, parallelB] = await Promise.all([
    dispatch('origin-a', 'target-c', '并发协作 A'),
    dispatch('origin-b', 'target-d', '并发协作 B'),
  ])
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => ['target-c', 'target-d'].every((id) => value.runningConversationIds.includes(id)))`, 10_000, 'simultaneous target execution')
  await Promise.all([waitTask(parallelA.id, 'completed'), waitTask(parallelB.id, 'completed')])

  const [queuedA, queuedB] = await Promise.all([
    dispatch('origin-a', 'target-c', '同目标排队 A'),
    dispatch('origin-b', 'target-c', '同目标排队 B'),
  ])
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
    const ids = ${JSON.stringify([queuedA.id, queuedB.id])};
    const statuses = value.collaborationTasks.filter((task) => ids.includes(task.id)).map((task) => task.status).sort();
    return statuses.join(',') === 'queued,running';
  })`, 10_000, 'same-target tasks enter the CLI one at a time')
  await Promise.all([waitTask(queuedA.id, 'completed'), waitTask(queuedB.id, 'completed')])

  await evaluate('window.astraDesktop.updateSettings({ model: "scheduled-model", reasoningEffort: "high" })')
  const alternate = await dispatch('origin-a', 'target-d', '备用模型协作')
  await waitTask(alternate.id, 'completed')
  const alternateTurn = (await turns()).find((turn) => turn.text.includes('备用模型协作'))
  assert.equal(alternateTurn?.model, 'scheduled-model(thinking:high)')
  await evaluate('window.astraDesktop.updateSettings({ model: "test-model" })')

  const runningBeforeRestart = await dispatch('origin-a', 'target-c', '[hold] 重启前运行')
  const queuedBeforeRestart = await dispatch('origin-b', 'target-c', '重启后排队')
  await waitTask(runningBeforeRestart.id, 'running')
  await waitTask(queuedBeforeRestart.id, 'queued')
  const holdTurnsBefore = (await turns()).filter((turn) => turn.text.includes('[hold] 重启前运行')).length
  assert.equal(holdTurnsBefore, 1)
  await stop('SIGKILL')

  await launch()
  const interrupted = await waitTask(runningBeforeRestart.id, 'interrupted')
  const resumed = await waitTask(queuedBeforeRestart.id, 'completed')
  assert.match(interrupted.error, /避免重复执行/)
  assert.equal(resumed.status, 'completed')
  const holdTurnsAfter = (await turns()).filter((turn) => turn.text.includes('[hold] 重启前运行')).length
  assert.equal(holdTurnsAfter, 1, 'Running collaboration was replayed after restart.')
  const recoveredTarget = (await snapshot()).conversations.find((conversation) => conversation.id === 'target-c')
  assert.equal(recoveredTarget.messages.some((message) => message.status === 'streaming'), false)
  await openAppNavigation(evaluate, waitFor, '协作中心')
  await waitFor('document.querySelector(".collaboration-view")?.textContent.includes("重启后排队")')
  await screenshot('collaboration-restart-recovery-1440')

  await evaluate('window.astraDesktop.createWorkspace("collaboration-removable")')
  await evaluate('window.astraDesktop.removeWorkspace("workspace")')
  assert.deepEqual((await snapshot()).collaborationTasks, [])

  assert.deepEqual(rendererErrors, [])
  const result = {
    serviceFailureVisible: true,
    serviceRetryRecovered: true,
    forgedTokenRejected: true,
    authenticatedCliSucceeded: true,
    parallelTaskIds: [parallelA.id, parallelB.id],
    sameTargetQueueTaskIds: [queuedA.id, queuedB.id],
    alternateModel: alternateTurn.model,
    restartedRunningStatus: interrupted.status,
    restartedQueuedStatus: resumed.status,
    runningTaskReplayed: holdTurnsAfter !== holdTurnsBefore,
    staleStreamingMessages: 0,
    narrowOverflow,
    runtimeErrors: rendererErrors,
  }
  await writeFile(path.join(evidence, 'collaboration-reliability-result.json'), `${JSON.stringify(result, null, 2)}\n`)
  console.log(JSON.stringify(result, null, 2))
} catch (error) {
  await writeFile(path.join(evidence, 'collaboration-reliability-failure.txt'), `${error.stack || error}\n\n${mainLog}`)
  throw error
} finally {
  await stop()
}
