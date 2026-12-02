import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { copyFile, mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import electron from 'electron'
import { openAppNavigation } from './cdp-navigation.mjs'

const appRoot = fileURLToPath(new URL('..', import.meta.url))
const root = await mkdtemp(path.join(os.tmpdir(), 'astra-review-hardening-'))
const userData = path.join(root, 'user-data')
const stateRoot = path.join(root, 'local-state')
const workspace = path.join(root, 'workspace')
const otherWorkspace = path.join(root, 'other-workspace')
const conversationRoot = path.join(userData, 'conversations', 'astra')
const turnLog = path.join(root, 'turns.jsonl')
const executable = path.join(root, 'fake-review-astra.mjs')
await copyFile(path.join(appRoot, 'tests', 'fixtures', 'fake-review-astra.mjs'), executable)
const evidence = path.join(appRoot, 'test-evidence')
const now = new Date().toISOString()
await Promise.all([mkdir(workspace, { recursive: true }), mkdir(otherWorkspace, { recursive: true }), mkdir(conversationRoot, { recursive: true }), mkdir(evidence, { recursive: true })])
await writeFile(turnLog, '')

const message = (id, role, text, usage) => ({
  id, role, text, createdAt: now, status: 'completed', tools: [], ...(usage ? { usage } : {}),
})
const archived = {
  id: 'archived-chat', workspaceId: 'workspace', title: 'Archived chat', model: 'test-model',
  createdAt: now, updatedAt: now, source: 'astra', archivedAt: now,
  messages: [message('archived-answer', 'assistant', 'Archived answer', { input: 100, output: 20 })],
}
const regenerate = {
  id: 'regenerate-chat', workspaceId: 'workspace', title: 'Regenerate chat', model: 'test-model',
  createdAt: now, updatedAt: now, source: 'astra',
  messages: [message('original-user', 'user', 'Fix it safely'), message('original-answer', 'assistant', 'Old answer', { input: 100, output: 20 })],
}
for (const conversation of [archived, regenerate]) {
  conversation.sourcePath = path.join(conversationRoot, `${conversation.id}.json`)
  await writeFile(conversation.sourcePath, JSON.stringify({
    version: 1, source: 'astra', id: conversation.id, title: conversation.title, model: conversation.model,
    createdAt: now, updatedAt: now, messages: conversation.messages,
  }))
}
await writeFile(path.join(userData, 'workspace.json'), JSON.stringify({
  workspaces: [{ id: 'workspace', path: workspace, name: 'review-workspace', available: true }],
  conversations: [archived, regenerate], collaborationTasks: [], subagents: [], works: [], scheduledTasks: [], scheduledRuns: [],
  codexImport: null, fileAccessGuideCompleted: true, restrictWorkspaces: false, deletedConversationIds: [],
  settings: { model: 'test-model', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: archived.id, notificationsEnabled: true },
}))

const listener = createServer()
listener.listen(0, '127.0.0.1')
await once(listener, 'listening')
const { port } = listener.address()
await new Promise((resolve) => listener.close(resolve))
const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: appRoot,
  env: { ...process.env, ASTRA_DESKTOP_BIN: executable, ASTRA_LOCAL_STATE_ROOT: stateRoot, ASTRA_QA_TURN_LOG: turnLog, CODEX_HOME: path.join(root, 'codex') },
  stdio: ['ignore', 'ignore', 'pipe'],
})
let output = ''
child.stderr.on('data', (chunk) => { output = `${output}${chunk}`.slice(-8_000) })
let socket
let evaluate
const waitFor = async (read, description) => {
  const deadline = Date.now() + 30_000
  while (Date.now() < deadline) {
    const result = typeof read === 'string' ? await evaluate(read) : await read()
    if (result) return result
    await new Promise((resolve) => setTimeout(resolve, 100))
  }
  assert.fail(`Timed out waiting for ${description}\n${output}`)
}
try {
  const target = await waitFor(async () => {
    try {
      const pages = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      return pages.find((page) => page.type === 'page' && page.title === 'Astra Desktop')
    } catch {
      return undefined
    }
  }, 'desktop renderer')
  socket = new WebSocket(target.webSocketDebuggerUrl)
  await once(socket, 'open')
  let sequence = 0
  const pending = new Map()
  socket.addEventListener('message', (event) => {
    const frame = JSON.parse(event.data)
    const handlers = pending.get(frame.id)
    if (!handlers) return
    pending.delete(frame.id)
    if (frame.error) handlers.reject(new Error(`${handlers.method} ${handlers.expression || ''}: ${JSON.stringify(frame.error)}`))
    else handlers.resolve(frame.result)
  })
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++sequence
    pending.set(id, { resolve, reject, method, expression: params.expression })
    socket.send(JSON.stringify({ id, method, params }))
  })
  evaluate = async (expression) => {
    const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    if (result?.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
    return result.result.value
  }
  const call = (method, ...args) => evaluate(`window.astraDesktop.${method}(${args.map((arg) => JSON.stringify(arg)).join(',')})`)
  const snapshot = () => call('getSnapshot')
  const idle = (id) => waitFor(async () => !(await snapshot()).runningConversationIds.includes(id), `idle ${id}`)
  const screenshot = async (name, width = 1440, height = 900, scrollSelector) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    if (scrollSelector) await evaluate(`document.querySelector(${JSON.stringify(scrollSelector)})?.scrollIntoView({ block: "center" })`)
    await new Promise((resolve) => setTimeout(resolve, 200))
    assert(await evaluate('document.documentElement.scrollWidth <= document.documentElement.clientWidth'), `Horizontal overflow in ${name}`)
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, name), Buffer.from(result.data, 'base64'))
  }

  await waitFor(async () => (await snapshot()).auth.signedIn, 'CLI fixture')
  await call('sendMessage', '继续归档会话')
  await idle(archived.id)
  const unarchived = (await snapshot()).conversations.find((item) => item.id === archived.id)
  assert.equal(unarchived.archivedAt, undefined)
  assert.equal(unarchived.messages.at(-1).status, 'completed')

  await call('regenerateMessage', regenerate.id, 'original-answer')
  const branch = (await snapshot()).conversations.find((item) => item.parentId === regenerate.id)
  assert(branch, 'Regenerate branch was not created')
  await idle(branch.id)
  const branchUsers = branch.messages.filter((item) => item.role === 'user')
  assert.equal(branchUsers.length, 1)
  assert.equal(branchUsers[0].text, 'Fix it safely')
  const regeneratedInput = JSON.parse((await readFile(turnLog, 'utf8')).trim().split('\n').at(-1))
  assert.equal(regeneratedInput.input[0].text.split('Fix it safely').length - 1, 1)

  const usage = await call('getUsageSummary', 'all')
  assert.equal(usage.totals.total, 240)
  assert.equal(usage.conversationCount, 2)
  await openAppNavigation(evaluate, waitFor, 'Token 用量')
  await waitFor('document.querySelector(".usage-metrics")?.textContent.includes("240")', 'aggregate usage UI')
  await screenshot('usage-aggregate-1440.png', 1440, 900)
  await screenshot('usage-aggregate-390.png', 390, 844)
  await evaluate('document.querySelector(\'[aria-label="返回聊天"]\').click()')

  const disconnect = await call('newConversation')
  await call('sendMessage', '[disconnect]')
  await idle(disconnect.id)
  const disconnected = (await snapshot()).conversations.find((item) => item.id === disconnect.id)
  assert.equal(disconnected.messages.find((item) => item.role === 'assistant').status, 'failed')
  assert.equal(disconnected.messages.at(-1).status, 'failed')
  assert((await snapshot()).notifications.items.some((item) => item.kind === 'failed' && item.conversationId === disconnect.id))

  const submitDraft = (text) => evaluate(`(() => {
    const input = document.querySelector('.composer-input');
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set.call(input, ${JSON.stringify(text)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
  const sendDraft = () => evaluate('document.querySelector(".composer-send").click()')

  const refused = await call('newConversation')
  await submitDraft('[reject-turn]')
  await waitFor('!document.querySelector(".composer-send").disabled', 'sendable draft')
  await sendDraft()
  await waitFor('document.querySelector(".error-alert")?.textContent.includes("Fixture rejected turn admission")', 'CLI admission error in composer')
  assert.equal(await evaluate('document.querySelector(".composer-input").value'), '')
  const refusedChat = (await snapshot()).conversations.find((item) => item.id === refused.id)
  assert.equal(refusedChat.messages.filter((item) => item.role === 'user' && item.text === '[reject-turn]').length, 1)
  assert.equal(refusedChat.messages.find((item) => item.role === 'assistant').status, 'failed')
  await screenshot('composer-rejected-1440.png', 1440, 900)

  await call('deleteConversations', [disconnect.id, refused.id])
  const emptyWorkspace = await call('createWorkspace', 'offline-draft')
  await call('activateWorkspace', emptyWorkspace.id)
  await rename(executable, `${executable}.disabled`)
  await call('refreshAuth')
  await submitDraft('保留这段发送前草稿')
  await waitFor('!document.querySelector(".composer-send").disabled', 'sendable draft with CLI offline')
  await sendDraft()
  await waitFor('document.querySelector(".error-alert") && !document.querySelector(".error-alert").textContent.includes("Fixture rejected turn admission")', 'early send error in composer')
  assert.equal(await evaluate('document.querySelector(".composer-input").value'), '保留这段发送前草稿')
  assert(!(await snapshot()).conversations.some((item) => item.workspaceId === emptyWorkspace.id))
  await screenshot('composer-draft-restored-390.png', 390, 844)
  await rename(`${executable}.disabled`, executable)
  await call('refreshAuth')
  await call('activateWorkspace', 'workspace')
  const workspaces = (await snapshot()).workspaces
  const lifecycleWorkspace = workspaces.find((item) => item.id === 'workspace')
  const work = await call('startWork', { workspaceId: lifecycleWorkspace.id, goal: 'Hold work for removal guard', doneWhen: [] })
  assert.equal(work.activity, 'working')
  const observedWork = await call('refreshWork', work.id)
  assert.equal(observedWork.status, 'blocked')
  assert.equal(observedWork.tasks[0].title, 'Hold for lifecycle checks')
  await openAppNavigation(evaluate, waitFor, '目标与任务')
  await waitFor('document.querySelector(".work-detail")?.textContent.includes("Hold for lifecycle checks")', 'work task graph')
  await waitFor('!document.querySelector(".ant-message-notice")', 'transient messages to dismiss')
  assert(await evaluate('document.querySelector(".work-continue button")?.disabled'))
  await screenshot('work-running-continue-disabled-1440.png', 1440, 900, '.work-continue')
  await screenshot('work-running-continue-disabled-390.png', 390, 844, '.work-continue')
  const removalError = await evaluate(`window.astraDesktop.removeWorkspace(${JSON.stringify(lifecycleWorkspace.id)}).catch((error) => error.message)`)
  assert.match(removalError, /Stop the tasks/)

  console.log(JSON.stringify({ archivedSend: true, regenerateOnce: true, usageTotal: usage.totals.total, disconnectFailed: true, rejectedDraftNotDuplicated: true, draftRestored: true, workRemovalGuarded: true }))
} finally {
  socket?.close()
  await rename(`${executable}.disabled`, executable).catch(() => undefined)
  if (child.exitCode === null && child.signalCode === null) {
    const exited = once(child, 'exit')
    child.kill('SIGTERM')
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 3_000))])
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL')
      await exited
    }
  }
  await rm(root, { recursive: true, force: true })
}
