import { sendSelectedMessage } from './cdp-navigation.mjs'
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, realpath, rename, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import electron from 'electron'

const appRoot = fileURLToPath(new URL('..', import.meta.url))
const root = await realpath(await mkdtemp(path.join(os.tmpdir(), 'astra-queued-history-')))
const userData = path.join(root, 'user')
const workspace = path.join(root, 'workspace')
const stateRoot = path.join(root, 'astra')
const gate = path.join(root, 'bind-gate')
const turnLog = path.join(root, 'turns.jsonl')
const terminalGate = path.join(root, 'terminal-gate')
const astraSnapshots = path.join(userData, 'conversations', 'astra')
await Promise.all([mkdir(workspace), mkdir(astraSnapshots, { recursive: true })])
const git = (...args) => execFileSync('git', ['-C', workspace, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim()
git('init', '--quiet')
await writeFile(path.join(workspace, 'base.txt'), 'tracked baseline\n')
git('add', 'base.txt')
git('-c', 'user.name=Acceptance', '-c', 'user.email=acceptance@example.invalid', 'commit', '--quiet', '-m', 'Fixture')
const now = '2026-12-02T00:00:00.000Z'
const fixtureChat = { id: 'queue-chat', title: 'Queue regression', workspaceId: 'workspace', model: 'test-model', createdAt: now, updatedAt: now, messages: [], source: 'astra' }
const referenceNeedle = 'explicit-reference-marker'
const reference = { ...fixtureChat, id: 'reference-chat', title: 'Selected reference', archivedAt: now, sourcePath: path.join(astraSnapshots, 'reference-chat.json') }
await writeFile(reference.sourcePath, JSON.stringify({
  ...reference, version: 1,
  messages: [{ id: 'reference-response', role: 'assistant', text: referenceNeedle, status: 'completed', createdAt: now, tools: [] }],
}))
await writeFile(path.join(userData, 'workspace.json'), JSON.stringify({
  workspaces: [{ id: 'workspace', name: 'Test workspace', path: workspace }],
  conversations: [fixtureChat, reference],
  fileAccessGuideCompleted: true,
  settings: { model: 'test-model', permissionMode: 'prompt', activeWorkspaceId: 'workspace', activeConversationId: fixtureChat.id, notificationsEnabled: false },
}))

const listener = createServer()
listener.listen(0, '127.0.0.1')
await once(listener, 'listening')
const { port } = listener.address()
await new Promise((resolve) => listener.close(resolve))
const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: appRoot,
  env: {
    ...process.env, TMPDIR: root,
    ASTRA_DESKTOP_BIN: path.join(appRoot, 'tests', 'fixtures', 'fake-notifications-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: stateRoot, CODEX_HOME: path.join(root, 'codex'),
    ASTRA_QA_TURN_LOG: turnLog, ASTRA_QA_BIND_GATE: gate, ASTRA_QA_TERMINAL_GATE: terminalGate,
  },
  stdio: ['ignore', 'ignore', 'pipe'],
})
let output = ''
child.stderr.on('data', (chunk) => { output = (output + chunk).slice(-3_000) })
let socket
const waitFor = async (read, description) => {
  const deadline = Date.now() + 30_000
  while (Date.now() < deadline) {
    const result = await read()
    if (result) return result
    await delay(100)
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
    const resolve = pending.get(frame.id)
    if (!resolve) return
    pending.delete(frame.id)
    resolve(frame)
  })
  const evaluate = async (expression) => {
    const frame = await new Promise((resolve) => {
      const id = ++sequence
      pending.set(id, resolve)
      socket.send(JSON.stringify({ id, method: 'Runtime.evaluate', params: { expression, returnByValue: true, awaitPromise: true } }))
    })
    const result = frame.result
    if (result?.exceptionDetails || frame.error) throw new Error(JSON.stringify(result?.exceptionDetails || frame.error))
    return result.result.value
  }
  const call = (method, ...args) => evaluate(`window.astraDesktop.${method}(${args.map((arg) => JSON.stringify(arg)).join(',')})`)
  const snapshot = () => call('getSnapshot')
  const conversation = async (id = fixtureChat.id) => (await snapshot()).conversations.find((item) => item.id === id)
  const waitingBind = (position) => waitFor(async () => {
    const tokens = (await readFile(`${gate}.log`, 'utf8').catch(() => '')).trim().split('\n').filter(Boolean)
    return tokens[position]
  }, `queued draft ${position + 1} reaching the blocked CLI bind`)
  const finished = (id, assistantCount) => waitFor(async () => {
    const state = await snapshot()
    const chat = state.conversations.find((item) => item.id === id)
    return chat && !state.runningConversationIds.includes(id)
      && chat.messages.filter((message) => message.role === 'assistant' && message.status === 'completed').length >= assistantCount
      ? chat : undefined
  }, 'conversation finishing')
  const loggedTurns = async () => (await readFile(turnLog, 'utf8')).trim().split('\n').map((line) => JSON.parse(line)[0].text)

  await waitFor(async () => (await evaluate('window.astraDesktop?.getSnapshot().then((value) => value.auth.signedIn)')), 'connected CLI fixture')
  await sendSelectedMessage(evaluate, '需要审批以保持第一轮运行')
  const approval = await waitFor(async () => (await snapshot()).approvals[0], 'first turn approval')
  await sendSelectedMessage(evaluate, '草稿甲，准备取消')
  await sendSelectedMessage(evaluate, '草稿乙的旧内容')
  const [cancelled, edited] = (await conversation()).messages.filter((message) => message.status === 'queued')
  assert.ok(cancelled && edited)
  const untracked = path.join(workspace, 'untracked.txt')
  await writeFile(untracked, 'unique content for the isolated Diff object test\n')
  const oid = git('hash-object', untracked)
  assert.throws(() => git('cat-file', '-e', oid))

  await writeFile(gate, 'enabled')
  await call('respondApproval', approval.id, 'allow_once')
  const firstGate = await waitingBind(0)
  await call('cancelQueuedMessage', fixtureChat.id, cancelled.id)
  await writeFile(`${gate}.${firstGate}`, '')
  const secondGate = await waitingBind(1)
  await call('updateQueuedMessage', fixtureChat.id, edited.id, '草稿乙的最新内容')
  const snapshotPath = (await conversation()).sourcePath
  await rename(snapshotPath, `${snapshotPath}.backup`)
  await mkdir(snapshotPath)
  try {
    await writeFile(`${gate}.${secondGate}`, '')
    await waitFor(async () => (await conversation()).messages.some((message) => (
      message.role === 'system' && message.text.includes('Astra 已接收这条消息，但本地会话保存失败')
    )), 'the CLI admission and the local-only save error')
  } finally {
    await rm(snapshotPath, { recursive: true })
    await rename(`${snapshotPath}.backup`, snapshotPath)
  }
  await writeFile(terminalGate, '')
  const settled = await finished(fixtureChat.id, 2)
  await rm(gate)
  const sent = await loggedTurns()
  assert.equal(sent.length, 2)
  assert.equal(sent[1], '草稿乙的最新内容')
  assert.ok(!sent.some((text) => /草稿甲|草稿乙的旧内容/.test(text)))
  assert.ok(!settled.messages.some((message) => message.id === cancelled.id))
  const changes = settled.messages.find((message) => message.changes)?.changes
  assert.ok(changes?.files.some((file) => file.path === 'untracked.txt'))
  assert.match((await call('reviewConversationChanges', fixtureChat.id, changes.messageId)).patch, /isolated Diff object test/)
  assert.throws(() => git('cat-file', '-e', oid))
  assert.equal(git('diff', '--cached', '--name-only'), '')

  const checkpoint = await call('createTaskCheckpoint', fixtureChat.id, 'Before re-import')
  const transcript = settled.messages.filter((message) => message.role === 'user' || message.role === 'assistant')
  const journalDir = path.join(stateRoot, 'sessions', 'v1', 'users', 'fixture', 'sessions')
  await mkdir(journalDir, { recursive: true })
  const journal = path.join(journalDir, `${settled.runtimeId || settled.id}.jsonl`)
  const record = (user, assistant) => JSON.stringify({ type: 'turn', ts: now, user_input: user, assistant_output: assistant, model: 'test-model' })
  const originalHistory = `${record(transcript[0].text, transcript[1].text)}\n${record(transcript[2].text, transcript[3].text)}\n`
  await writeFile(journal, originalHistory)
  assert.deepEqual(await call('importHistory', [journal]), { imported: 0, updated: 0 })
  assert.deepEqual((await conversation()).messages.filter((message) => message.role !== 'system').map((message) => message.id), transcript.map((message) => message.id))
  await writeFile(journal, `${originalHistory}${record('New CLI question', 'New CLI answer')}\n`)
  assert.deepEqual(await call('importHistory', [journal]), { imported: 0, updated: 1 })
  assert.deepEqual((await conversation()).messages.filter((message) => message.role !== 'system').slice(0, transcript.length).map((message) => message.id), transcript.map((message) => message.id))

  const branch = await call('branchFromTaskCheckpoint', fixtureChat.id, checkpoint.id)
  assert.equal(branch.messages.at(-1).id, checkpoint.messageId)
  await call('attachConversationReferences', branch.id, [reference.id])
  await sendSelectedMessage(evaluate, '这是分支首轮的用户输入')
  const branchProgress = await waitFor(async () => {
    const state = await snapshot()
    const approval = state.approvals.find((item) => item.conversationId === branch.id)
    if (approval) return { approval }
    if (!state.runningConversationIds.includes(branch.id)) return {}
  }, 'branch turn reaching the fixture approval or finishing')
  if (branchProgress.approval) await call('respondApproval', branchProgress.approval.id, 'allow_once')
  await finished(branch.id, 3)
  const firstBranchInput = (await loggedTurns()).at(-1)
  assert.ok(firstBranchInput.includes(referenceNeedle))
  assert.ok(firstBranchInput.includes('草稿乙的最新内容'))
  assert.ok(firstBranchInput.includes('这是分支首轮的用户输入'))
  console.log(JSON.stringify({
    cancelledDraftNotSent: true, editedDraftSentOnce: true, admittedTurnSurvivedSaveFailure: true, reimportKeptCheckpoint: true,
    branchSentExplicitReference: true, untrackedBlobAbsentFromWorkspaceObjects: true,
  }))
} finally {
  socket?.close()
  if (child.exitCode === null && child.signalCode === null) {
    const exited = once(child, 'exit')
    child.kill('SIGTERM')
    await Promise.race([exited, delay(3_000)])
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL')
      await exited
    }
  }
  await rm(root, { recursive: true, force: true })
}
