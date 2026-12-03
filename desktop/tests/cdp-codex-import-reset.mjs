import assert from 'node:assert/strict'
import { spawn, execFile } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { DatabaseSync } from 'node:sqlite'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import electron from 'electron'
import { openAppNavigation, sendSelectedMessage } from './cdp-navigation.mjs'

const execute = promisify(execFile)
const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-reset-ui-'))
const source = path.join(temporary, 'source-project')
const codexHome = path.join(temporary, 'codex-home')
const sourceWorktree = path.join(codexHome, 'worktrees', 'task', 'source-worktree')
const missing = path.join(temporary, 'missing-project')
const userData = path.join(temporary, 'user-data')
const localState = path.join(temporary, 'local-state')
const turnLog = path.join(temporary, 'turns.jsonl')
const evidence = path.join(root, 'test-evidence')
await mkdir(source, { recursive: true })
await mkdir(codexHome, { recursive: true })
await mkdir(localState, { recursive: true })
await mkdir(evidence, { recursive: true })
await writeFile(path.join(source, 'README.md'), 'reset fixture\n')
await execute('git', ['init', '--quiet', source])
await execute('git', ['-C', source, 'config', 'user.name', 'Test'])
await execute('git', ['-C', source, 'config', 'user.email', 'test@example.invalid'])
await execute('git', ['-C', source, 'add', '.'])
await execute('git', ['-C', source, 'commit', '--quiet', '-m', 'Initial'])
await mkdir(path.dirname(sourceWorktree), { recursive: true })
await execute('git', ['-C', source, 'worktree', 'add', '--detach', sourceWorktree])
await writeFile(path.join(sourceWorktree, 'progress.md'), 'keep unfinished work\n')
const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
database.exec('create table threads (id text, title text, cwd text, model text, created_at integer, updated_at integer, rollout_path text, first_user_message text, preview text, archived integer)')
const insertThread = database.prepare('insert into threads (id, title, cwd, model, created_at, updated_at, rollout_path, first_user_message, preview, archived) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
insertThread.run('reset-fixture', '重置测试会话', sourceWorktree, 'test', Date.now(), Date.now(), '', '重置测试会话', '', 0)
insertThread.run('missing-fixture', '只读历史测试', missing, 'test', Date.now(), Date.now(), '', '只读历史测试', '', 0)
database.close()

const portServer = createServer()
portServer.listen(0, '127.0.0.1')
await once(portServer, 'listening')
const address = portServer.address()
assert(address && typeof address === 'object')
const port = address.port
await new Promise((resolve) => portServer.close(resolve))
const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: root,
  env: {
    ...process.env,
    CODEX_HOME: codexHome,
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: localState,
    ASTRA_FAKE_TURN_LOG: turnLog,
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
  const waitFor = async (expression, timeout = 30_000) => {
    const deadline = Date.now() + timeout
    while (Date.now() < deadline) {
      if (await evaluate(`Boolean(${expression})`)) return
      await new Promise((resolve) => setTimeout(resolve, 200))
    }
    throw new Error(`Timed out waiting for ${expression}`)
  }
  const clickText = (selector, text) => evaluate(`(() => {
    const element = [...document.querySelectorAll(${JSON.stringify(selector)})].find((item) => item.getClientRects().length && item.textContent.replace(/\\s+/g, '').includes(${JSON.stringify(text)}.replace(/\\s+/g, '')));
    if (!element) throw new Error('Element not found: ' + ${JSON.stringify(text)});
    element.click();
  })()`)
  const screenshot = async (name, width, height) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await new Promise((resolve) => setTimeout(resolve, 250))
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
  }

  await send('Runtime.enable')
  await send('Page.enable')
  await waitFor('Boolean(document.querySelector(".desktop-shell"))')
  await evaluate('window.astraDesktop.dismissFileAccessGuide()')
  const imported = await evaluate(`window.astraDesktop.importCodex({
    selectedWorkspaces: ${JSON.stringify([sourceWorktree, missing])},
    resources: { automations: false, memories: false, skills: false, mcpServers: false, plugins: false }
  })`)
  assert.equal(imported.imported, 2)
  assert.equal(imported.unavailableWorkspaces, 1)
  const importedSnapshot = await evaluate('window.astraDesktop.getSnapshot()')
  const importedWorktree = importedSnapshot.workspaces.find((workspace) => workspace.codexWorkspaceMode === 'worktree')
  assert.equal(await readFile(path.join(importedWorktree.path, 'progress.md'), 'utf8'), 'keep unfinished work\n')
  const history = importedSnapshot.conversations.find((conversation) => conversation.id === 'codex:missing-fixture')
  assert.equal(history.resumeUnavailable, true)
  await evaluate('window.astraDesktop.selectConversation("codex:missing-fixture")')
  await waitFor('document.body.innerText.includes("Codex 历史可查看，工作目录不可用")')
  assert(await evaluate(`document.querySelector('[aria-label="发送消息"]')?.disabled`))
  await evaluate('window.astraDesktop.selectConversation("codex:reset-fixture")')
  await sendSelectedMessage(evaluate, "接续 Git worktree")
  await waitFor('document.body.innerText.includes("已完成测试任务。")')
  const worktreeTurn = JSON.parse((await readFile(turnLog, 'utf8')).trim())
  assert.equal(worktreeTurn.cwd, await realpath(importedWorktree.path))
  const native = await evaluate('window.astraDesktop.newConversation()')
  await evaluate(`window.astraDesktop.deleteConversations([${JSON.stringify(native.id)}])`)
  const deletedBeforeReset = JSON.parse(await readFile(path.join(userData, 'workspace.json'), 'utf8')).deletedConversationIds
  assert(deletedBeforeReset.includes(native.id))
  await openAppNavigation(evaluate, waitFor, '数据导入')
  await clickText('.codex-source-card button', '清除已导入的 Codex 数据')
  await waitFor('document.body.innerText.includes("清除全部 Codex 导入数据")')
  await screenshot('codex-import-reset-confirm-1440', 1440, 900)
  await clickText('.ant-modal-confirm button', '全部清除')
  await waitFor('document.body.innerText.includes("已清除")')
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.workspaces.length === 1 && snapshot.conversations.length === 0 && snapshot.codexImport === null)')
  const snapshot = await evaluate('window.astraDesktop.getSnapshot()')
  assert.equal(snapshot.workspaces[0].available, true)
  assert.equal(snapshot.codexImport, null)
  const deletedAfterReset = JSON.parse(await readFile(path.join(userData, 'workspace.json'), 'utf8')).deletedConversationIds
  assert(deletedAfterReset.includes(native.id))
  assert(!deletedAfterReset.some((id) => id.startsWith('codex:')))
  if (process.env.DEBUG_ONLY) console.log(await execute('find', [path.join(userData, 'workspaces', 'codex'), '-maxdepth', '4', '-print']))
  assert.deepEqual(await readdir(path.join(userData, 'workspaces', 'codex')), [])
  assert.deepEqual(await readdir(path.join(userData, 'imports', 'codex')), [])
  const worktrees = (await execute('git', ['-C', source, 'worktree', 'list', '--porcelain'])).stdout
  assert(worktrees.includes(await realpath(sourceWorktree)))
  assert(!worktrees.includes(importedWorktree.path))
  assert.equal(await readFile(path.join(sourceWorktree, 'progress.md'), 'utf8'), 'keep unfinished work\n')
  await screenshot('codex-import-reset-complete-1440', 1440, 900)
  await screenshot('codex-import-reset-complete-390', 390, 844)
  const layout = await evaluate('({ viewport: innerWidth, documentWidth: document.documentElement.scrollWidth })')
  assert(layout.documentWidth <= layout.viewport, `Unexpected horizontal overflow: ${JSON.stringify(layout)}`)
  assert.equal(errors.length, 0, JSON.stringify(errors))
  await writeFile(path.join(evidence, 'codex-import-reset-result.json'), `${JSON.stringify({ result: 'passed', layout, errors }, null, 2)}\n`)
  console.log(JSON.stringify({ ok: true, layout }))
} finally {
  if (socket) socket.close()
  if (child.exitCode === null && child.signalCode === null) {
    const exited = once(child, 'exit', { signal: AbortSignal.timeout(5_000) })
    child.kill('SIGTERM')
    await exited.catch(() => child.kill('SIGKILL'))
  }
  await rm(temporary, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 })
}
