import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { lstat, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { DatabaseSync } from 'node:sqlite'
import electron from 'electron'
import { openAppNavigation, sendSelectedMessage } from './cdp-navigation.mjs'

const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-codex-import-worktree-ui-'))
const userData = path.join(temporary, 'user-data')
const localState = path.join(temporary, 'local-state')
const turnLog = path.join(temporary, 'turns.jsonl')
const codexHome = path.join(temporary, 'codex-home')
const selectedSource = path.join(temporary, 'source', 'sample-app')
const otherSource = path.join(temporary, 'source', 'other-project')
const evidence = path.join(root, 'test-evidence')
await mkdir(localState, { recursive: true })
await mkdir(codexHome, { recursive: true })
await mkdir(selectedSource, { recursive: true })
await mkdir(otherSource, { recursive: true })
await writeFile(path.join(selectedSource, 'README.md'), 'Selected workspace fixture\n')
await writeFile(path.join(otherSource, 'README.md'), 'Other workspace fixture\n')
const database = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'))
database.exec('create table threads (id text, title text, cwd text, model text, created_at integer, updated_at integer, rollout_path text, first_user_message text, preview text, archived integer)')
const insertThread = database.prepare('insert into threads values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
for (let index = 0; index < 800; index += 1) {
  insertThread.run(`selected-${index}`, `选中会话 ${index}`, selectedSource, 'test', Date.now(), Date.now(), '', `选中会话 ${index}`, '', 0)
}
insertThread.run('other-1', '其他会话', otherSource, 'test', Date.now(), Date.now(), '', '其他会话', '', 0)
database.close()
await mkdir(evidence, { recursive: true })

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
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: localState,
    ASTRA_FAKE_TURN_LOG: turnLog,
    CODEX_HOME: codexHome,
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
  const screenshot = async (name, width, height) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await new Promise((resolve) => setTimeout(resolve, 300))
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
  }
  const press = async (key, code, keyCode) => {
    await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode, ...(key === ' ' ? { text: ' ' } : {}) })
    await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode })
  }
  const clickText = (selector, label) => evaluate(`(() => {
    const item = [...document.querySelectorAll(${JSON.stringify(selector)})].find((element) => element.getClientRects().length && element.textContent.replace(/\\s+/g, '').includes(${JSON.stringify(label)}.replace(/\\s+/g, '')));
    if (!item) throw new Error('Missing mode: ' + ${JSON.stringify(label)});
    item.click();
  })()`)

  await send('Runtime.enable')
  await send('Page.enable')
  await waitFor('Boolean(document.querySelector(".desktop-shell"))')
  await evaluate('window.astraDesktop.dismissFileAccessGuide()')
  await openAppNavigation(evaluate, waitFor, '数据导入')
  await waitFor('Boolean(document.querySelector(".codex-workspace-mode"))')
  await waitFor('document.querySelector(".codex-source-card")?.textContent.includes("普通项目沿用原目录")')
  await waitFor('![...document.querySelectorAll("[role=dialog]")].some((dialog) => dialog.getClientRects().length)')
  await screenshot('codex-import-worktree-1440', 1440, 900)

  await clickText('.codex-source-card button', '选择内容')
  if (process.env.DEBUG_ONLY) console.log(await evaluate('document.body.innerText'))
  await waitFor('Boolean(document.querySelector(".codex-import-selection-modal .ant-modal"))')
  await screenshot('codex-import-selection-1440', 1440, 900)
  await clickText('.codex-selection-workspace-tools button', '清空')
  await evaluate(`(() => {
    const input = document.querySelector('input[aria-label="搜索 Codex 工作区"]');
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(input, 'sample-app');
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
  await waitFor('document.querySelectorAll(".codex-selection-workspace-item").length === 1')
  await evaluate('document.querySelector(".codex-selection-workspace-item input").click()')
  await clickText('.codex-selection-resources .ant-checkbox-wrapper', 'Skill（')
  await waitFor('document.querySelector(".codex-selection-workspace-heading")?.textContent.includes("已选 1 个")')
  await clickText('.codex-import-selection-modal .ant-modal-footer button', '确认选择（1）')
  if (process.env.DEBUG_ONLY) console.log(await evaluate('document.body.innerText'))
  await waitFor('document.body.innerText.includes("本次已选 1 个工作区")')
  await waitFor('document.querySelector(".codex-source-card")?.textContent.includes("可导入共")')
  await new Promise((resolve) => setTimeout(resolve, 350))
  await screenshot('codex-import-selected-1440', 1440, 900)
  await clickText('.codex-source-card button', '修改选择')
  await waitFor('document.querySelector(".codex-selection-workspace-heading")?.textContent.includes("已选 1 个")')
  assert(await evaluate('[...document.querySelectorAll(".codex-selection-workspace-item input")].filter((input) => input.checked).length') === 1, 'Reopening the selector did not preserve the current selection.')
  await clickText('.codex-import-selection-modal .ant-modal-footer button', '取消')
  await new Promise((resolve) => setTimeout(resolve, 300))
  await screenshot('codex-import-selected-390', 390, 844)
  const mobileSelectedLayout = await evaluate(`({ viewport: window.innerWidth, documentWidth: document.documentElement.scrollWidth })`)
  assert(mobileSelectedLayout.documentWidth <= mobileSelectedLayout.viewport, `Selected import summary caused horizontal overflow: ${JSON.stringify(mobileSelectedLayout)}`)
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await clickText('.codex-workspace-mode button', '恢复全部')
  await waitFor('document.body.innerText.includes("全部内容")')

  await clickText('.codex-source-card button', '选择内容')
  await clickText('.codex-selection-workspace-tools button', '清空')
  await evaluate('document.querySelector(".codex-selection-workspace-item input").focus()')
  await press(' ', 'Space', 32)
  await waitFor('document.querySelector(".codex-selection-workspace-item input").checked')
  await clickText('.codex-import-selection-modal .ant-modal-footer button', '取消')

  await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
  await clickText('.codex-source-card button', '选择内容')
  await waitFor('Boolean(document.querySelector(".codex-import-selection-modal .ant-modal"))')
  await new Promise((resolve) => setTimeout(resolve, 300))
  const mobileScreenshot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, 'codex-import-worktree-390.png'), Buffer.from(mobileScreenshot.data, 'base64'))
  const layout = await evaluate(`(() => {
    const mode = document.querySelector('.codex-import-selection-modal .ant-modal');
    const rect = mode.getBoundingClientRect();
    return {
      viewport: window.innerWidth,
      documentWidth: document.documentElement.scrollWidth,
      modeLeft: rect.left,
      modeRight: rect.right,
      modeWidth: rect.width,
      activeElement: document.activeElement?.tagName,
    };
  })()`)
  assert(layout.documentWidth <= layout.viewport, `Unexpected horizontal overflow: ${JSON.stringify(layout)}`)
  assert(layout.modeLeft >= 0 && layout.modeRight <= layout.viewport, `Selection modal is clipped: ${JSON.stringify(layout)}`)
  await clickText('.codex-import-selection-modal .ant-modal-footer button', '取消')
  await new Promise((resolve) => setTimeout(resolve, 300))
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await evaluate(`window.__codexImportProgress = []; window.__codexImportUnsubscribe = window.astraDesktop.onCodexImportProgress((event) => window.__codexImportProgress.push(event))`)
  await clickText('.codex-source-card button', '导入数据')
  await waitFor('document.querySelector(".codex-import-progress")?.textContent.includes("条对话")')
  const progressScreenshot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, 'codex-import-progress-1440.png'), Buffer.from(progressScreenshot.data, 'base64'))
  await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
  assert(await evaluate('Boolean(document.querySelector(".codex-import-progress"))'), 'Import finished before narrow progress could be inspected.')
  const mobileProgressScreenshot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, 'codex-import-progress-390.png'), Buffer.from(mobileProgressScreenshot.data, 'base64'))
  const mobileProgressLayout = await evaluate(`({ viewport: window.innerWidth, documentWidth: document.documentElement.scrollWidth })`)
  assert(mobileProgressLayout.documentWidth <= mobileProgressLayout.viewport, `Import progress caused horizontal overflow: ${JSON.stringify(mobileProgressLayout)}`)
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await waitFor('window.__codexImportProgress.some((event) => event.phase === "completed")', 60_000)
  await waitFor('!document.querySelector(".codex-import-progress")')
  const progressEvents = await evaluate('window.__codexImportProgress')
  const conversationEvents = progressEvents.filter((event) => event.phase === 'conversations')
  assert(conversationEvents.some((event) => event.phaseCurrent > 0 && event.phaseTotal === 801), 'Conversation progress did not advance through the fixture total.')
  assert(progressEvents.at(-1).phase === 'completed', 'The final progress event was not completion.')
  assert(progressEvents.every((event, index) => index === 0 || event.current >= progressEvents[index - 1].current), 'Overall import progress moved backwards.')
  await evaluate('window.__codexImportUnsubscribe()')
  const imported = await evaluate('window.astraDesktop.getSnapshot()')
  const selectedWorkspace = imported.workspaces.find((workspace) => workspace.name === 'sample-app')
  assert.equal(selectedWorkspace.path, await realpath(selectedSource))
  assert.equal(selectedWorkspace.codexWorkspaceMode, 'local')
  assert.equal(imported.conversations.filter((conversation) => conversation.workspaceId === selectedWorkspace.id).length, 800)
  const importedSearch = await evaluate('window.astraDesktop.searchConversations("其他会话", true)')
  assert.deepEqual(importedSearch.map((item) => item.conversationId), ['codex:other-1'])
  await assert.rejects(lstat(path.join(userData, 'workspaces', 'codex')), { code: 'ENOENT' })
  await clickText('.import-header button[aria-label="返回聊天"]', '')
  await evaluate('window.astraDesktop.selectConversation("codex:selected-0")')
  await sendSelectedMessage(evaluate, "接续普通项目")
  await waitFor('document.body.innerText.includes("已完成测试任务。")')
  const localTurn = JSON.parse((await readFile(turnLog, 'utf8')).trim())
  assert.equal(localTurn.cwd, await realpath(selectedSource))
  assert.equal(errors.length, 0, JSON.stringify(errors))
  await writeFile(path.join(evidence, 'codex-import-worktree-result.json'), `${JSON.stringify({ layout, mobileSelectedLayout, mobileProgressLayout, progress: { events: progressEvents.length, conversationUpdates: conversationEvents.length, final: progressEvents.at(-1) }, errors, screenshots: ['codex-import-worktree-1440.png', 'codex-import-selection-1440.png', 'codex-import-selected-1440.png', 'codex-import-selected-390.png', 'codex-import-worktree-390.png', 'codex-import-progress-1440.png', 'codex-import-progress-390.png'] }, null, 2)}\n`)
  console.log(JSON.stringify({ ok: true, layout, progressEvents: progressEvents.length }))
} finally {
  if (socket) socket.close()
  if (child.exitCode === null && child.signalCode === null) {
    const exited = once(child, 'exit', { signal: AbortSignal.timeout(5_000) })
    child.kill('SIGTERM')
    await exited.catch(() => child.kill('SIGKILL'))
  }
  await rm(temporary, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 })
}
