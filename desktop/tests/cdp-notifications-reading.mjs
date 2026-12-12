import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { deflateSync } from 'node:zlib'
import electron from 'electron'

function pngChunk(type, data) {
  const name = Buffer.from(type)
  const length = Buffer.alloc(4)
  length.writeUInt32BE(data.length)
  const checksum = Buffer.alloc(4)
  checksum.writeUInt32BE(crc32(Buffer.concat([name, data])))
  return Buffer.concat([length, name, data, checksum])
}

function crc32(buffer) {
  let crc = 0xffffffff
  for (const byte of buffer) {
    crc ^= byte
    for (let bit = 0; bit < 8; bit += 1) crc = (crc >>> 1) ^ (crc & 1 ? 0xedb88320 : 0)
  }
  return (crc ^ 0xffffffff) >>> 0
}

function releaseStatusPng() {
  const width = 320
  const height = 180
  const raw = Buffer.alloc((width * 3 + 1) * height)
  for (let y = 0; y < height; y += 1) {
    const row = y * (width * 3 + 1)
    raw[row] = 0
    for (let x = 0; x < width; x += 1) {
      const panel = x >= 20 && x < 300 && y >= 20 && y < 160
      const success = x >= 36 && x < 64 && y >= 40 && y < 140
      const accent = x >= 82 && x < 210 && y >= 46 && y < 58
      const line = x >= 82 && x < 270 && ((y >= 78 && y < 86) || (y >= 102 && y < 110) || (y >= 126 && y < 134))
      const color = success ? [78, 128, 97] : accent ? [199, 100, 66] : line ? [149, 155, 149] : panel ? [255, 255, 255] : [239, 241, 238]
      const offset = row + 1 + x * 3
      raw[offset] = color[0]
      raw[offset + 1] = color[1]
      raw[offset + 2] = color[2]
    }
  }
  const header = Buffer.alloc(13)
  header.writeUInt32BE(width, 0)
  header.writeUInt32BE(height, 4)
  header[8] = 8
  header[9] = 2
  return Buffer.concat([
    Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]),
    pngChunk('IHDR', header),
    pngChunk('IDAT', deflateSync(raw)),
    pngChunk('IEND', Buffer.alloc(0)),
  ])
}

const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await realpath(await mkdtemp(path.join(os.tmpdir(), 'astra-notifications-reading-')))
if (process.env.QA_DEBUG) console.log(`Acceptance data: ${temporary}`)
const userData = path.join(temporary, 'user-data')
const stateRoot = path.join(temporary, 'astra-state')
const workspace = path.join(temporary, 'workspace')
await mkdir(workspace)
const git = (...args) => execFileSync('git', ['-C', workspace, ...args], { stdio: 'ignore' })
git('init')
await writeFile(path.join(workspace, 'task.txt'), 'before task\n')
git('add', 'task.txt')
git('-c', 'user.name=Acceptance', '-c', 'user.email=acceptance@example.com', 'commit', '-m', 'Initial workspace')
const gitBin = path.join(temporary, 'bin')
const gitLog = path.join(temporary, 'git.log')
const turnLog = path.join(temporary, 'turns.jsonl')
const realGit = execFileSync('which', ['git'], { encoding: 'utf8' }).trim()
await mkdir(gitBin)
await writeFile(gitLog, '')
await writeFile(path.join(gitBin, 'git'), '#!/bin/sh\nprintf "%s\\n" "$*" >> "$ASTRA_QA_GIT_LOG"\nexec "$ASTRA_QA_REAL_GIT" "$@"\n', { mode: 0o700 })
const evidence = path.join(root, 'test-evidence')
const conversationRoot = path.join(userData, 'conversations', 'astra')
const attachmentRoot = path.join(userData, 'attachments')
await mkdir(conversationRoot, { recursive: true })
await mkdir(attachmentRoot, { recursive: true })
await mkdir(evidence, { recursive: true })

const now = '2026-11-28T10:00:00.000Z'
const steps = ['读取项目配置', '搜索发布脚本', '检查依赖版本', '运行类型检查', '核对文件改动'].map((title, index) => ({
  id: `step-${index}`,
  kind: index === 1 ? 'search' : index === 2 ? 'read' : index === 3 ? 'command' : index === 4 ? 'edit' : 'read',
  title,
  detail: `src/release/check-${index}.ts`,
  status: 'completed',
  startedAt: now,
  completedAt: now,
  durationMs: 120 + index,
}))
const history = Array.from({ length: 8 }, (_, index) => [
  { id: `history-user-${index}`, role: 'user', text: `第 ${index + 1} 轮发布检查`, createdAt: now, status: 'completed', tools: [] },
  { id: `history-assistant-${index}`, role: 'assistant', text: `第 ${index + 1} 轮检查已记录，包含完整的上下文与结果。`, createdAt: now, status: 'completed', tools: [] },
]).flat()
const messages = [
  ...history,
  {
    id: 'image-message', role: 'user', text: '发布状态截图', createdAt: now, status: 'completed', tools: [],
    attachments: [{ id: 'image', name: 'release-status.png', mimeType: 'image/png', size: 95, path: path.join(attachmentRoot, 'release.png'), kind: 'image', url: 'astra-attachment://image/release.png' }],
  },
  {
    id: 'rich-response', role: 'assistant', createdAt: now, status: 'completed', tools: [], steps,
    text: '发布检查已完成。\n\n```ts\nconst releaseReady = checks.every((check) => check.passed)\n```\n\n```diff\ndiff --git a/src/release.ts b/src/release.ts\n--- a/src/release.ts\n+++ b/src/release.ts\n@@ -1,3 +1,3 @@\n-const ready = false\n+const ready = true\n export { ready }\n```',
  },
]
const origin = { id: 'reading-origin', workspaceId: 'workspace', title: '发布检查与智能通知', model: 'test-model', messages: [], createdAt: now, updatedAt: now, source: 'astra', sourcePath: path.join(conversationRoot, 'reading-origin.json') }
const target = { id: 'collaboration-target', workspaceId: 'workspace', title: '协作目标任务', model: 'test-model', messages: [], createdAt: now, updatedAt: now, source: 'astra', sourcePath: path.join(conversationRoot, 'collaboration-target.json') }
const damaged = { ...target, id: 'damaged', title: '需要恢复的记录', sourcePath: path.join(conversationRoot, 'damaged.json') }
const archiveNeedle = 'archivedreplyneedle'
const memoryNeedle = 'localmemoryneedle'
const archived = { ...target, id: 'fixture-archive', title: 'Local archive', archivedAt: now, sourcePath: path.join(conversationRoot, 'fixture-archive.json') }
await writeFile(archived.sourcePath, JSON.stringify({
  version: 1, source: 'astra', id: archived.id, title: archived.title, model: archived.model,
  createdAt: now, updatedAt: now,
  messages: [{ id: 'archive-reply', role: 'assistant', text: archiveNeedle, createdAt: now, status: 'completed', tools: [] }],
}))
const unreadable = '{"messages":['
await writeFile(damaged.sourcePath, unreadable)
await writeFile(origin.sourcePath, JSON.stringify({ version: 1, source: 'astra', id: origin.id, title: origin.title, model: origin.model, createdAt: now, updatedAt: now, messages }))
await writeFile(target.sourcePath, JSON.stringify({ version: 1, source: 'astra', id: target.id, title: target.title, model: target.model, createdAt: now, updatedAt: now, messages: [{ id: 'target-ready', role: 'assistant', text: '协作目标已就绪。', createdAt: now, status: 'completed', tools: [] }] }))
await writeFile(path.join(attachmentRoot, 'release.png'), releaseStatusPng())
await writeFile(path.join(userData, 'workspace.json'), JSON.stringify({
  workspaces: [{ id: 'workspace', path: workspace, name: 'Astra acceptance', available: true }],
  conversations: [origin, target, damaged, archived],
  collaborationTasks: [], subagents: [], codexImport: null, fileAccessGuideCompleted: true,
  restrictWorkspaces: false, deletedConversationIds: [],
  settings: {
    model: 'test-model', permissionMode: 'prompt', themePreset: 'terracotta', themeMode: 'light',
    notificationsEnabled: true, notificationDoNotDisturb: true,
    activeWorkspaceId: 'workspace', activeConversationId: damaged.id,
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
  env: {
    ...process.env,
    PATH: [gitBin, process.env.PATH].join(path.delimiter),
    ASTRA_QA_GIT_LOG: gitLog,
    ASTRA_QA_TURN_LOG: turnLog,
    ASTRA_QA_REAL_GIT: realGit,
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-notifications-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: stateRoot,
    CODEX_HOME: path.join(temporary, 'codex'),
  },
  stdio: ['ignore', 'pipe', 'pipe'],
})
let processOutput = ''
child.stdout.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-16_000) })
child.stderr.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-16_000) })

let socket
try {
  let page
  for (let attempt = 0; attempt < 150 && !page; attempt += 1) {
    try {
      const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      page = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
    } catch {
      // Electron may still be starting.
    }
    if (!page) await new Promise((resolve) => setTimeout(resolve, 200))
  }
  assert(page, `Astra Desktop did not start.\n${processOutput}`)
  socket = new WebSocket(page.webSocketDebuggerUrl)
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true })
    socket.addEventListener('error', reject, { once: true })
  })
  let nextId = 1
  const pending = new Map()
  const errors = []
  let notificationMenuCaptured = false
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
      if (await evaluate(expression)) return
      await new Promise((resolve) => setTimeout(resolve, 150))
    }
    throw new Error(`Timed out waiting for ${expression}\n${processOutput}`)
  }
  const screenshot = async (name, width = 1440, height = 900) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await new Promise((resolve) => setTimeout(resolve, 250))
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
  }
  const key = async (value, code, keyCode) => {
    await send('Input.dispatchKeyEvent', { type: 'keyDown', key: value, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode })
    await send('Input.dispatchKeyEvent', { type: 'keyUp', key: value, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode })
  }
  const sendPrompt = async (text) => {
    await evaluate(`(() => {
      const input = document.querySelector('.composer-input');
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set.call(input, ${JSON.stringify(text)});
      input.dispatchEvent(new Event('input', { bubbles: true }));
      document.querySelector('.composer-send').click();
    })()`)
  }
  const waitForNotification = async (kind) => {
    await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.notifications.items.some((item) => item.kind === ${JSON.stringify(kind)}))`)
    return evaluate(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.notifications.items.find((item) => item.kind === ${JSON.stringify(kind)}))`)
  }
  const openNotification = async (item) => {
    await evaluate(`(() => {
      const scroller = document.querySelector('.chat-scroll');
      scroller.scrollTop = 0;
      scroller.dispatchEvent(new Event('scroll'));
      document.querySelector('.header-notification-badge button').click();
    })()`)
    await waitFor('Boolean(document.querySelector(".notification-menu-overlay .notification-menu-item"))')
    if (!notificationMenuCaptured) {
      notificationMenuCaptured = true
      await screenshot('notifications-reading-menu-1440')
    }
    await evaluate('document.querySelector(".notification-menu-overlay .notification-menu-item").closest("li").click()')
    await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.activeConversationId === ${JSON.stringify(item.conversationId)} && !snapshot.notifications.items.some((entry) => entry.id === ${JSON.stringify(item.id)}))`)
    const selector = item.approvalId ? `#approval-${item.approvalId}` : `#message-${item.messageId}`
    await waitFor(`(() => {
      const element = document.querySelector(${JSON.stringify(selector)});
      if (!element) return false;
      const rect = element.getBoundingClientRect();
      return rect.top < innerHeight && rect.bottom > 0;
    })()`)
  }

  await send('Runtime.enable')
  await send('Page.enable')
  await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)')
  if (process.env.QA_DEBUG_INITIAL) {
    await new Promise((resolve) => setTimeout(resolve, 1_000))
    console.log(JSON.stringify(await evaluate(`(async () => ({ body: document.body.innerText, snapshot: await window.astraDesktop.getSnapshot() }))()`), null, 2))
  }
  await waitFor('document.body.innerText.includes("会话记录无法读取")')
  assert.equal(await readFile(damaged.sourcePath, 'utf8'), unreadable)
  await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(target.id)})`)
  await waitFor('document.body.innerText.includes("协作目标已就绪")')
  await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(damaged.id)})`)
  await waitFor('document.body.innerText.includes("会话记录无法读取")')
  assert.equal(await readFile(damaged.sourcePath, 'utf8'), unreadable)
  await writeFile(damaged.sourcePath, JSON.stringify({
    version: 1, source: 'astra', id: damaged.id, title: damaged.title, model: damaged.model,
    createdAt: now, updatedAt: now,
    messages: [{ id: 'repaired', role: 'assistant', text: '记录已从备份恢复。', createdAt: now, status: 'completed', tools: [] }],
  }))
  await evaluate(`[...document.querySelectorAll('button')].find((button) => button.textContent === '重试读取').click()`)
  await waitFor('document.body.innerText.includes("记录已从备份恢复") && !document.body.innerText.includes("会话记录无法读取")')
  await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(origin.id)})`)
  await waitFor('Boolean(document.querySelector("#message-rich-response"))')
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })

  assert.equal(await evaluate('document.querySelector(".run-steps-header").getAttribute("aria-expanded")'), 'false')
  await evaluate('document.querySelector(".run-steps-header").click()')
  await waitFor('Boolean(document.querySelector(".run-tool-group-header"))')
  assert.equal(await evaluate('document.querySelector(".run-tool-group-header").getAttribute("aria-expanded")'), 'false')
  await evaluate('document.querySelector(".run-tool-group-header").click()')
  assert.equal(await evaluate('document.querySelectorAll(".run-tool-group-body .run-step").length'), 5)
  await screenshot('notifications-reading-tools-1440')
  await evaluate('document.querySelector(".run-tool-group-header").click(); document.querySelector(".run-steps-header").click()')

  assert.equal(await evaluate('document.querySelectorAll(".code-block").length'), 2)
  assert.equal(await evaluate('document.querySelectorAll(".diff-addition").length'), 1)
  assert.equal(await evaluate('document.querySelectorAll(".diff-deletion").length'), 1)
  await evaluate(`document.querySelector('.code-block.is-diff button[aria-label="复制代码"]').click()`)
  await waitFor(`Boolean(document.querySelector('.code-block.is-diff button[aria-label="代码已复制"]'))`)
  await evaluate('document.querySelector(".code-block.is-diff").scrollIntoView({ block: "center" })')
  await screenshot('notifications-reading-diff-1440')

  await waitFor('document.querySelector(".message-image-preview img").naturalWidth > 0')
  await evaluate('document.querySelector(".message-image-preview img").click()')
  await waitFor('Boolean(document.querySelector(".ant-image-preview-mask:not(.ant-image-preview-mask-hidden)"))')
  await waitFor('document.querySelector(".ant-image-preview-img")?.naturalWidth > 0')
  await new Promise((resolve) => setTimeout(resolve, 400))
  await screenshot('notifications-reading-lightbox-1440')
  await key('Escape', 'Escape', 27)
  await waitFor('!document.querySelector(".ant-image-preview")')

  await evaluate(`(() => {
    const scroller = document.querySelector('.chat-scroll');
    scroller.scrollTop = 0;
    scroller.dispatchEvent(new Event('scroll'));
  })()`)
  await waitFor('Boolean(document.querySelector(".jump-to-latest"))')
  await screenshot('notifications-reading-jump-1440')
  await evaluate('document.querySelector(".jump-to-latest").click()')
  await waitFor('(() => { const element = document.querySelector(".chat-scroll"); return element.scrollHeight - element.scrollTop - element.clientHeight <= 80 })()')
  await screenshot('notifications-reading-390', 390, 844)
  assert.equal(await evaluate('document.body.scrollWidth'), 390)
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })

  await evaluate('document.querySelector(\'button[aria-label="设置"]\').click()')
  await waitFor('Boolean(document.querySelector(".ant-drawer-open .notification-settings"))')
  assert.equal(await evaluate('document.querySelector(\'button[aria-label="免打扰"]\').getAttribute("aria-checked")'), 'true')
  await evaluate('document.querySelector(\'button[aria-label="免打扰"]\').click()')
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.notificationDoNotDisturb === false)')
  await waitFor('document.querySelector(\'button[aria-label="免打扰"]\').getAttribute("aria-checked") === "false"')
  if (process.env.QA_DEBUG) console.log('After disabling do not disturb:', await evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings)'))
  await evaluate('document.querySelector(\'button[aria-label="免打扰"]\').click()')
  if (process.env.QA_DEBUG) {
    await new Promise((resolve) => setTimeout(resolve, 500))
    console.log('After second do not disturb click:', await evaluate(`(async () => ({ settings: await window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings), body: document.body.innerText.slice(-1500), switch: document.querySelector('button[aria-label="免打扰"]')?.outerHTML }))()`))
  }
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.notificationDoNotDisturb === true)')
  await screenshot('notifications-reading-settings-1440')
  await evaluate('window.astraDesktop.updateSettings({ themeMode: "dark" })')
  await waitFor('document.documentElement.dataset.themeMode === "dark"')
  await screenshot('notifications-reading-settings-dark-1440')
  await key('Escape', 'Escape', 27)
  await waitFor('!document.querySelector(".ant-drawer-open")')
  await evaluate('document.querySelector(".code-block.is-diff").scrollIntoView({ block: "center" })')
  await screenshot('notifications-reading-dark-1440')
  await evaluate('window.astraDesktop.updateSettings({ themeMode: "light" })')
  await waitFor('document.documentElement.dataset.themeMode === "light"')

  const notificationKinds = []
  await sendPrompt('普通完成任务')
  const completed = await waitForNotification('completed')
  notificationKinds.push(completed.kind)
  await openNotification(completed)

  await sendPrompt('触发失败任务')
  const failed = await waitForNotification('failed')
  notificationKinds.push(failed.kind)
  await openNotification(failed)

  await sendPrompt('需要审批任务')
  const approval = await waitForNotification('approval')
  notificationKinds.push(approval.kind)
  await openNotification(approval)
  const taskFile = path.join(workspace, 'task.txt')
  const userNote = path.join(workspace, 'user-note.txt')
  await writeFile(taskFile, 'task changes\n')
  await writeFile(userNote, 'notes written during the task\n')

  const gitBeforeCompletion = await readFile(gitLog, 'utf8')
  await evaluate(`(() => {
    const button = [...document.querySelectorAll('.approval-actions button')].find((item) => item.textContent.includes('仅允许本次'));
    button.click();
  })()`)
  const approved = await waitForNotification('completed')
  await openNotification(approved)
  await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => !snapshot.runningConversationIds.includes(${JSON.stringify(origin.id)}))`)
  const finished = await evaluate(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.conversations.find((item) => item.id === ${JSON.stringify(origin.id)}))`)
  const lastMessage = finished.messages.at(-1)
  assert.equal(lastMessage.steps.filter((step) => step.status === 'completed' && step.kind === 'command').length, 2)
  assert.ok(lastMessage.changes.files.some((file) => file.path === 'user-note.txt'))
  assert.ok(finished.checkpoints.every((checkpoint) => checkpoint.kind !== 'step_completed' && !checkpoint.workspaceTree))
  const completionGit = (await readFile(gitLog, 'utf8')).slice(gitBeforeCompletion.length).trim().split('\n')
  assert.equal(completionGit.filter((line) => line.endsWith(' write-tree')).length, 1)
  assert.ok(completionGit.every((line) => !line.includes(' update-ref ')))
  await evaluate(`document.querySelector('#message-${lastMessage.id} .change-summary-actions button').click()`)
  await waitFor('document.querySelector(".change-review-diff")?.textContent.includes("notes written during the task")')
  assert.equal(await evaluate(`document.querySelectorAll('#message-${lastMessage.id} .change-summary-actions button').length`), 1)
  await key('Escape', 'Escape', 27)
  const checkpoint = finished.checkpoints.find((item) => item.kind === 'turn_started')
  assert.ok(checkpoint)
  assert.match(await evaluate(`window.astraDesktop.resumeTaskCheckpoint(${JSON.stringify(origin.id)}, ${JSON.stringify(checkpoint.id)}, { restoreFiles: true }).catch((error) => error.message)`), /恢复.*文件|文件.*恢复/)
  assert.ok(await evaluate('typeof window.astraDesktop.undoConversationChanges === "undefined" && typeof window.astraDesktop.restoreConversationCheckpoint === "undefined"'))
  assert.equal(await readFile(taskFile, 'utf8'), 'task changes\n')
  assert.equal(await readFile(userNote, 'utf8'), 'notes written during the task\n')

  await evaluate(`window.astraDesktop.dispatchConversationInstruction(${JSON.stringify(origin.id)}, ${JSON.stringify(target.id)}, '协作回归并返回结果')`)
  const collaboration = await waitForNotification('collaboration')
  notificationKinds.push(collaboration.kind)
  assert.equal(await evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.notifications.unreadCount)'), 1)
  await openNotification(collaboration)

  await evaluate('window.astraDesktop.updateSettings({ notificationsEnabled: false })')
  await sendPrompt('关闭通知后完成任务')
  await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => {
    const conversation = snapshot.conversations.find((item) => item.id === ${JSON.stringify(origin.id)});
    return !snapshot.runningConversationIds.includes(${JSON.stringify(origin.id)}) && conversation.messages.at(-1)?.status === 'completed';
  })`)
  assert.equal(await evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.notifications.unreadCount)'), 0)
  await evaluate('window.astraDesktop.updateSettings({ notificationsEnabled: true })')
  const branch = await evaluate(`window.astraDesktop.branchFromTaskCheckpoint(${JSON.stringify(origin.id)}, ${JSON.stringify(checkpoint.id)})`)
  assert.notEqual(branch.id, origin.id)
  assert.equal(branch.messages.at(-1)?.id, checkpoint.messageId)
  assert.equal(branch.messages.at(-1)?.tools.length, 0)
  assert.equal(await readFile(userNote, 'utf8'), 'notes written during the task\n')
  await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(origin.id)})`)
  const gitBeforeManual = await readFile(gitLog, 'utf8')
  const manual = await evaluate(`window.astraDesktop.createTaskCheckpoint(${JSON.stringify(origin.id)}, '手动验证')`)
  assert.equal(await readFile(gitLog, 'utf8'), gitBeforeManual)
  assert.equal(manual.kind, 'manual')
  assert.ok(manual.messageSnapshotPath)
  assert.equal(manual.workspaceTree, undefined)
  const continued = await evaluate(`window.astraDesktop.resumeTaskCheckpoint(${JSON.stringify(origin.id)}, ${JSON.stringify(manual.id)})`)
  assert.equal(continued.id, origin.id)
  await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => {
    const chat = snapshot.conversations.find((item) => item.id === ${JSON.stringify(origin.id)})
    return !snapshot.runningConversationIds.includes(chat.id)
      && chat.checkpoints.some((item) => item.id === ${JSON.stringify(manual.id)} && item.resumedAt)
      && chat.messages.length > ${manual.messageCount} && chat.messages.at(-1)?.status === 'completed'
  })`)
  assert.equal(await readFile(userNote, 'utf8'), 'notes written during the task\n')
  await screenshot('notifications-reading-final-1440')

  const sourceId = JSON.stringify(archived.id)
  const search = (query) => evaluate(`window.astraDesktop.searchConversations(${JSON.stringify(query)}, false)`)
  assert.deepEqual((await search(archiveNeedle)).map((item) => item.conversationId), [archived.id])
  await evaluate(`window.astraDesktop.createWorkspaceMemory('workspace', 'decision', ${JSON.stringify(memoryNeedle)})`)
  const lastTurnInput = async () => JSON.parse((await readFile(turnLog, 'utf8')).trim().split('\n').at(-1))
  const waitForCompletedTurn = (id) => waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => {
    const conversation = snapshot.conversations.find((item) => item.id === ${JSON.stringify(id)});
    return !snapshot.runningConversationIds.includes(conversation.id)
      && conversation.messages.at(-1)?.role === 'assistant' && conversation.messages.at(-1)?.status === 'completed';
  })`)

  const plain = await evaluate('window.astraDesktop.newConversation()')
  await sendPrompt('2 + 2 等于多少？')
  await waitForCompletedTurn(plain.id)
  assert.deepEqual(await lastTurnInput(), [{ type: 'text', text: '2 + 2 等于多少？' }])

  const quoted = await evaluate(`window.astraDesktop.referenceConversations([${sourceId}])`)
  await sendPrompt('请依据我引用的会话回答')
  await waitForCompletedTurn(quoted.id)
  const referenceInput = await lastTurnInput()
  assert.equal(referenceInput.length, 1)
  assert.match(referenceInput[0].text, /<referenced_conversations>/)
  assert.ok(referenceInput[0].text.includes(archiveNeedle))
  assert.ok(referenceInput[0].text.includes('请依据我引用的会话回答'))
  assert.ok(!referenceInput[0].text.includes(memoryNeedle))

  await evaluate(`window.astraDesktop.updateConversationMetadata([${sourceId}], { title: 'renamedprojectionneedle', archivedAt: null })`)
  assert.deepEqual((await search('renamedprojectionneedle')).map((item) => [item.conversationId, item.archived]), [[archived.id, false]])
  await evaluate(`window.astraDesktop.deleteConversations([${sourceId}])`)
  assert.deepEqual(await search(archiveNeedle), [])

  const large = await evaluate('window.astraDesktop.newConversation()')
  await sendPrompt('需要审批的大文件验证')
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.approvals.length === 1)')
  await writeFile(path.join(workspace, 'large.txt'), `${'x'.repeat(512)}\n`.repeat(22_000))
  await evaluate(`window.astraDesktop.getSnapshot().then((snapshot) => window.astraDesktop.respondApproval(snapshot.approvals[0].id, 'allow_once'))`)
  await waitForCompletedTurn(large.id)
  const largeChanges = await evaluate(`window.astraDesktop.getSnapshot().then((snapshot) =>
    snapshot.conversations.find((item) => item.id === ${JSON.stringify(large.id)}).messages.at(-1).changes)`)
  assert.equal(largeChanges.fileCount, 1)
  assert.equal(largeChanges.additions, 22_000)
  assert.equal(largeChanges.files[0].path, 'large.txt')
  assert.equal(largeChanges.patchPath, '')
  await waitFor('document.querySelector(".change-summary-warning")?.textContent.includes("请在工作区查看文件改动")')
  assert.ok(await evaluate('document.querySelector(".change-summary-actions button")?.disabled'))
  assert.deepEqual(notificationKinds, ['completed', 'failed', 'approval', 'collaboration'])
  assert.equal(errors.length, 0, JSON.stringify(errors))
  const result = {
    notificationKinds,
    corruptSnapshotRecovery: true,
    readOnlyWorkspaceDiff: true,
    oversizedDiffSummary: true,
    defaultTurnOnlyUsesCurrentInput: true,
    explicitReferenceReachesStdio: true,
    searchProjectionUpdatedAfterSaveAndDelete: true,
    branchFromCheckpoint: true,
    continuedFromManualCheckpoint: true,
    manualCheckpointGitCalls: 0,
    completionTreeCaptures: 1,
    approvalAfterToolTimeline: true,
    doNotDisturbPersisted: true,
    disabledNotifications: true,
    directMessageNavigation: true,
    toolGrouping: true,
    codeCopy: true,
    diffHighlighting: true,
    imageLightbox: true,
    jumpToLatest: true,
    narrowViewportOverflow: false,
    screenshots: ['notifications-reading-tools-1440.png', 'notifications-reading-diff-1440.png', 'notifications-reading-lightbox-1440.png', 'notifications-reading-390.png'],
    errors,
  }
  await writeFile(path.join(evidence, 'notifications-reading-result.json'), `${JSON.stringify(result, null, 2)}\n`)
  console.log(JSON.stringify(result, null, 2))
} finally {
  socket?.close()
  if (child.exitCode === null) {
    const exited = once(child, 'exit')
    child.kill('SIGTERM')
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))])
    if (child.exitCode === null) child.kill('SIGKILL')
  }
  if (!process.env.QA_KEEP) await rm(temporary, { recursive: true, force: true })
}
