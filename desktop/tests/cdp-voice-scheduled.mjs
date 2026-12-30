import assert from 'node:assert/strict'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { openAppNavigation } from './cdp-navigation.mjs'

const repo = process.env.QA_REPO
const evidence = process.env.QA_EVIDENCE
const port = process.env.CDP_PORT || '9368'
assert(repo, 'QA_REPO is required.')
assert(evidence, 'QA_EVIDENCE is required.')
await mkdir(evidence, { recursive: true })

const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
const target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
assert(target, 'Astra Electron renderer not found.')
const socket = new WebSocket(target.webSocketDebuggerUrl)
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
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  throw new Error(`Timed out waiting for ${label}`)
}
async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
}
async function setValue(selector, value) {
  await evaluate(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!input) throw new Error('Input not found: ' + ${JSON.stringify(selector)});
    const prototype = input.tagName === 'TEXTAREA' ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
    Object.getOwnPropertyDescriptor(prototype, 'value').set.call(input, ${JSON.stringify(value)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
}
async function clickButton(label, root = 'document') {
  await evaluate(`(() => {
    const normalized = ${JSON.stringify(label.replace(/\s+/g, ''))};
    const button = [...${root}.querySelectorAll('button')].find((item) => item.getBoundingClientRect().width > 0 && item.textContent.replace(/\\s+/g, '').includes(normalized));
    if (!button) throw new Error('Button not found: ' + ${JSON.stringify(label)});
    button.click();
  })()`)
}
async function clickScheduledApproval(label) {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    const visible = await evaluate('Boolean([...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes("定时任务需要审批")))')
    if (!visible) return
    await clickButton(label)
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
  throw new Error(`Scheduled approval did not close after clicking ${label}`)
}
async function selectOption(selector, label) {
  await evaluate('document.body.click()')
  await new Promise((resolve) => setTimeout(resolve, 100))
  await evaluate(`(() => {
    const control = document.querySelector(${JSON.stringify(selector)});
    const root = control?.closest('.ant-select') || control;
    const target = root?.querySelector('.ant-select-content') || root;
    target?.dispatchEvent(new MouseEvent('mousedown', { bubbles: true, button: 0 }));
  })()`)
  await waitFor(`[...document.querySelectorAll('.ant-select-item-option')].some((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes(${JSON.stringify(label)}))`, 10_000, `Select option ${label}`)
  await evaluate(`(() => {
    const option = [...document.querySelectorAll('.ant-select-item-option')].find((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes(${JSON.stringify(label)}));
    if (!option) throw new Error('Select option disappeared: ' + ${JSON.stringify(label)});
    option.click();
  })()`)
  await waitFor(`document.querySelector(${JSON.stringify(selector)})?.getAttribute('aria-expanded') === 'false'`, 10_000, `Select ${label} closed`)
}

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', 30_000, 'desktop shell')
await evaluate(`(() => {
  const later = [...document.querySelectorAll('button')].find((button) => button.textContent.trim() === '稍后设置');
  later?.click();
  const close = [...document.querySelectorAll('.ant-modal-close')].find((item) => item.getBoundingClientRect().width > 0);
  close?.click();
})()`)
await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => !snapshot.fileAccess.showGuide)', 15_000, 'file access guide dismissed')
await send('Page.reload', { ignoreCache: true })
await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)', 30_000, 'desktop shell reloaded')
await waitFor('![...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0)', 15_000, 'onboarding modal closed')

const initial = await evaluate('window.astraDesktop.getSnapshot()')
let workspace = initial.workspaces.find((item) => item.path === repo)
if (!workspace) workspace = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(repo)})`)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`)
await evaluate('window.astraDesktop.newConversation()')
await waitFor('Boolean(document.querySelector(".composer-input"))')
await evaluate('window.astraDesktop.cancelVoiceInput()')
console.log('Voice state after cancel:', await evaluate('window.astraDesktop.getVoiceInputState()'))
await waitFor('window.astraDesktop.getVoiceInputState().then((state) => state.status === "idle")', 15_000, 'voice reset')

await setValue('.composer-input', '语音前缀')
await evaluate('document.querySelector(\'[aria-label="开始语音输入"]\').click()')
await waitFor('window.astraDesktop.getVoiceInputState().then((state) => state.status === "recording")', 15_000, 'voice recording')
await screenshot('voice-recording-1440')
await evaluate('document.querySelector(\'[aria-label="停止语音输入"]\').click()')
await waitFor('document.querySelector(".composer-input").value.includes("这是一段用于验证桌面语音输入功能")', 15_000, 'voice transcript inserted')
await waitFor('window.astraDesktop.getVoiceInputState().then((state) => state.status === "idle")', 15_000, 'voice idle')
const voiceDraft = await evaluate('document.querySelector(".composer-input").value')
assert(voiceDraft.startsWith('语音前缀'))
assert(voiceDraft.includes('Astra Desktop'))
await screenshot('voice-transcript-1440')

await openAppNavigation(evaluate, waitFor, '定时任务')
await waitFor('Boolean(document.querySelector(".scheduled-tasks-center"))')
await screenshot('scheduled-empty-1440')
await clickButton('新建任务')
await waitFor('Boolean(document.querySelector(".scheduled-editor-form"))')
await setValue('#scheduled-task-name', '每日项目检查')
await setValue('#scheduled-task-prompt', '检查当前项目状态，生成一份简洁的每日检查报告。不要修改文件。')
await selectOption('#scheduled-task-model', 'scheduled-model')
await waitFor('!document.querySelector("#scheduled-task-reasoning").disabled', 10_000, 'reasoning select enabled')
await selectOption('#scheduled-task-reasoning', 'high')
await selectOption('#scheduled-task-permission', 'plan')
await screenshot('scheduled-editor-1440')
await clickButton('创建任务', 'document.querySelector(".scheduled-editor-form").closest(".ant-modal")')
await waitFor('Boolean(document.querySelector(".scheduled-detail"))', 30_000, 'scheduled task detail')
await waitFor('document.querySelector(".scheduled-detail")?.textContent.includes("每日项目检查")')

let snapshot = await evaluate('window.astraDesktop.getSnapshot()')
const task = snapshot.scheduledTasks.find((item) => item.name === '每日项目检查')
assert(task, 'Scheduled task was not persisted.')
assert.equal(task.model, 'scheduled-model')
assert.equal(task.reasoningEffort, 'high')
assert.equal(task.permissionMode, 'plan')

await clickButton('立即运行')
await waitFor('Boolean(document.querySelector(".ant-modal") && [...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes("定时任务需要审批")))', 30_000, 'scheduled approval modal')
await screenshot('scheduled-approval-1440')
const alwaysVisible = await evaluate('Boolean([...document.querySelectorAll(".ant-modal button")].some((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes("始终允许")))')
assert.equal(alwaysVisible, false)
await clickScheduledApproval('仅允许本次')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.scheduledRuns.some((run) => run.taskId === ${JSON.stringify(task.id)} && run.status === "completed"))`, 60_000, 'approved scheduled run completed')

snapshot = await evaluate('window.astraDesktop.getSnapshot()')
const completedRun = snapshot.scheduledRuns.find((run) => run.taskId === task.id && run.status === 'completed')
assert(completedRun, 'Completed scheduled run missing.')
assert.equal(completedRun.approvalOutcome, 'allowed_once')
assert(completedRun.summary?.includes('已完成测试任务'))
const scheduledConversation = snapshot.conversations.find((item) => item.id === completedRun.conversationId)
assert(scheduledConversation, 'Scheduled conversation missing.')
assert.equal(scheduledConversation.scheduledTaskId, task.id)
assert.equal(scheduledConversation.scheduledRunId, completedRun.id)

await clickButton('编辑')
await waitFor('Boolean(document.querySelector(".scheduled-editor-form"))')
await selectOption('#scheduled-task-permission', 'prompt')
await clickButton('保存修改', 'document.querySelector(".scheduled-editor-form").closest(".ant-modal")')
await waitFor('!document.querySelector(".scheduled-editor-form")', 15_000, 'editor closed')
await clickButton('立即运行')
await waitFor('Boolean([...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0 && item.textContent.includes("定时任务需要审批")))', 30_000, 'second scheduled approval')
await clickScheduledApproval('拒绝')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.scheduledRuns.some((run) => run.taskId === ${JSON.stringify(task.id)} && run.id !== ${JSON.stringify(completedRun.id)} && run.status === "failed" && run.approvalOutcome === "denied"))`, 60_000, 'denied scheduled run failed')

snapshot = await evaluate('window.astraDesktop.getSnapshot()')
const deniedRun = snapshot.scheduledRuns.find((run) => run.taskId === task.id && run.status === 'failed' && run.approvalOutcome === 'denied')
assert(deniedRun, 'Denied scheduled run missing.')
const latestRunRow = await evaluate(`(() => {
  const row = [...document.querySelectorAll('.scheduled-run')].find((item) => item.textContent.includes(${JSON.stringify(deniedRun.id)}));
  return Boolean(row);
})()`)
assert(latestRunRow, 'Run history did not render the denied run.')
await screenshot('scheduled-history-1440')

const turnLogPath = process.env.ASTRA_FAKE_TURN_LOG
assert(turnLogPath, 'ASTRA_FAKE_TURN_LOG is required.')
const turns = (await readFile(turnLogPath, 'utf8')).trim().split('\n').filter(Boolean).map((line) => JSON.parse(line))
const scheduledTurns = turns.filter((turn) => turn.model?.startsWith('scheduled-model'))
assert.equal(scheduledTurns.length, 2)
for (const turn of scheduledTurns) {
  assert.equal(turn.model, 'scheduled-model(thinking:high)')
  assert.equal(turn.automationToken, '')
  assert.equal(turn.collaborationSocket, '')
  assert(!turn.developerInstructions.includes('<conversation_collaboration>'))
  assert.equal(turn.args.some((arg) => arg.startsWith('--add-dir=')), false)
}
assert.deepEqual(scheduledTurns.map((turn) => turn.permissionMode).sort(), ['plan', 'prompt'])

await evaluate('window.astraDesktop.updateSettings({ themePreset: "ocean", themeMode: "dark" })')
await waitFor('document.documentElement.dataset.themeMode === "dark"')
await screenshot('scheduled-history-dark-1440')
await screenshot('scheduled-history-390', 390, 844)
const overflow = await evaluate('document.body.scrollWidth - window.innerWidth')
if (overflow > 1) throw new Error(`Unexpected narrow horizontal overflow: ${overflow}`)
const touchHeights = await evaluate(`[...document.querySelectorAll('.scheduled-header button, .scheduled-detail button')]
  .filter((item) => item.getBoundingClientRect().width > 0)
  .map((item) => item.getBoundingClientRect().height)`)
if (touchHeights.some((height) => height < 32)) throw new Error(`Narrow touch target below 32px: ${JSON.stringify(touchHeights)}`)

await evaluate('window.astraDesktop.updateSettings({ themePreset: "terracotta", themeMode: "light" })')
await screenshot('scheduled-history-light-1440')
if (errors.length) throw new Error(`Renderer errors: ${JSON.stringify(errors)}`)

const result = {
  workspace: workspace.path,
  voiceTranscriptInserted: voiceDraft.includes('Astra Desktop'),
  taskId: task.id,
  completedRunId: completedRun.id,
  deniedRunId: deniedRun.id,
  scheduledTurnCount: scheduledTurns.length,
  permissionModes: scheduledTurns.map((turn) => turn.permissionMode),
  automationIsolated: scheduledTurns.every((turn) => !turn.automationToken && !turn.collaborationSocket && !turn.args.some((arg) => arg.startsWith('--add-dir='))),
  narrowOverflow: overflow,
  minimumTouchHeight: Math.min(...touchHeights),
  runtimeErrors: errors,
}
await writeFile(path.join(evidence, 'voice-scheduled-result.json'), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
