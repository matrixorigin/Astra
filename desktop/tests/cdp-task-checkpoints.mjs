import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { promisify } from 'node:util'

const execute = promisify(execFile)
const repo = process.env.QA_REPO
const evidence = process.env.QA_EVIDENCE
const port = process.env.CDP_PORT || '9357'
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
async function waitFor(expression, timeout = 240_000, label = expression) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 300))
  }
  throw new Error(`Timed out waiting for ${label}`)
}
async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 300))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(`${evidence}/${name}.png`, Buffer.from(result.data, 'base64'))
}
async function snapshot() {
  return evaluate('window.astraDesktop.getSnapshot()')
}
async function activeConversation() {
  const current = await snapshot()
  return current.conversations.find((item) => item.id === current.settings.activeConversationId)
}
async function setDraft(text) {
  await evaluate(`(() => {
    const input = document.querySelector('.composer-input');
    const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(text)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
  await waitFor('Boolean(document.querySelector(".composer-input").value)')
}
async function sendPrompt(text) {
  await setDraft(text)
  await evaluate(`(() => { const button = document.querySelector('.composer-send'); if (!button) throw new Error('Send button not found.'); button.click(); })()`)
}
async function waitForIdle(id) {
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.runningConversationIds.includes(${JSON.stringify(id)}))`, 300_000, `conversation ${id} idle`)
}
async function clickCheckpoint(checkpointId, label) {
  const cardSelector = `[data-checkpoint-id=${JSON.stringify(checkpointId)}]`
  if (!await evaluate(`Boolean(document.querySelector(${JSON.stringify(cardSelector)}))`)) {
    await evaluate(`[...document.querySelectorAll('button[aria-label="展开任务检查点"]')].forEach((button) => button.click())`)
    await waitFor(`Boolean(document.querySelector(${JSON.stringify(cardSelector)}))`, 10_000, 'historical checkpoint expanded')
  }
  await evaluate(`(() => {
    const card = document.querySelector(${JSON.stringify(cardSelector)});
    if (!card) throw new Error('Checkpoint card not found.');
    card.scrollIntoView({ block: 'center' });
    const button = [...card.querySelectorAll('button')].find((item) => item.textContent.replace(/\\s+/g, '') === ${JSON.stringify(label).replace(/\s+/g, '')});
    if (!button) throw new Error('Checkpoint action not found: ' + ${JSON.stringify(label)});
    button.click();
  })()`)
}
async function visibleConfirmButton(label) {
  await waitFor(`(() => {
    const button = [...document.querySelectorAll('.ant-popconfirm-buttons button')].find((item) => {
      const popover = item.closest('.ant-popover');
      return item.textContent.replace(/\\s+/g, '') === ${JSON.stringify(label).replace(/\s+/g, '')} && popover && !popover.classList.contains('ant-popover-hidden') && item.getBoundingClientRect().width > 0;
    });
    if (!button) return false;
    button.click();
    return true;
  })()`, 15_000, `visible ${label} confirmation`)
}
async function createWorkspace(path) {
  return evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(path)})`)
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
const initial = await snapshot()
assert(initial.auth.signedIn, 'Astra is not signed in.')
const workspace = await createWorkspace(repo)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`)
await evaluate('window.astraDesktop.updateSettings({ permissionMode: "bypass" })')
const conversation = await evaluate('window.astraDesktop.newConversation()')
await waitFor('document.querySelector(".header-subtitle")?.textContent.includes("repo")')
await screenshot('checkpoint-empty-1440')

await sendPrompt('请分两次调用 shell 工具，不要合并成一次：第一次执行 printf \'checkpoint one\\n\' > task.txt；第二次执行 pwd。不要修改其他文件，不要执行 git add 或 git commit。完成后只回复“第一阶段完成”。')
await waitForIdle(conversation.id)
let original = (await snapshot()).conversations.find((item) => item.id === conversation.id)
assert.equal(await readFile(`${repo}/task.txt`, 'utf8'), 'checkpoint one\n')
const firstCheckpoints = original.checkpoints || []
assert(firstCheckpoints.some((item) => item.kind === 'turn_started' && item.status === 'completed'), 'Missing completed turn-start checkpoint.')
assert(firstCheckpoints.some((item) => item.kind === 'step_completed' && item.status === 'completed'), 'Missing completed step checkpoint.')
assert(firstCheckpoints.some((item) => item.kind === 'turn_completed' && item.status === 'completed'), 'Missing turn-completed checkpoint.')
assert(firstCheckpoints.filter((item) => item.kind === 'step_completed').length >= 2, 'Expected separate checkpoints for both tool calls.')
assert(firstCheckpoints.every((item) => item.workspaceTree), 'Git checkpoints are missing workspace trees.')
assert(firstCheckpoints.every((item) => item.messageSnapshotPath), 'Checkpoints are missing frozen message snapshots.')
const retainedRef = `refs/astra-desktop/checkpoints/${conversation.id}/${firstCheckpoints[0].id}/worktree`
assert((await execute('git', ['-C', repo, 'show-ref', '--verify', retainedRef])).stdout.includes(firstCheckpoints[0].workspaceTree.worktreeTree), 'Checkpoint Git tree was not retained.')
await waitFor('Boolean(document.querySelector(".task-checkpoint-card"))')
await screenshot('checkpoint-completed-1440')

const beforeManual = firstCheckpoints.length
await evaluate(`(() => { const button = document.querySelector('button[aria-label="保存检查点"]'); if (!button) throw new Error('Manual checkpoint button not found.'); button.click(); })()`)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const item = value.conversations.find((entry) => entry.id === ${JSON.stringify(conversation.id)});
  return (item?.checkpoints?.length || 0) > ${beforeManual};
})`, 20_000, 'manual checkpoint saved')
original = (await snapshot()).conversations.find((item) => item.id === conversation.id)
const manual = original.checkpoints.find((item) => item.kind === 'manual')
assert(manual, 'Manual checkpoint metadata missing.')
await clickCheckpoint(manual.id, '继续')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.runningConversationIds.includes(${JSON.stringify(conversation.id)}))`, 60_000, 'in-place resume started')
await waitForIdle(conversation.id)
original = (await snapshot()).conversations.find((item) => item.id === conversation.id)
assert(original.checkpoints.find((item) => item.id === manual.id)?.resumedAt, 'In-place resume timestamp missing.')
assert.equal((await snapshot()).settings.activeConversationId, conversation.id, 'Latest checkpoint should resume in place.')
await screenshot('checkpoint-resumed-1440')

const branchPoint = firstCheckpoints.filter((item) => item.kind === 'step_completed').at(-1)
assert(branchPoint, 'No historical step checkpoint available for branching.')
await clickCheckpoint(branchPoint.id, '分支')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.settings.activeConversationId !== ${JSON.stringify(conversation.id)})`, 60_000, 'checkpoint branch selected')
let branch = await activeConversation()
assert(branch.parentId === conversation.id, 'Checkpoint branch parent is incorrect.')
assert(branch.messages.length <= branchPoint.messageCount, 'Checkpoint branch includes messages after the checkpoint.')
original = (await snapshot()).conversations.find((item) => item.id === conversation.id)
const liveTaskMessage = original.messages.find((item) => item.id === branchPoint.messageId)
const frozenTaskMessage = branch.messages.find((item) => item.id === branchPoint.messageId)
assert(liveTaskMessage && liveTaskMessage.tools.length >= 2, 'Source message did not accumulate later tools.')
assert(frozenTaskMessage && frozenTaskMessage.tools.length === 1, 'Historical branch did not use the frozen step message.')
assert.equal(original.checkpoints.find((item) => item.id === branchPoint.id)?.branchConversationId, branch.id, 'Branch linkage missing.')
await screenshot('checkpoint-branch-1440')

const busyConversation = await evaluate('window.astraDesktop.newConversation()')
await sendPrompt('请使用 shell 工具执行 sleep 120。不要修改任何文件，也不要执行其他命令。')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const item = value.conversations.find((entry) => entry.id === ${JSON.stringify(busyConversation.id)});
  return item?.messages.some((message) => message.tools.some((tool) => tool.status === 'running'));
})`, 120_000, 'parallel workspace task running')
const busyRestoreError = await evaluate(`window.astraDesktop.resumeTaskCheckpoint(${JSON.stringify(conversation.id)}, ${JSON.stringify(branchPoint.id)}, { restoreFiles: true, confirmRestore: true }).then(() => '').catch((error) => error.message)`)
assert(busyRestoreError.includes('工作区中还有任务正在运行'), `Concurrent workspace restore was not rejected: ${busyRestoreError}`)
await evaluate('window.astraDesktop.interrupt()')
await waitForIdle(busyConversation.id)

await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(conversation.id)})`)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.settings.activeConversationId === ${JSON.stringify(conversation.id)})`)
await writeFile(`${repo}/task.txt`, 'newer user change\n')
await clickCheckpoint(branchPoint.id, '恢复文件')
await visibleConfirmButton('取消')
assert.equal(await readFile(`${repo}/task.txt`, 'utf8'), 'newer user change\n', 'Cancelled restore changed the file.')
await screenshot('checkpoint-restore-cancelled-1440')
await clickCheckpoint(branchPoint.id, '恢复文件')
await visibleConfirmButton('恢复并继续')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.settings.activeConversationId !== ${JSON.stringify(conversation.id)} && value.runningConversationIds.includes(value.settings.activeConversationId))`, 90_000, 'restore and resume started')
assert.equal(await readFile(`${repo}/task.txt`, 'utf8'), 'checkpoint one\n', 'Confirmed restore did not recover checkpoint files.')
const restoredBranch = await activeConversation()
await waitForIdle(restoredBranch.id)
await screenshot('checkpoint-restored-1440')

await sendPrompt('请使用 shell 工具执行 sleep 120。不要修改任何文件，也不要执行其他命令。')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const item = value.conversations.find((entry) => entry.id === ${JSON.stringify(restoredBranch.id)});
  return item?.messages.some((message) => message.tools.some((tool) => tool.status === 'running'));
})`, 120_000, 'interruption tool running')
await evaluate('window.astraDesktop.interrupt()')
await waitForIdle(restoredBranch.id)
const interrupted = (await snapshot()).conversations.find((item) => item.id === restoredBranch.id)
assert(interrupted.checkpoints?.some((item) => item.kind === 'turn_started' && item.status === 'interrupted'), 'Interrupted checkpoint status missing.')
assert(interrupted.messages.some((item) => item.role === 'system' && item.status === 'interrupted'), 'Interrupted system message missing.')
await screenshot('checkpoint-interrupted-1440')

const plain = `${repo.slice(0, repo.lastIndexOf('/'))}/plain`
await mkdir(plain, { recursive: true })
const plainWorkspace = await createWorkspace(plain)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(plainWorkspace.id)})`)
const plainConversation = await evaluate('window.astraDesktop.newConversation()')
await sendPrompt('只回复“非 Git 工作区检查点完成”，不要使用工具。')
await waitForIdle(plainConversation.id)
const nonGit = (await snapshot()).conversations.find((item) => item.id === plainConversation.id)
assert(nonGit.checkpoints?.some((item) => item.unavailableReason?.includes('只保存对话状态')), 'Non-Git checkpoint fallback missing.')

await evaluate(`window.astraDesktop.selectConversation(${JSON.stringify(conversation.id)})`)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.settings.activeConversationId === ${JSON.stringify(conversation.id)})`)
await evaluate('window.astraDesktop.updateSettings({ themePreset: "forest", themeMode: "dark" })')
await waitFor('document.documentElement.dataset.theme === "forest" && document.documentElement.dataset.themeMode === "dark"')
await evaluate('document.querySelector(".task-checkpoint-card").scrollIntoView({ block: "start" })')
await screenshot('checkpoint-390-dark', 390, 844)
const narrow = await evaluate(`(() => {
  const card = document.querySelector('.task-checkpoint-card');
  const rect = card.getBoundingClientRect();
  const actions = [...card.querySelectorAll('.task-checkpoint-actions')].map((item) => item.getBoundingClientRect().toJSON());
  const buttons = [...card.querySelectorAll('.task-checkpoint-actions button')].map((item) => item.getBoundingClientRect().height);
  return { viewport: window.innerWidth, body: document.body.scrollWidth, root: document.documentElement.scrollWidth, card: rect.toJSON(), actions, buttons };
})()`)
assert.equal(narrow.viewport, 390)
assert(narrow.body <= 390 && narrow.root <= 390, `Narrow checkpoint layout overflows: ${JSON.stringify(narrow)}.`)
assert(narrow.card.left >= 0 && narrow.card.right <= 390, 'Checkpoint card is outside the viewport.')
assert(narrow.actions.every((rect) => rect.left >= narrow.card.left && rect.right <= narrow.card.right + 1), 'Checkpoint actions overflow their card.')
assert(narrow.buttons.every((height) => height >= 32), 'Narrow checkpoint touch targets are too small.')
const expand = await evaluate(`(() => {
  const button = document.querySelector('button[aria-label="展开任务检查点"]') || document.querySelector('button[aria-label="收起任务检查点"]');
  button.focus();
  return { expanded: button.getAttribute('aria-expanded'), focused: document.activeElement === button };
})()`)
assert(expand.focused, 'Checkpoint expand button did not receive keyboard focus.')
await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: ' ', code: 'Space', windowsVirtualKeyCode: 32, nativeVirtualKeyCode: 32, text: ' ' })
await send('Input.dispatchKeyEvent', { type: 'keyUp', key: ' ', code: 'Space', windowsVirtualKeyCode: 32, nativeVirtualKeyCode: 32 })
await waitFor(`document.querySelector('button[aria-label="展开任务检查点"], button[aria-label="收起任务检查点"]').getAttribute('aria-expanded') !== ${JSON.stringify(expand.expanded)}`, 10_000, 'keyboard checkpoint expansion')
await screenshot('checkpoint-390-expanded-dark', 390, 844)

assert.deepEqual(errors, [], `Renderer errors: ${JSON.stringify(errors)}.`)
const result = {
  signedIn: initial.auth.signedIn,
  version: initial.astraVersion,
  automaticKinds: [...new Set(firstCheckpoints.map((item) => item.kind))],
  firstCheckpointCount: firstCheckpoints.length,
  manualCheckpoint: manual.id,
  resumedInPlace: Boolean(original.checkpoints.find((item) => item.id === manual.id)?.resumedAt),
  branchId: branch.id,
  frozenBranchToolCount: frozenTaskMessage.tools.length,
  concurrentRestoreRejected: busyRestoreError,
  restoredBranchId: restoredBranch.id,
  interruptedStatus: interrupted.checkpoints.find((item) => item.kind === 'turn_started')?.status,
  nonGitFallback: nonGit.checkpoints[0]?.unavailableReason,
  narrow,
  errors,
}
await writeFile(`${evidence}/result.json`, `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
