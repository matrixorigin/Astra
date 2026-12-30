import { mkdir, readFile, writeFile } from 'node:fs/promises'

const repo = process.env.QA_REPO
if (!repo) throw new Error('QA_REPO is required.')
const evidence = process.env.QA_EVIDENCE
if (!evidence) throw new Error('QA_EVIDENCE is required.')
await mkdir(evidence, { recursive: true })
const port = process.env.CDP_PORT || '9340'
const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
const target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
if (!target) throw new Error('Astra Electron renderer not found.')
const socket = new WebSocket(target.webSocketDebuggerUrl)
await new Promise((resolve, reject) => {
  socket.addEventListener('open', resolve, { once: true })
  socket.addEventListener('error', reject, { once: true })
})
let nextId = 1
const pending = new Map()
const errors = []
const contexts = []
socket.addEventListener('message', (event) => {
  const frame = JSON.parse(String(event.data))
  if (frame.method === 'Runtime.executionContextCreated') contexts.push(frame.params.context)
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
async function evaluate(expression, contextId) {
  const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true, ...(contextId ? { contextId } : {}) })
  if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
  return result.result.value
}
async function waitFor(expression, timeout = 180_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 300))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}
function assert(value, message) {
  if (!value) throw new Error(message)
}
async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(`${evidence}/${name}.png`, Buffer.from(result.data, 'base64'))
}
async function clickButton(selector, label) {
  await evaluate(`(() => {
    const button = [...document.querySelectorAll(${JSON.stringify(selector)})]
      .find((candidate) => candidate.textContent.replace(/\\s+/g, '') === ${JSON.stringify(label).replace(/\s+/g, '')} && candidate.getBoundingClientRect().width > 0);
    if (!button) throw new Error('Button not found: ' + ${JSON.stringify(label)});
    button.click();
  })()`)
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
async function closeDrawer() {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await waitFor('!document.querySelector(".ant-drawer-open")')
}

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
await evaluate(`(() => {
  const close = [...document.querySelectorAll('.ant-modal-close')].find((item) => item.getBoundingClientRect().width > 0);
  close?.click();
})()`)
await waitFor('![...document.querySelectorAll(".ant-modal")].some((item) => item.getBoundingClientRect().width > 0)')
const apiContext = contexts.find((context) => context.isDefault)?.id
if (process.env.INSPECT_ONLY) {
  const current = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
  const active = current.conversations.find((item) => item.id === current.settings.activeConversationId)
  console.log(JSON.stringify({ active, running: current.runningConversationIds, errors }, null, 2))
  socket.close()
  process.exit(0)
}
const initial = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
assert(initial.auth.signedIn, 'Astra is not signed in.')
await evaluate(`document.querySelector('[aria-label="返回聊天"]')?.click()`)
const workspace = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(repo)})`, apiContext)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`, apiContext)
await evaluate('window.astraDesktop.updateSettings({ permissionMode: "bypass" })', apiContext)
const conversation = await evaluate('window.astraDesktop.newConversation()', apiContext)
await waitFor('document.querySelector(".header-subtitle")?.textContent.includes("repo")')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
const prompt = '请使用 shell 工具精确完成以下文件操作，不要执行 git add 或 git commit，不要修改其他文件：把 alpha.txt 内容改为 task alpha；把 beta.txt 内容改为 task beta；把 gamma.txt 内容改为 task gamma；删除 epsilon.txt；新增 new-one.txt 内容为 new one；新增 new-two.txt 内容为 new two。每个文件都只保留一行。preexisting.txt、delta.txt、zeta.txt 必须保持原样。完成后只回复“文件操作完成”。'
await setDraft(prompt)
await evaluate(`(() => { const button = document.querySelector('.composer-send'); if (!button) throw new Error('Send button not found.'); button.click(); })()`)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const item = value.conversations.find((entry) => entry.id === ${JSON.stringify(conversation.id)});
  return Boolean(item?.messages.some((message) => message.changes)) && !value.runningConversationIds.includes(${JSON.stringify(conversation.id)});
})`, 300_000)
const snapshot = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
const active = snapshot.conversations.find((item) => item.id === conversation.id)
const changes = active.messages.find((message) => message.changes)?.changes
assert(changes, 'No change set was attached to the completed message.')
assert(changes.fileCount === 6, `Expected 6 changed files, got ${changes.fileCount}.`)
assert(changes.additions === 5 && changes.deletions === 4, `Unexpected line stats: +${changes.additions} -${changes.deletions}.`)
assert(changes.files.some((file) => file.path === 'new-one.txt' && file.status === 'added'), 'New file is missing.')
assert(changes.files.some((file) => file.path === 'epsilon.txt' && file.status === 'deleted'), 'Deleted file is missing.')
assert(!changes.files.some((file) => file.path === 'preexisting.txt'), 'Preexisting edit was incorrectly attributed to the task.')
await waitFor('Boolean(document.querySelector(".change-summary-card"))')
assert(await evaluate('document.querySelectorAll(".change-summary-file").length') === 3, 'The default file list should show three files.')
assert(await evaluate('document.querySelector(".change-summary-more").textContent.includes("再显示 3 个文件")'), 'The expand label is incorrect.')
await screenshot('change-summary-1440', 1440, 900)
await clickButton('.change-summary-more', '再显示 3 个文件')
await waitFor('document.querySelectorAll(".change-summary-file").length === 6')
await screenshot('change-summary-expanded-1440', 1440, 900)
await clickButton('.change-summary-actions button', '审阅')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .change-review-diff"))')
const diff = await evaluate('document.querySelector(".change-review-diff").textContent')
assert(diff.includes('new-one.txt') && diff.includes('task alpha') && diff.includes('deleted file mode'), 'The review drawer is missing expected Diff content.')
await screenshot('change-review-1440', 1440, 900)
await closeDrawer()

assert(await evaluate('typeof window.astraDesktop.undoConversationChanges === "undefined" && typeof window.astraDesktop.restoreConversationCheckpoint === "undefined"'), 'The preload bridge exposed a task file mutation action.')
assert(await evaluate('document.querySelectorAll(".change-summary-actions button").length') === 1, 'The changes card should only show the review action.')
assert(await readFile(`${repo}/alpha.txt`, 'utf8') === 'task alpha\n', 'Review changed the task output.')
assert(await readFile(`${repo}/preexisting.txt`, 'utf8') === 'keep before task\npreexisting user edit\n', 'Review changed a preexisting user edit.')
await screenshot('change-summary-390', 390, 844)
const narrow = await evaluate('({ body: document.body.scrollWidth, viewport: window.innerWidth, list: document.querySelector(".message-list").getBoundingClientRect().toJSON() })')
assert(narrow.body <= narrow.viewport, `Narrow layout overflows horizontally: ${JSON.stringify(narrow)}.`)
const result = { signedIn: initial.auth.signedIn, version: initial.astraVersion, files: changes.fileCount, additions: changes.additions, deletions: changes.deletions, narrow, errors }
await writeFile(`${evidence}/result.json`, `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}.`)
socket.close()
