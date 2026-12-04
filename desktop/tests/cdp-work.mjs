import assert from 'node:assert/strict'
import { mkdir, writeFile } from 'node:fs/promises'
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
  await writeFile(`${evidence}/${name}.png`, Buffer.from(result.data, 'base64'))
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
    const button = [...${root}.querySelectorAll('button')].find((item) => item.textContent.replace(/\\s+/g, '').includes(${JSON.stringify(label).replace(/\s+/g, '')}) && item.getBoundingClientRect().width > 0);
    if (!button) throw new Error('Button not found: ' + ${JSON.stringify(label)});
    button.click();
  })()`)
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
await waitFor('Boolean(document.querySelector(\'[aria-label="打开应用功能"]\'))', 15_000, 'App navigation button')
await openAppNavigation(evaluate, waitFor, '目标与任务')
await waitFor('Boolean(document.querySelector(".work-view"))')
await waitFor('document.querySelector(".work-empty")?.textContent.includes("还没有持久目标")')
await screenshot('work-empty-1440')

await clickButton('新建目标')
await waitFor('Boolean(document.querySelector(".work-creator-modal"))')
await setValue('[aria-label="Work 目标"]', '完成登录改造并通过回归')
await setValue('[aria-label="验收条件 1"]', '所有测试通过')
await clickButton('添加条件', 'document.querySelector(".work-creator-modal")')
await setValue('[aria-label="验收条件 2"]', '完成 390px 窄屏验收')
await screenshot('work-creator-1440')
await clickButton('创建并启动', 'document.querySelector(".work-creator-modal")')
await waitFor('Boolean(document.querySelector(".work-detail"))', 30_000, 'Work detail created')
await waitFor('document.querySelector(".work-detail")?.textContent.includes("完成登录改造并通过回归")')
await waitFor('document.querySelector(".work-detail")?.textContent.includes("verification_required")', 30_000, 'initial Work observation')
await waitFor('document.querySelectorAll(".work-timeline .ant-timeline-item").length === 2')
if (!(await evaluate('document.querySelector(".work-detail").textContent.includes("0/2")'))) {
  throw new Error('Initial criteria progress was not rendered.')
}
await screenshot('work-created-1440')

await setValue('[aria-label="继续 Work 的说明"]', '补充回归测试并完成验收')
await clickButton('继续 Work')
await waitFor('document.querySelector(".work-detail")?.textContent.includes("ready_for_review")', 30_000, 'Work ready for review')
await waitFor('document.querySelector(".work-detail")?.textContent.includes("2/2")')
await waitFor('document.querySelectorAll(".work-timeline .ant-timeline-item").length === 2')
await screenshot('work-ready-1440')

await evaluate('window.astraDesktop.updateSettings({ themePreset: "ocean", themeMode: "dark" })')
await waitFor('document.documentElement.dataset.themeMode === "dark"', 10_000, 'dark theme')
await screenshot('work-ready-dark-1440')

await screenshot('work-ready-390', 390, 844)
const overflow = await evaluate('document.body.scrollWidth - window.innerWidth')
if (overflow > 1) throw new Error(`Unexpected narrow horizontal overflow: ${overflow}`)
const touchHeights = await evaluate(`[...document.querySelectorAll('.work-detail button, .work-view .header-actions button')]
  .filter((item) => item.getBoundingClientRect().width > 0)
  .map((item) => item.getBoundingClientRect().height)`)
if (touchHeights.some((height) => height < 32)) throw new Error(`Narrow touch target below 32px: ${JSON.stringify(touchHeights)}`)

await evaluate('window.astraDesktop.updateSettings({ themePreset: "terracotta", themeMode: "light" })')
await screenshot('work-ready-light-1440')
const result = await evaluate('window.astraDesktop.getSnapshot()')
const work = result.works?.find((item) => item.id === 'work-test-1')
assert(work, 'Work record missing from snapshot.')
assert.equal(work.status, 'ready_for_review')
assert.equal(work.tasks.length, 2)
if (errors.length) throw new Error(`Renderer errors: ${JSON.stringify(errors)}`)

await writeFile(`${evidence}/work-result.json`, `${JSON.stringify({
  workspace: workspace.path,
  workId: work.id,
  status: work.status,
  taskCount: work.tasks.length,
  criteria: `${work.satisfiedCriteria}/${work.totalCriteria}`,
  narrowOverflow: overflow,
  minimumTouchHeight: Math.min(...touchHeights),
  runtimeErrors: errors,
}, null, 2)}\n`)
socket.close()
