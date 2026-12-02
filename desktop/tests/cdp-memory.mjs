import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { openAppNavigation } from './cdp-navigation.mjs'

const port = process.env.CDP_PORT || '9334'
const currentWorkspace = process.env.TEST_WORKSPACE
const otherWorkspace = process.env.TEST_WORKSPACE_OTHER
const turnLog = process.env.ASTRA_FAKE_TURN_LOG
if (!currentWorkspace || !otherWorkspace || !turnLog) throw new Error('TEST_WORKSPACE, TEST_WORKSPACE_OTHER and ASTRA_FAKE_TURN_LOG are required.')
await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })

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
const checks = []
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
async function waitFor(expression, timeout = 30_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  throw new Error(`Timed out waiting for ${expression}\n${await evaluate('document.body.innerText')}`)
}
function check(name, value) {
  if (!value) throw new Error(`Check failed: ${name}`)
  checks.push(name)
}
async function clickText(selector, text) {
  await evaluate(`(() => {
    const element = [...document.querySelectorAll(${JSON.stringify(selector)})]
      .filter((item) => item.getBoundingClientRect().width > 0)
      .find((item) => item.textContent.includes(${JSON.stringify(text)}));
    if (!element) throw new Error('Element not found: ' + ${JSON.stringify(selector)} + ' / ' + ${JSON.stringify(text)});
    element.click();
  })()`)
}
async function click(selector) {
  await evaluate(`(() => {
    const element = document.querySelector(${JSON.stringify(selector)});
    if (!element) throw new Error('Element not found: ' + ${JSON.stringify(selector)});
    element.click();
  })()`)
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
async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 300))
  check(`${name} has no root overflow`, await evaluate('document.body.scrollWidth <= window.innerWidth'))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}
async function escape() {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
}
async function sendThroughApi(text) {
  await evaluate(`window.astraDesktop.sendMessage(${JSON.stringify(text)})`)
  await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.runningConversationIds.length === 0)')
}

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: 'reduce' }] })
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
await waitFor('window.astraDesktop.getSnapshot().then((snapshot) => Boolean(snapshot.astraVersion && snapshot.auth.signedIn))')
if (await evaluate('Boolean(document.querySelector(".memory-view"))')) await click('button[aria-label="返回聊天"]')
const current = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(currentWorkspace)})`)
const other = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(otherWorkspace)})`)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(current.id)})`)
await evaluate('window.astraDesktop.newConversation()')
await sendThroughApi('请记住：本项目验证方式使用 pnpm test。旧会话同时确定使用 SQLite FTS 检索工作区记忆。')

await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(other.id)})`)
await evaluate('window.astraDesktop.newConversation()')
await sendThroughApi('其他工作区专属关键词：跨域引用测试。')
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(current.id)})`)
await evaluate('window.astraDesktop.newConversation()')
await waitFor('Boolean(document.querySelector(".welcome-layout"))')

await openAppNavigation(evaluate, waitFor, '记忆中心')
await waitFor('Boolean(document.querySelector(".memory-view"))')
await screenshot('memory-empty-1440')
await clickText('.ant-tabs-tab', '待确认')
await waitFor('document.querySelector(".memory-view")?.textContent.includes("请记住：本项目验证方式")')
await click('button[aria-label^="确认记忆"]')
await waitFor('window.astraDesktop.listWorkspaceMemories().then((items) => items.some((item) => item.status === "confirmed" && item.content.includes("pnpm test")))')
await clickText('.ant-tabs-tab', '长期记忆')
await clickText('button', '新增记忆')
await setValue('.ant-modal textarea', '默认保留现有模型路由和会话兼容性。')
await click('.ant-modal-footer .ant-btn-primary')
await waitFor('document.querySelector(".memory-view")?.textContent.includes("默认保留现有模型路由")')
await new Promise((resolve) => setTimeout(resolve, 3_500))
await screenshot('memory-center-1440')

await clickText('button', '清空')
await waitFor('document.querySelector(".ant-modal-confirm")?.textContent.includes("全部清空") || document.body.textContent.includes("将删除")')
await click('.ant-modal-confirm .ant-btn-default')
await waitFor('!document.querySelector(".ant-modal-confirm") || document.querySelector(".ant-modal-confirm").className.includes("ant-zoom-leave")')
await screenshot('memory-center-390', 390, 844)

await click('button[aria-label="返回聊天"]')
await waitFor('Boolean(document.querySelector(".welcome-layout"))')
await waitFor('document.querySelector(".workspace-briefing")?.textContent.includes("默认保留现有模型路由")')
await screenshot('workspace-briefing-1440')

await evaluate(`document.querySelector('button[aria-label="引用旧对话"]')?.focus()`)
await evaluate(`document.querySelector('button[aria-label="引用旧对话"]')?.focus()`)
await click('button[aria-label="引用旧对话"]')
await waitFor('Boolean(document.querySelector(".reference-modal"))')
await setValue('.reference-controls input', 'SQLite')
await waitFor('document.querySelector(".reference-results")?.textContent.includes("旧会话同时确定使用 SQLite FTS")')
check('current scope excludes the other workspace', !await evaluate('document.querySelector(".reference-results").textContent.includes("跨域引用测试")'))
await screenshot('conversation-reference-1440')
await setValue('.reference-controls input', '跨域引用')
await waitFor('document.querySelector(".reference-results")?.textContent.includes("没有匹配的对话")')
await clickText('.ant-segmented-item', '全部工作区')
await waitFor('document.querySelector(".reference-results")?.textContent.includes("其他工作区专属关键词")')
await click('.reference-result-select')
await clickText('.ant-modal-footer button', '引用并新建会话')
await waitFor('Boolean(document.querySelector(".reference-context-bar"))')
const referenced = await evaluate('window.astraDesktop.getSnapshot().then((snapshot) => snapshot.conversations.find((item) => item.id === snapshot.settings.activeConversationId))')
check('reference points to the selected cross-workspace source', referenced.references?.[0]?.workspaceId === other.id)
check('reference stores a summary and source timestamp', Boolean(referenced.references?.[0]?.summary && referenced.references?.[0]?.sourceUpdatedAt))

await sendThroughApi('请继续完成新任务。')
await sendThroughApi('第二条消息不重复注入。')
const turns = (await readFile(turnLog, 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
const firstReferencedTurn = turns.at(-2).text
const secondTurn = turns.at(-1).text
check('workspace briefing stays local', !firstReferencedTurn.includes('<workspace_briefing>'))
check('confirmed memory stays local', !firstReferencedTurn.includes('默认保留现有模型路由和会话兼容性。'))
check('project briefing stays local', !firstReferencedTurn.includes('<project_knowledge>'))
check('first turn contains the selected reference summary', firstReferencedTurn.includes('<referenced_conversations>') && firstReferencedTurn.includes(referenced.references[0].summary))
check('first turn does not use full-history continuation', !firstReferencedTurn.includes('<conversation_history>'))
check('second turn stays plain', secondTurn === '第二条消息不重复注入。')

await click('button[aria-label="引用旧对话"]')
await waitFor('Boolean(document.querySelector(".reference-modal"))')
await screenshot('conversation-reference-390', 390, 844)
await send('Page.bringToFront')
await escape()
await waitFor('!document.querySelector(".reference-modal") || document.querySelector(".reference-modal").className.includes("ant-zoom-leave")')
check('modal closes with Escape', await evaluate('!document.querySelector(".reference-modal") || document.querySelector(".reference-modal").className.includes("ant-zoom-leave")'))
check('no renderer errors', errors.length === 0)

const result = { checks, turnCount: turns.length, errors }
await writeFile(new URL('../test-evidence/memory-result.json', import.meta.url), `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
socket.close()
