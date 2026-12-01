import { mkdir, writeFile } from 'node:fs/promises'
import { openAppNavigation } from './cdp-navigation.mjs'

const repo = process.env.QA_REPO
const evidence = process.env.QA_EVIDENCE
if (!repo || !evidence) throw new Error('QA_REPO and QA_EVIDENCE are required.')
await mkdir(evidence, { recursive: true })
const port = process.env.CDP_PORT || '9350'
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

await send('Runtime.enable')
await send('Page.enable')
await send('Page.bringToFront')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
await waitFor('window.astraDesktop.getSnapshot().then((value) => value.auth.signedIn)', 120_000)
const apiContext = contexts.find((context) => context.isDefault)?.id
const initial = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
assert(initial.auth.signedIn, 'Astra is not signed in.')
const globalWorkspace = initial.workspaces.find((workspace) => workspace.path !== repo)
assert(globalWorkspace, 'A separate global workspace is required for scope verification.')
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(globalWorkspace.id)})`, apiContext)
if (process.env.INSPECT_ONLY) {
  const capability = await evaluate('window.astraDesktop.getCapabilityCenter()', apiContext)
  console.log(JSON.stringify({ skills: capability.skills.length, skillNames: capability.skills.map((skill) => skill.id), activation: capability.resourceActivation, mcpServers: capability.mcpServers, plugins: capability.importedPlugins, automations: capability.importedAutomations, errors: capability.skillError || capability.resourceError || capability.mcpError }, null, 2))
  socket.close()
  process.exit(0)
}
await waitFor(`window.astraDesktop.getCapabilityCenter().then((value) => value.skills.length >= 55 && value.resourceActivation?.skills.activated === 54)`, 120_000)
let capability = await evaluate('window.astraDesktop.getCapabilityCenter()', apiContext)
assert(capability.skills.some((skill) => skill.id === 'qa-imported-skill'), 'Imported skill is not visible to Astra CLI.')
assert(capability.skills.some((skill) => skill.id === 'qa-skill-53'), 'Skill pagination dropped the last imported skill.')
assert(capability.mcpServers.some((server) => server.name === 'qa-mcp' && server.enabled && !server.configurationRequired), 'Portable MCP server was not activated.')
assert(capability.importedPlugins.length === 2, 'Plugin inventory is incomplete.')
assert(capability.importedAutomations.length === 1, 'Automation inventory is incomplete.')
assert(capability.resourceActivation.mcpServers.activated === 1, 'MCP activation count is incorrect.')
assert(!capability.skills.some((skill) => skill.id === 'qa-workspace-skill'), 'Workspace skill leaked into the global workspace.')

await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await openAppNavigation(evaluate, waitFor, '能力中心')
await waitFor('Boolean(document.querySelector(".capability-view"))')
await waitFor('document.querySelectorAll(".capability-summary strong")[1]?.textContent.includes("55")')
await screenshot('imported-capability-1440', 1440, 900)
await clickButton('.ant-tabs-tab', 'Skills')
await waitFor('document.body.textContent.includes("qa-skill-01")')
await screenshot('imported-skills-1440', 1440, 900)
await clickButton('.ant-tabs-tab', '插件')
await waitFor('document.body.textContent.includes("内置能力覆盖") && document.body.textContent.includes("无法迁移")')
await screenshot('imported-plugins-1440', 1440, 900)
await clickButton('.ant-tabs-tab', '自动化')
await waitFor('document.body.textContent.includes("Weekly QA")')
await screenshot('imported-automations-1440', 1440, 900)
await screenshot('imported-capability-390', 390, 844)
const narrow = await evaluate('({ body: document.body.scrollWidth, viewport: window.innerWidth })')
assert(narrow.body <= narrow.viewport, `Narrow layout overflows horizontally: ${JSON.stringify(narrow)}.`)
await evaluate('document.querySelector(\'[aria-label="返回聊天"]\').click()')
await waitFor('Boolean(document.querySelector(".composer-input"))')

const workspace = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(repo)})`, apiContext)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`, apiContext)
await waitFor('window.astraDesktop.getCapabilityCenter().then((value) => value.skills.some((skill) => skill.id === "qa-workspace-skill"))')
await evaluate('window.astraDesktop.updateSettings({ permissionMode: "bypass" })', apiContext)
const conversation = await evaluate('window.astraDesktop.newConversation()', apiContext)
await waitFor('document.querySelector(".header-subtitle")?.textContent.includes("repo")')
await setDraft('请使用 qa-imported-skill 技能回答 imported skill passphrase；使用 qa-workspace-skill 技能回答 workspace skill passphrase；然后调用 qa-mcp 的 qa_ping 工具，并原样返回工具结果。')
await evaluate('document.querySelector(".composer-send").click()')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => {
  const item = value.conversations.find((entry) => entry.id === ${JSON.stringify(conversation.id)});
  const answer = item?.messages.filter((message) => message.role === 'assistant' && message.status === 'completed').map((message) => message.text).join('\\n') || '';
  return answer.includes('IMPORTED_SKILL_OK') && answer.includes('WORKSPACE_SKILL_OK') && answer.includes('QA_MCP_OK') && !value.runningConversationIds.includes(${JSON.stringify(conversation.id)});
})`, 300_000)
await screenshot('imported-skill-mcp-chat-1440', 1440, 900)
capability = await evaluate('window.astraDesktop.getCapabilityCenter()', apiContext)
const result = {
  signedIn: initial.auth.signedIn,
  version: initial.astraVersion,
  skills: capability.skills.length,
  activatedSkills: capability.resourceActivation.skills.activated,
  mcpServers: capability.mcpServers.length,
  activatedMcpServers: capability.resourceActivation.mcpServers.activated,
  plugins: capability.importedPlugins.length,
  automations: capability.importedAutomations.length,
  narrow,
  errors,
}
await writeFile(`${evidence}/result.json`, `${JSON.stringify(result, null, 2)}\n`)
console.log(JSON.stringify(result, null, 2))
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}.`)
socket.close()
