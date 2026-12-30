import { mkdir, writeFile } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import { openAppNavigation } from './cdp-navigation.mjs'

const worktreePath = fileURLToPath(new URL('../', import.meta.url))
const [target] = await fetch('http://127.0.0.1:9222/json/list').then((response) => response.json())
if (!target?.webSocketDebuggerUrl) throw new Error('Astra Electron renderer not found.')

const socket = new WebSocket(target.webSocketDebuggerUrl)
await new Promise((resolve, reject) => {
  socket.addEventListener('open', resolve, { once: true })
  socket.addEventListener('error', reject, { once: true })
})

let nextId = 1
const pending = new Map()
const contexts = []
const runtimeErrors = []
socket.addEventListener('message', (event) => {
  const frame = JSON.parse(String(event.data))
  if (frame.method === 'Runtime.executionContextCreated') contexts.push(frame.params.context)
  if (frame.id && pending.has(frame.id)) {
    const { resolve, reject } = pending.get(frame.id)
    pending.delete(frame.id)
    frame.error ? reject(new Error(JSON.stringify(frame.error))) : resolve(frame.result)
  }
  if (frame.method === 'Runtime.exceptionThrown') runtimeErrors.push(frame.params)
  if (frame.method === 'Runtime.consoleAPICalled' && frame.params.type === 'error') runtimeErrors.push(frame.params)
})

function send(method, params = {}) {
  const id = nextId++
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
}

async function evaluate(expression, contextId) {
  const result = await send('Runtime.evaluate', {
    expression,
    returnByValue: true,
    awaitPromise: true,
    ...(contextId ? { contextId } : {}),
  })
  if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
  return result.result.value
}

async function waitFor(expression, timeout = 45_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}

async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 300))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

await send('Runtime.enable')
await send('Page.enable')
await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const contextId = contexts.find((context) => context.isDefault)?.id
const initialSnapshot = await evaluate('window.astraDesktop.getSnapshot()', contextId)
let workspace = initialSnapshot.workspaces.find((item) => item.path === worktreePath)
if (!workspace) workspace = await evaluate(`window.astraDesktop.addWorkspace(${JSON.stringify(worktreePath)})`, contextId)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(workspace.id)})`, contextId)

await evaluate(`window.astraDesktop.saveMcpServer(${JSON.stringify({
  name: 'secure-demo',
  scope: 'project',
  config: JSON.stringify({ type: 'streamable_http', url: 'https://example.invalid/mcp', auth_token: 'visual-secret' }),
  enabled: true,
})})`, contextId)
await openAppNavigation(evaluate, waitFor, '能力中心')
await waitFor('Boolean(document.querySelector(".capability-view"))')
await waitFor('document.querySelector(".capability-panel .ant-table-tbody")?.textContent.includes("secure-demo")')

await screenshot('capability-1440-mcp', 1440, 900)
const capability = await evaluate('window.astraDesktop.getCapabilityCenter()', contextId)
if (capability.mcpServers.some((server) => JSON.stringify(server).includes('visual-secret'))) {
  throw new Error('MCP capability data leaked the credential to the renderer.')
}
if (!capability.mcpServers.some((server) => server.name === 'secure-demo' && server.credentialsConfigured)) {
  throw new Error('The secure demo MCP is not represented as a configured connection.')
}

await evaluate(`(() => {
  const button = [...document.querySelectorAll('.capability-panel .ant-btn')]
    .find((item) => item.textContent.includes('工具/测试'))
  button.click()
})()`)
await waitFor('Boolean(document.querySelector(".capability-tool-list")) || document.querySelector(".capability-panel .ant-table-tbody")?.textContent.includes("连接失败")')
await waitFor('!document.querySelector(".capability-panel .ant-btn-loading") && !document.querySelector(".capability-panel .ant-switch-loading")')
await screenshot('capability-1440-test-result', 1440, 900)

await evaluate(`(() => {
  const row = [...document.querySelectorAll('.capability-panel tr')].find((item) => item.textContent.includes('secure-demo'))
  const control = row.querySelector('.ant-switch')
  control.click()
})()`)
await waitFor(`(() => window.astraDesktop.getCapabilityCenter().then((state) =>
  state.mcpServers.some((server) => server.name === 'secure-demo' && !server.enabled)
))()`)
await waitFor('!document.querySelector(".capability-panel .ant-btn-loading") && !document.querySelector(".capability-panel .ant-switch-loading")')
await evaluate(`(() => {
  const row = [...document.querySelectorAll('.capability-panel tr')].find((item) => item.textContent.includes('secure-demo'))
  const control = row.querySelector('.ant-switch')
  control.click()
})()`)
await waitFor(`(() => window.astraDesktop.getCapabilityCenter().then((state) =>
  state.mcpServers.some((server) => server.name === 'secure-demo' && server.enabled)
))()`)
await waitFor('!document.querySelector(".capability-panel .ant-btn-loading") && !document.querySelector(".capability-panel .ant-switch-loading")')

await evaluate(`(() => {
  const row = [...document.querySelectorAll('.capability-panel tr')].find((item) => item.textContent.includes('secure-demo'))
  const button = [...row.querySelectorAll('.ant-btn')].find((item) => item.getAttribute('aria-label')?.includes('编辑 secure-demo'))
  button.click()
})()`)
await waitFor('Boolean(document.querySelector(".capability-drawer-footer"))')
if (!String(await evaluate('document.querySelector(".capability-editor textarea").value')).includes('__ASTRA_SECRET__')) {
  throw new Error('The edit drawer did not show a credential placeholder.')
}
await screenshot('capability-1440-editor', 1440, 900)
await evaluate('document.querySelector(".capability-drawer-footer .ant-btn").click()')
await waitFor('!document.querySelector(".capability-drawer-footer")')
await new Promise((resolve) => setTimeout(resolve, 400))

await evaluate(`(() => {
  const tab = [...document.querySelectorAll('[role="tab"]')].find((item) => item.textContent.includes('权限与日志'))
  tab.click()
})()`)
await waitFor('Boolean(document.querySelector(".capability-permission"))')
const desktopText = await evaluate('document.body.innerText')
if (desktopText.includes('visual-secret')) throw new Error('The visible UI leaked the credential.')
if (!desktopText.includes('测试并读取工具')) throw new Error('The operation log did not include the MCP test.')
await screenshot('capability-1440-logs', 1440, 900)

await screenshot('capability-390-logs', 390, 844)
if (await evaluate('document.body.scrollWidth > window.innerWidth + 1')) {
  throw new Error(`Unexpected mobile horizontal overflow: ${await evaluate('document.body.scrollWidth')} > ${await evaluate('window.innerWidth')}`)
}
if (runtimeErrors.length) throw new Error(`Renderer errors: ${JSON.stringify(runtimeErrors)}`)

await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
await writeFile(new URL('../test-evidence/capability-result.json', import.meta.url), `${JSON.stringify({
  workspace: workspace.path,
  mcpServerCount: capability.mcpServers.length,
  secureCredentialLeaked: false,
  drawerUsesPlaceholder: true,
  mobileOverflow: await evaluate('document.body.scrollWidth - window.innerWidth'),
  runtimeErrors,
}, null, 2)}\n`)
socket.close()
