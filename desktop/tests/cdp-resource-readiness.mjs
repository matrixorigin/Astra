import assert from 'node:assert/strict'
import http from 'node:http'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { openAppNavigation } from './cdp-navigation.mjs'

const profile = process.env.QA_PROFILE
const stateRoot = process.env.QA_STATE_ROOT
const evidence = process.env.QA_EVIDENCE
if (!profile || !stateRoot || !evidence) throw new Error('QA_PROFILE, QA_STATE_ROOT and QA_EVIDENCE are required.')
const port = process.env.CDP_PORT || '9354'
await mkdir(evidence, { recursive: true })

async function writeJson(filePath, value) {
  await mkdir(path.dirname(filePath), { recursive: true })
  await writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, 'utf8')
}

const snapshot = path.join(profile, 'imports', 'codex')
await mkdir(path.join(snapshot, 'skills'), { recursive: true })
await writeJson(path.join(snapshot, 'mcp-servers.json'), { servers: {} })
await writeJson(path.join(snapshot, 'plugin-config.json'), {
  plugins: { 'visual@market': { enabled: true }, 'secure@market': { enabled: true }, 'portable@market': { enabled: true } },
})
for (const [name, manifest] of [
  ['visual', { skills: './skills/', apps: './.app.json' }],
  ['secure', { mcpServers: './.mcp.json' }],
  ['portable', { skills: './skills/' }],
]) {
  const directory = path.join(snapshot, 'plugins', 'market', name, '1.0.0')
  await writeJson(path.join(directory, '.codex-plugin', 'plugin.json'), { name, version: '1.0.0', ...manifest })
  if (manifest.skills) {
    const skill = name === 'visual' ? 'visualize' : 'review'
    await mkdir(path.join(directory, 'skills', skill), { recursive: true })
    await writeFile(path.join(directory, 'skills', skill, 'SKILL.md'), `name: ${skill}\n`, 'utf8')
  }
  if (manifest.mcpServers) {
    await writeJson(path.join(directory, '.mcp.json'), { mcpServers: { secureServer: { command: '/usr/bin/secure', env: { TOKEN: '<redacted>' } } } })
  }
}

let tokenBody = ''
const provider = http.createServer(async (request, response) => {
  const url = new URL(request.url || '/', 'http://127.0.0.1')
  if (url.pathname === '/authorize') {
    const callback = new URL(url.searchParams.get('redirect_uri') || '')
    callback.searchParams.set('code', 'dummy-code')
    callback.searchParams.set('state', url.searchParams.get('state') || '')
    response.writeHead(302, { location: callback.toString() }).end()
    return
  }
  if (url.pathname === '/token') {
    for await (const chunk of request) tokenBody += chunk
    response.writeHead(200, { 'content-type': 'application/json' })
    response.end(JSON.stringify({ access_token: 'dummy-oauth-token', token_type: 'Bearer' }))
    return
  }
  response.writeHead(404).end()
})
await new Promise((resolve) => provider.listen(0, '127.0.0.1', resolve))
const providerAddress = provider.address()
const providerUrl = `http://127.0.0.1:${providerAddress.port}`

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
async function waitFor(expression, timeout = 60_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 250))
  }
  throw new Error(`Timed out: ${expression}`)
}
async function clickButton(selector, label) {
  await evaluate(`(() => {
    const button = [...document.querySelectorAll(${JSON.stringify(selector)})].find((item) => item.textContent.replace(/\\s+/g, '') === ${JSON.stringify(label).replace(/\s+/g, '')} && item.getBoundingClientRect().width > 0)
    if (!button) throw new Error('Button not found: ' + ${JSON.stringify(label)})
    button.click()
  })()`)
}
async function setInput(label, value) {
  await evaluate(`(() => {
    const input = document.querySelector('[aria-label=' + ${JSON.stringify(JSON.stringify(label))} + ']')
    if (!input) throw new Error('Input not found: ' + ${JSON.stringify(label)})
    const prototype = input instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype
    Object.getOwnPropertyDescriptor(prototype, 'value').set.call(input, ${JSON.stringify(value)})
    input.dispatchEvent(new Event('input', { bubbles: true }))
  })()`)
}
async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
}

try {
  await send('Runtime.enable')
  await send('Page.enable')
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'light' }] })
  await waitFor('Boolean(document.querySelector(".desktop-shell") && window.astraDesktop)')
  await evaluate(`Array.from(document.querySelectorAll('button')).find((button) => button.textContent.trim() === '稍后设置')?.click()`)
  await openAppNavigation(evaluate, waitFor, '能力中心')
  await waitFor('Boolean(document.querySelector(".capability-view"))')

  await clickButton('button', '添加 MCP')
  await setInput('向导 MCP 名称', 'qa-token')
  await setInput('MCP 启动命令', '/bin/echo')
  await clickButton('button', '下一步')
  await setInput('MCP 访问密钥', 'dummy-secret')
  await screenshot('mcp-token-wizard-390', 390, 844)
  await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
  await clickButton('button', '保存凭据')
  await waitFor('document.body.textContent.includes("MCP 配置已完成")')
  await clickButton('button', '完成')
  const tokenConfig = JSON.parse(await readFile(path.join(stateRoot, 'mcp.json'), 'utf8'))
  assert.equal(tokenConfig.mcpServers['qa-token'].env.API_TOKEN, 'dummy-secret')
  assert.equal(tokenConfig.mcpServers['qa-token'].disabled, undefined)

  await clickButton('button', '添加 MCP')
  await setInput('向导 MCP 名称', 'qa-oauth')
  await clickButton('label', '远程服务')
  await setInput('MCP 服务 URL', `${providerUrl}/mcp`)
  await clickButton('button', '下一步')
  await clickButton('label', 'OAuth 2.0 + PKCE')
  await setInput('OAuth 授权地址', `${providerUrl}/authorize`)
  await setInput('OAuth Token 地址', `${providerUrl}/token`)
  await setInput('OAuth Client ID', 'desktop-client')
  await setInput('OAuth Client Secret', 'dummy-client-secret')
  await setInput('OAuth Scope', 'read write')
  await clickButton('button', '开始浏览器授权')
  await waitFor('document.body.textContent.includes("MCP 配置已完成")', 90_000)
  await screenshot('mcp-oauth-complete-1440')
  await clickButton('button', '完成')
  const oauthConfig = JSON.parse(await readFile(path.join(stateRoot, 'mcp.json'), 'utf8'))
  assert.equal(oauthConfig.mcpServers['qa-oauth'].auth_token, 'dummy-oauth-token')
  assert.equal(new URLSearchParams(tokenBody).get('client_secret'), 'dummy-client-secret')
  assert.ok(new URLSearchParams(tokenBody).get('code_verifier'))
  assert.equal(await evaluate('document.body.textContent.includes("dummy-oauth-token")'), false)

  await clickButton('.ant-tabs-tab', '插件')
  await waitFor('document.body.textContent.includes("部分可用") && document.body.textContent.includes("待配置") && document.body.textContent.includes("可迁移")')
  await evaluate(`(() => {
    const row = [...document.querySelectorAll('.ant-table-row')].find((item) => item.textContent.includes('visual@market'))
    const button = row?.querySelector('.ant-table-row-expand-icon')
    if (!button) throw new Error('Visual plugin expand button not found')
    button.click()
  })()`)
  await waitFor('Boolean(document.querySelector(".ant-table-expanded-row .capability-tool-list"))')
  await screenshot('plugin-diagnostics-1440')
  await screenshot('plugin-diagnostics-390', 390, 844)
  const narrow = await evaluate('({ viewport: window.innerWidth, body: document.body.scrollWidth })')
  assert.deepEqual(narrow, { viewport: 390, body: 390 })
  assert.deepEqual(errors, [])
  console.log(JSON.stringify({ tokenWizard: true, oauthPkce: true, pluginDiagnostics: true, narrow, errors }, null, 2))
} finally {
  socket.close()
  await new Promise((resolve) => provider.close(resolve))
}
