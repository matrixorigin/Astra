import { writeFile } from 'node:fs/promises'

const targets = await fetch(`http://127.0.0.1:${process.env.CDP_PORT || '9222'}/json/list`).then((response) => response.json())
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
async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}
await send('Runtime.enable')
await send('Page.enable')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
for (let attempt = 0; attempt < 30; attempt++) {
  if (await evaluate('Boolean(document.querySelector(".desktop-shell"))')) break
  await new Promise((resolve) => setTimeout(resolve, 250))
}
const apiContext = contexts.find((context) => context.isDefault)?.id
console.log(JSON.stringify({ contexts, body: await evaluate('document.body.innerText'), errors }, null, 2))
const snapshot = await evaluate('window.astraDesktop.getSnapshot()', apiContext)
console.log(JSON.stringify({
  title: await evaluate('document.title'),
  signedIn: snapshot.auth.signedIn,
  version: snapshot.astraVersion,
  modelCount: snapshot.models.length,
  workspace: snapshot.workspaces[0]?.name,
  bodyWidth: await evaluate('document.body.scrollWidth'),
  viewportWidth: await evaluate('window.innerWidth'),
  errors,
}, null, 2))
await screenshot('desktop-1440-empty', 1440, 900)
await evaluate('window.astraDesktop.newConversation()', apiContext)
await new Promise((resolve) => setTimeout(resolve, 500))
await evaluate('document.querySelector(".composer-input").focus()')
console.log(JSON.stringify({ conversationCreated: await evaluate('Boolean(document.querySelector(".header-title h1"))') }))
socket.close()
