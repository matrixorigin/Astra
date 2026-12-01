import { mkdir, writeFile } from 'node:fs/promises'

const port = process.env.CDP_PORT || '9341'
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

async function waitFor(expression, timeout = 10_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 100))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}

async function setViewport(width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 200))
}

async function screenshot(name, width, height) {
  await setViewport(width, height)
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

async function setInput(selector, value) {
  await evaluate(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!input) throw new Error('Input not found: ${selector}');
    const setter = Object.getOwnPropertyDescriptor(input.constructor.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(value)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
}

async function click(selector) {
  await evaluate(`(() => {
    const element = document.querySelector(${JSON.stringify(selector)});
    if (!element) throw new Error('Element not found: ${selector}');
    element.click();
  })()`)
}

async function pressKey(key, code, keyCode) {
  await evaluate(`(() => {
    const target = document.activeElement || document.body;
    for (const type of ['keydown', 'keyup']) {
      target.dispatchEvent(new KeyboardEvent(type, {
        key: ${JSON.stringify(key)},
        code: ${JSON.stringify(code)},
        keyCode: ${JSON.stringify(keyCode)},
        bubbles: true,
      }));
    }
  })()`)
}

async function typeSignature() {
  for (const [key, code, keyCode] of [['w', 'KeyW', 87], ['y', 'KeyY', 89], ['c', 'KeyC', 67], ['c', 'KeyC', 67], ['c', 'KeyC', 67]]) {
    await pressKey(key, code, keyCode)
  }
}

async function openObservatory() {
  await click('.header-actions button[aria-label="打开命令面板"]')
  await waitFor('Boolean(document.querySelector(".ant-modal.command-palette"))')
  await setInput('.command-palette input', 'wyccc')
  await waitFor('document.querySelector(".command-palette-list")?.textContent.includes("来自作者的工作台")')
  await evaluate(`(() => {
    const option = [...document.querySelectorAll('.palette-option')].find((item) => item.textContent.includes('来自作者的工作台'));
    if (!option) throw new Error('Author palette entry not found.');
    option.click();
  })()`)
  await waitFor('Boolean(document.querySelector(".ant-modal.wyccc-observatory"))')
  await new Promise((resolve) => setTimeout(resolve, 400))
}

async function reloadRenderer() {
  await send('Page.reload', { ignoreCache: true })
  await new Promise((resolve) => setTimeout(resolve, 500))
  await waitFor('Boolean(document.querySelector(".desktop-shell .composer-input"))')
  await evaluate(`(() => {
    const style = document.createElement('style');
    style.textContent = '*, *::before, *::after { animation-duration: 0s !important; animation-delay: 0s !important; transition-duration: 0s !important; transition-delay: 0s !important; } .ant-modal.ant-zoom-appear, .ant-modal.ant-zoom-enter { animation: none !important; opacity: 1 !important; transform: none !important; }';
    document.head.append(style);
  })()`)
}

async function assertContained() {
  const result = await evaluate(`(() => {
    const modal = document.querySelector('.ant-modal.wyccc-observatory');
    const rect = modal.getBoundingClientRect();
    return {
      bodyWidth: document.body.scrollWidth,
      viewportWidth: window.innerWidth,
      visible: Number(getComputedStyle(modal).opacity) === 1 && rect.width > 0 && rect.height > 0,
      modalInside: rect.left >= 0 && rect.right <= innerWidth && rect.top >= 0 && rect.bottom <= innerHeight,
      contentFits: modal.scrollWidth <= modal.clientWidth,
    };
  })()`)
  if (!result.visible || !result.modalInside || !result.contentFits || result.bodyWidth > result.viewportWidth) {
    throw new Error(`Observatory layout overflow: ${JSON.stringify(result)}`)
  }
  return result
}

await send('Runtime.enable')
await send('Page.enable')
await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: 'reduce' }] })
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
await evaluate(`localStorage.removeItem('astra.wyccc.discoveries.v1')`)
await reloadRenderer()
await setViewport(1440, 900)

await evaluate('document.querySelector(".composer-input").focus()')
await typeSignature()
if (await evaluate('Boolean(document.querySelector(".wyccc-name-code"))')) {
  throw new Error('The signature fired while typing in the composer.')
}
await setInput('.composer-input', '')
await evaluate(`(() => {
  if (document.activeElement instanceof HTMLElement) document.activeElement.blur();
  document.body.tabIndex = -1;
  document.body.focus();
})()`)
await typeSignature()
await waitFor('Boolean(document.querySelector(".wyccc-name-code"))')
await waitFor(`localStorage.getItem('astra.wyccc.discoveries.v1')?.includes('name-code')`)
await screenshot('wyccc-name-code-1440x900', 1440, 900)
await waitFor('!document.querySelector(".wyccc-moment")', 4_000)

await openObservatory()
await waitFor('document.querySelector(\'[data-discovery-id="name-code"]\')?.classList.contains("is-found")')
const desktopLayout = await assertContained()
await screenshot('wyccc-observatory-1440x900', 1440, 900)
await pressKey('Escape', 'Escape', 27)
await waitFor('!document.querySelector(".ant-modal.wyccc-observatory") || document.querySelector(".ant-modal.wyccc-observatory")?.classList.contains("ant-zoom-leave")')

await evaluate(`localStorage.setItem('astra.wyccc.discoveries.v1', JSON.stringify(['author-star', 'name-code', 'ignition', 'handshake', 'star-note', 'version-fossil']))`)
await reloadRenderer()
await openObservatory()
await waitFor('Boolean(document.querySelector(".wyccc-signature"))')
await evaluate('document.querySelector(".wyccc-signature").focus()')
await screenshot('wyccc-complete-1440x900', 1440, 900)
await click('.wyccc-signature')
await waitFor('document.querySelector(".wyccc-moment-content")?.textContent.includes("留下自己的名字")')
await screenshot('wyccc-author-echo-1440x900', 1440, 900)
await waitFor('!document.querySelector(".wyccc-moment")', 5_000)

await screenshot('wyccc-complete-390x844', 390, 844)
const mobileLayout = await assertContained()
await click('.wyccc-signature')
await waitFor('document.querySelector(".wyccc-moment-content")?.textContent.includes("留下自己的名字")')
await screenshot('wyccc-author-echo-390x844', 390, 844)
await waitFor('!document.querySelector(".wyccc-moment")', 5_000)

const offset = ((2 - new Date().getUTCHours() + 12) % 24) - 12
const timezoneId = `Etc/GMT${offset === 0 ? '' : offset > 0 ? `-${offset}` : `+${-offset}`}`
await send('Emulation.setTimezoneOverride', { timezoneId })
await setViewport(1440, 900)
await reloadRenderer()
for (let count = 0; count < 5; count++) await click('.brand-mark-button')
await waitFor('document.querySelector(".wyccc-moment-content")?.textContent.includes("星星不催你")')
await screenshot('wyccc-night-note-1440x900', 1440, 900)

if (errors.length) throw new Error(`Renderer errors: ${JSON.stringify(errors)}`)
console.log(JSON.stringify({
  editableTargetIgnored: true,
  keyboardSignature: true,
  persistedDiscovery: true,
  completedSignatureEcho: true,
  nightAuthorNote: true,
  desktopLayout,
  mobileLayout,
  errors,
}, null, 2))
socket.close()
