import { mkdir, writeFile } from 'node:fs/promises'
import assert from 'node:assert/strict'

const port = process.env.CDP_PORT || '9333'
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

async function waitFor(expression, message) {
  for (let attempt = 0; attempt < 60; attempt++) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  throw new Error(message || `Timed out: ${expression}`)
}

async function key(key, code, virtualKey) {
  await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key, code, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode: virtualKey })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode: virtualKey })
}

async function screenshot(name, width = 1440, height = 900) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

async function openSettings() {
  if (!await evaluate(`Boolean(document.querySelector('.ant-drawer-open .appearance-preset-setting'))`)) {
    await evaluate(`(() => {
      const button = document.querySelector('button[aria-label="设置"]')
      button.focus()
      button.click()
    })()`)
  }
  await waitFor(`Boolean(document.querySelector('.ant-drawer-open .appearance-preset-setting'))`, 'Settings drawer did not open.')
  await evaluate(`document.querySelector('.ant-drawer-open .ant-drawer-body').scrollTop = 0`)
  await new Promise((resolve) => setTimeout(resolve, 300))
}

async function selectPreset(preset) {
  await evaluate(`document.querySelector('.theme-choice input[value="${preset}"]').click()`)
  await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.themePreset === '${preset}' && document.documentElement.dataset.theme === '${preset}')`, `Theme ${preset} did not apply.`)
  assert.equal(await evaluate(`document.querySelector('.theme-choice input[value="${preset}"]').checked`), true)
}

async function selectMode(mode) {
  const labels = { light: '浅色', dark: '深色', system: '跟随系统' }
  await evaluate(`Array.from(document.querySelectorAll('.appearance-mode-setting label')).find((label) => label.textContent.includes('${labels[mode]}')).click()`)
  await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.themeMode === '${mode}')`, `Theme mode ${mode} did not persist.`)
}

await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })
await send('Runtime.enable')
await send('Page.enable')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await waitFor(`Boolean(document.querySelector('.desktop-shell') && window.astraDesktop)`, 'Astra shell did not load.')
await evaluate(`Array.from(document.querySelectorAll('button')).find((button) => button.textContent.trim() === '稍后设置')?.click()`)
if (await evaluate(`Boolean(document.querySelector('.ant-drawer-open'))`)) {
  await key('Escape', 'Escape', 27)
  await waitFor(`!document.querySelector('.ant-drawer-open')`)
}
await screenshot('appearance-main-1440-default')
await openSettings()

const expectedAccents = {
  terracotta: { light: '#c76442', dark: '#e08a68' },
  forest: { light: '#3f6b57', dark: '#83ae94' },
  mint: { light: '#287c72', dark: '#69b9a9' },
  ocean: { light: '#456fa0', dark: '#8aaed6' },
}
const checks = []

await selectPreset('terracotta')
await selectMode('light')
await waitFor(`document.documentElement.dataset.themeMode === 'light'`)
await screenshot('appearance-1440-terracotta-light')

for (const preset of Object.keys(expectedAccents)) {
  await selectPreset(preset)
  const actual = await evaluate(`getComputedStyle(document.documentElement).getPropertyValue('--color-accent').trim()`)
  assert.equal(actual, expectedAccents[preset].light)
  checks.push({ preset, mode: 'light', accent: actual })
  if (preset !== 'terracotta') await screenshot(`appearance-1440-${preset}-light`)
}

await selectPreset('forest')
await selectMode('dark')
await waitFor(`document.documentElement.dataset.themeMode === 'dark'`)
assert.equal(await evaluate(`getComputedStyle(document.documentElement).colorScheme`), 'dark')
await screenshot('appearance-1440-forest-dark')

for (const preset of Object.keys(expectedAccents)) {
  await selectPreset(preset)
  const actual = await evaluate(`getComputedStyle(document.documentElement).getPropertyValue('--color-accent').trim()`)
  assert.equal(actual, expectedAccents[preset].dark)
  checks.push({ preset, mode: 'dark', accent: actual })
}

await selectMode('system')
await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'light' }] })
await waitFor(`document.documentElement.dataset.themeMode === 'light'`, 'System light mode did not apply.')
await send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'dark' }] })
await waitFor(`document.documentElement.dataset.themeMode === 'dark'`, 'System dark mode did not apply.')
await selectMode('dark')

await selectPreset('forest')
await evaluate(`document.querySelector('.theme-choice input[value="forest"]').focus()`)
await waitFor(`document.activeElement.value === 'forest'`, 'The selected theme radio did not receive focus.')
await key('ArrowRight', 'ArrowRight', 39)
await waitFor(`document.documentElement.dataset.theme === 'mint'`, 'Arrow key did not move to the next theme.')
assert.equal(await evaluate(`document.activeElement.value`), 'mint')
await screenshot('appearance-keyboard-focus')

await key('Escape', 'Escape', 27)
await waitFor(`!document.querySelector('.ant-drawer-open')`, 'Escape did not close the settings drawer.')
await waitFor(`document.activeElement.getAttribute('aria-label') === '设置'`, 'Focus did not return to the settings button.')
assert.equal(await evaluate(`document.activeElement.getAttribute('aria-label')`), '设置')
await screenshot('appearance-main-1440-mint-dark')

await openSettings()
await selectPreset('ocean')
await screenshot('appearance-390-ocean-dark', 390, 844)
await waitFor(`(() => {
  const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper')?.getBoundingClientRect()
  return drawer?.width === 390 && drawer.right <= 390
})()`, 'The appearance drawer did not settle at the narrow viewport.')
const narrowLayout = await evaluate(`(() => {
  const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect()
  const choices = Array.from(document.querySelectorAll('.theme-choice-content')).map((element) => {
    const rect = element.getBoundingClientRect()
    return { left: rect.left, right: rect.right, width: rect.width }
  })
  return {
    viewport: window.innerWidth,
    rootWidth: document.documentElement.scrollWidth,
    bodyWidth: document.body.scrollWidth,
    drawer: { left: drawer.left, right: drawer.right, width: drawer.width },
    choices,
  }
})()`)
assert.equal(narrowLayout.viewport, 390)
assert.equal(narrowLayout.rootWidth, 390)
assert.equal(narrowLayout.bodyWidth, 390)
assert.ok(narrowLayout.drawer.left >= 0 && narrowLayout.drawer.right <= 390)
assert.ok(narrowLayout.choices.every((choice) => choice.left >= narrowLayout.drawer.left && choice.right <= narrowLayout.drawer.right))

await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
await send('Page.reload', { ignoreCache: true })
await waitFor(`Boolean(document.querySelector('.desktop-shell') && window.astraDesktop)`, 'Astra shell did not reload.')
await waitFor(`window.astraDesktop.getSnapshot().then((snapshot) => snapshot.settings.themePreset === 'ocean' && snapshot.settings.themeMode === 'dark' && document.documentElement.dataset.theme === 'ocean' && document.documentElement.dataset.themeMode === 'dark')`, 'Appearance did not survive reload.')
await openSettings()
await screenshot('appearance-1440-ocean-dark-persisted')

const persisted = await evaluate(`window.astraDesktop.getSnapshot().then((snapshot) => ({
  themePreset: snapshot.settings.themePreset,
  themeMode: snapshot.settings.themeMode,
}))`)
assert.deepEqual(persisted, { themePreset: 'ocean', themeMode: 'dark' })
assert.deepEqual(errors, [])

console.log(JSON.stringify({ checks, keyboard: 'ArrowRight and Escape passed', narrowLayout, persisted, errors }, null, 2))
socket.close()
