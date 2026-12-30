import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import electron from 'electron'
import { openAppNavigation } from './cdp-navigation.mjs'

const root = fileURLToPath(new URL('..', import.meta.url))
const temporary = await mkdtemp(path.join(os.tmpdir(), 'astra-selective-import-'))
const sourceRoot = path.join(temporary, 'source')
const userData = path.join(temporary, 'user-data')
const sessions = path.join(sourceRoot, 'sessions', 'v1', 'users', 'account', 'sessions')
const evidence = path.join(root, 'test-evidence')
await mkdir(sessions, { recursive: true })
await mkdir(evidence, { recursive: true })

const journal = (id, text, timestamp) => ({
  filePath: path.join(sessions, `${id}.jsonl`),
  raw: [
    JSON.stringify({ type: 'session_start', ts: timestamp, session_id: id }),
    JSON.stringify({ type: 'turn', ts: timestamp, turn: 1, model: 'deepseek-v4.1-flash', user_input: text, assistant_output: `Response to ${text}`, tool_calls: [] }),
  ].join('\n'),
})
const fixtures = [
  journal('keep-session', '保留这条正常会话', '2026-11-28T08:00:00Z'),
  journal('exclude-session', '奇怪的运行缓存，不应导入', '2026-11-28T08:01:00Z'),
  journal('long-session', `超长会话标题 ${'Astra history selection '.repeat(6)}需要正确截断`, '2026-11-28T08:02:00Z'),
]
for (const fixture of fixtures) await writeFile(fixture.filePath, fixture.raw)
const invalidPath = path.join(sessions, 'invalid.jsonl')
await writeFile(invalidPath, '{not-json}\n')

const portServer = createServer()
portServer.listen(0, '127.0.0.1')
await once(portServer, 'listening')
const address = portServer.address()
assert(address && typeof address === 'object')
const port = address.port
await new Promise((resolve) => portServer.close(resolve))

const child = spawn(electron, ['.', `--remote-debugging-port=${port}`, `--user-data-dir=${userData}`], {
  cwd: root,
  env: {
    ...process.env,
    ASTRA_DESKTOP_BIN: path.join(root, 'tests', 'fixtures', 'fake-astra.mjs'),
    ASTRA_LOCAL_STATE_ROOT: sourceRoot,
  },
  stdio: ['ignore', 'pipe', 'pipe'],
})
let processOutput = ''
child.stdout.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })
child.stderr.on('data', (chunk) => { processOutput = `${processOutput}${chunk}`.slice(-12_000) })

let socket
try {
  let target
  for (let attempt = 0; attempt < 150 && !target; attempt += 1) {
    try {
      const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((response) => response.json())
      target = targets.find((item) => item.type === 'page' && item.title === 'Astra Desktop')
    } catch {
      // Electron may still be starting.
    }
    if (!target) await new Promise((resolve) => setTimeout(resolve, 200))
  }
  assert(target, `Astra Desktop did not start.\n${processOutput}`)
  socket = new WebSocket(target.webSocketDebuggerUrl)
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
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = nextId++
    pending.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
  const evaluate = async (expression) => {
    const result = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails))
    return result.result.value
  }
  const waitFor = async (expression, timeout = 30_000) => {
    const deadline = Date.now() + timeout
    while (Date.now() < deadline) {
      if (await evaluate(`Boolean(${expression})`)) return
      await new Promise((resolve) => setTimeout(resolve, 200))
    }
    throw new Error(`Timed out waiting for ${expression}`)
  }
  const screenshot = async (name, width, height) => {
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
    await new Promise((resolve) => setTimeout(resolve, 300))
    const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
    await writeFile(path.join(evidence, `${name}.png`), Buffer.from(result.data, 'base64'))
  }
  const clickText = (selector, text) => evaluate(`(() => {
    const element = [...document.querySelectorAll(${JSON.stringify(selector)})].find((item) => item.getClientRects().length && item.textContent.includes(${JSON.stringify(text)}));
    if (!element) throw new Error('Element not found: ' + ${JSON.stringify(text)});
    element.click();
  })()`)
  const setSearch = (value) => evaluate(`(() => {
    const input = document.querySelector('input[aria-label="搜索可导入的 Astra 会话"]');
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(input, ${JSON.stringify(value)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
  const press = async (key, code, keyCode) => {
    await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode, ...(key === ' ' ? { text: ' ' } : {}) })
    await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: keyCode, nativeVirtualKeyCode: keyCode })
  }

  await send('Runtime.enable')
  await send('Page.enable')
  await waitFor('Boolean(document.querySelector(".desktop-shell"))')
  await waitFor('window.astraDesktop.getSnapshot && document.querySelector(".header-subtitle")')
  const emptyResult = await evaluate('window.astraDesktop.importHistory([])')
  assert.deepEqual(emptyResult, { imported: 0, updated: 0 })
  assert.equal((await evaluate('window.astraDesktop.getSnapshot()')).conversations.length, 0)

  await openAppNavigation(evaluate, waitFor, '导入 Astra 历史')
  await waitFor('document.querySelectorAll(".astra-import-results .reference-result-row").length === 3')
  const listed = await evaluate('window.astraDesktop.listAstraHistory()')
  assert.equal(listed.length, 3)
  assert(listed.every((item) => item.sourcePath.startsWith(sourceRoot)))
  assert.equal(await evaluate('document.querySelector(".astra-import-modal .ant-modal-footer .ant-btn-primary").disabled'), true)
  await screenshot('astra-import-1440', 1440, 900)

  await setSearch('没有这条记录')
  await waitFor('document.querySelector(".astra-import-results")?.textContent.includes("没有匹配的 Astra 会话")')
  await setSearch('')
  await waitFor('document.querySelectorAll(".astra-import-results .reference-result-row").length === 3')

  await evaluate('document.querySelector(\'input[aria-label="选择导入 保留这条正常会话"]\').focus()')
  await press(' ', 'Space', 32)
  await waitFor('document.querySelector(".astra-import-selection")?.textContent.includes("已选 1 个")')
  await evaluate('document.querySelector(".astra-import-modal .ant-modal-close").focus()')
  await press('Escape', 'Escape', 27)
  await waitFor('!document.querySelector(".astra-import-modal")?.getClientRects().length')
  await waitFor('!document.activeElement?.closest(".astra-import-modal")')

  await openAppNavigation(evaluate, waitFor, '导入 Astra 历史')
  await waitFor('document.querySelectorAll(".astra-import-results .reference-result-row").length === 3')
  assert.equal(await evaluate('document.querySelector(".astra-import-modal .ant-modal-footer .ant-btn-primary").disabled'), true)
  await clickText('.reference-result-select', '保留这条正常会话')
  await waitFor('document.querySelector(".astra-import-selection")?.textContent.includes("已选 1 个")')
  await screenshot('astra-import-390', 390, 844)
  const layout = await evaluate(`(() => {
    const modal = document.querySelector('.astra-import-modal').getBoundingClientRect();
    return {
      bodyWidth: document.body.scrollWidth,
      viewportWidth: innerWidth,
      modalLeft: modal.left,
      modalRight: modal.right,
      modalTop: modal.top,
      modalBottom: modal.bottom,
      overflowingButtons: [...document.querySelectorAll('.astra-import-modal button')].filter((item) => item.scrollWidth > item.clientWidth + 1).length,
    };
  })()`)
  assert.equal(layout.bodyWidth, layout.viewportWidth)
  assert(layout.modalLeft >= 0 && layout.modalRight <= 390 && layout.modalTop >= 0 && layout.modalBottom <= 844)
  assert.equal(layout.overflowingButtons, 0)

  await clickText('.astra-import-modal .ant-modal-footer button', '导入选中')
  await waitFor('!document.querySelector(".astra-import-modal")?.getClientRects().length')
  const snapshot = await evaluate('window.astraDesktop.getSnapshot()')
  assert.deepEqual(snapshot.conversations.map((item) => item.title), ['保留这条正常会话'])
  for (const fixture of fixtures) assert.equal(await readFile(fixture.filePath, 'utf8'), fixture.raw)
  assert.equal(await readFile(invalidPath, 'utf8'), '{not-json}\n')

  await openAppNavigation(evaluate, waitFor, '数据导入')
  await waitFor('document.querySelector(".import-view")')
  await clickText('.import-source-card button', '选择并导入')
  await waitFor('document.querySelectorAll(".astra-import-results .reference-result-row").length === 3')
  const statuses = await evaluate(`Object.fromEntries([...document.querySelectorAll('.astra-import-results .reference-result-row')].map((row) => [row.textContent.includes('保留这条正常会话') ? 'imported' : row.textContent.includes('奇怪的运行缓存') ? 'excluded' : 'long', row.querySelector('.reference-result-title small').textContent]))`)
  assert.deepEqual(statuses, { imported: '更新', excluded: '新增', long: '新增' })
  assert.equal(errors.length, 0, JSON.stringify(errors))

  console.log(JSON.stringify({
    imported: snapshot.conversations.map((item) => item.title),
    sourceFilesUnchanged: true,
    desktopScreenshot: path.join(evidence, 'astra-import-1440.png'),
    narrowScreenshot: path.join(evidence, 'astra-import-390.png'),
    layout,
    statuses,
    errors,
  }, null, 2))
} finally {
  socket?.close()
  if (child.exitCode === null) {
    const exited = once(child, 'exit')
    child.kill('SIGTERM')
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))])
    if (child.exitCode === null) child.kill('SIGKILL')
  }
  await rm(temporary, { recursive: true, force: true })
}
