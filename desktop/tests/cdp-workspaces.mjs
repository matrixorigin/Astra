import { sendSelectedMessage } from './cdp-navigation.mjs'
import { access, mkdir, writeFile } from 'node:fs/promises'

await mkdir(new URL('../test-evidence/', import.meta.url), { recursive: true })

const port = process.env.CDP_PORT || '9330'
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
let menuWorkspaceId = ''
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

async function waitFor(expression, timeout = 20_000) {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await evaluate(expression)) return
    await new Promise((resolve) => setTimeout(resolve, 150))
  }
  throw new Error(`Timed out waiting for ${expression}`)
}

function assert(value, message) {
  if (!value) throw new Error(message)
}

async function snapshot(contextId) {
  return evaluate('window.astraDesktop.getSnapshot()', contextId)
}

async function screenshot(name, width, height) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false })
  await new Promise((resolve) => setTimeout(resolve, 250))
  const result = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false })
  await writeFile(new URL(`../test-evidence/${name}.png`, import.meta.url), Buffer.from(result.data, 'base64'))
}

function workspaceItem(name, drawer = false) {
  return `(() => {
    const root = ${drawer ? 'document.querySelector(".ant-drawer-open")' : 'document'};
    if (!root) return null;
    return [...root.querySelectorAll('.workspace-group-select')]
      .find((button) => button.getAttribute('aria-label') === ${JSON.stringify(`切换工作区 ${name}`)} && button.getBoundingClientRect().width > 0)
      ?.closest('.workspace-group-header') || null;
  })()`
}

async function openMenu(name, drawer = false) {
  const item = workspaceItem(name, drawer)
  await waitFor(`Boolean(${item})`)
  assert(await evaluate(`Boolean(${item})`), `Workspace group not found: ${name}`)
  menuWorkspaceId = await evaluate(`${item}.getAttribute('data-workspace-id')`)
  await evaluate(`(() => {
    const item = ${item};
    const bounds = item.getBoundingClientRect();
    item.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, clientX: bounds.left + 18, clientY: bounds.top + 18 }));
  })()`)
  await waitFor(`[...document.querySelectorAll('.workspace-menu-${menuWorkspaceId} .ant-dropdown-menu-item')].some((element) => {
    const overlay = element.closest('.workspace-menu-overlay');
    return element.getBoundingClientRect().width > 0 && overlay && !overlay.classList.contains('ant-dropdown-hidden');
  })`)
}

async function clickMenu(label) {
  const itemExpression = `(() => {
    return [...document.querySelectorAll('.workspace-menu-${menuWorkspaceId} .ant-dropdown-menu-item')]
      .find((candidate) => {
        const overlay = candidate.closest('.workspace-menu-${menuWorkspaceId}');
        return candidate.textContent.trim() === ${JSON.stringify(label)} && candidate.getBoundingClientRect().width > 0 && overlay && !overlay.classList.contains('ant-dropdown-hidden');
      }) || null;
  })()`
  await waitFor(`(() => {
    const item = ${itemExpression};
    if (!item) return false;
    item.click();
    return true;
  })()`)
}

async function clickButton(selector, label) {
  await evaluate(`(() => {
    const button = [...document.querySelectorAll(${JSON.stringify(selector)})]
      .find((candidate) => candidate.textContent.replace(/\\s+/g, '') === ${JSON.stringify(label)}.replace(/\\s+/g, '') && candidate.getBoundingClientRect().width > 0);
    if (!button) throw new Error('Button not found: ' + ${JSON.stringify(label)});
    button.click();
  })()`)
}

async function setInput(selector, value) {
  await evaluate(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!input) throw new Error('Input not found: ' + ${JSON.stringify(selector)});
    const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set;
    setter.call(input, ${JSON.stringify(value)});
    input.dispatchEvent(new Event('input', { bubbles: true }));
  })()`)
}

async function pressKey(key, code, virtualKey, modifiers = 0) {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode: virtualKey, modifiers, ...(key === 'Enter' ? { text: '\r' } : {}) })
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode: virtualKey, nativeVirtualKeyCode: virtualKey, modifiers })
}

await send('Runtime.enable')
await send('Page.enable')
await waitFor('Boolean(document.querySelector(".desktop-shell"))')
const apiContext = contexts.find((context) => context.isDefault)?.id
await evaluate('window.astraDesktop.dismissFileAccessGuide()', apiContext)

if (process.env.DEBUG_ONLY) {
  console.log(JSON.stringify({
    body: await evaluate('document.body.innerText'),
    workspaces: (await snapshot(apiContext)).workspaces,
    conversations: (await snapshot(apiContext)).conversations.map((item) => ({ id: item.id, workspaceId: item.workspaceId, title: item.title, archivedAt: item.archivedAt, messages: item.messages.length })),
    drawers: await evaluate('[...document.querySelectorAll(".ant-drawer")].map((element) => ({ className: element.className, width: element.getBoundingClientRect().width }))'),
    modal: await evaluate(`(() => {
      const element = document.querySelector('.workspace-appearance-modal .ant-modal');
      if (!element) return null;
      const bounds = element.getBoundingClientRect();
      const style = getComputedStyle(element);
      const wrap = element.closest('.workspace-appearance-modal');
      return { width: bounds.width, height: bounds.height, display: style.display, opacity: style.opacity, visibility: style.visibility, className: wrap?.className, wrapDisplay: wrap ? getComputedStyle(wrap).display : null };
    })()`),
    errors,
  }, null, 2))
  socket.close()
  process.exit(0)
}

if (process.env.INSPECT_ONLY) {
  const current = await snapshot(apiContext)
  const persisted = current.workspaces.find((item) => item.name === 'QA 已改名')
  assert(persisted?.emoji === '🚀' && persisted.color === 'blue' && persisted.shape === 'diamond' && persisted.pinned, 'Workspace appearance did not persist across restart.')
  console.log(JSON.stringify({ persisted, errors }, null, 2))
  socket.close()
  process.exit(errors.length ? 1 : 0)
}

await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
const created = await evaluate('window.astraDesktop.createWorkspace("QA 工作区")', apiContext)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(created.id)})`, apiContext)
const conversation = await evaluate('window.astraDesktop.newConversation()', apiContext)
await waitFor(`document.querySelector('.workspace-group-select[aria-current="page"]')?.getAttribute('aria-label') === '切换工作区 QA 工作区'`)
await sendSelectedMessage((expression) => evaluate(expression, apiContext), "请只回复 QA，不要使用任何工具。")
await waitFor(`window.astraDesktop.getSnapshot().then((value) => (value.conversations.find((item) => item.id === ${JSON.stringify(conversation.id)})?.messages.length || 0) > 0)`, 60_000)
await evaluate('window.astraDesktop.interrupt()', apiContext)
await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.runningConversationIds.includes(${JSON.stringify(conversation.id)}))`, 60_000)
for (let index = 0; index < 5; index += 1) {
  await evaluate('window.astraDesktop.newConversation()', apiContext)
  const previewConversation = await evaluate(`window.astraDesktop.getSnapshot().then((value) => value.conversations.find((item) => item.id === value.settings.activeConversationId))`, apiContext)
  await sendSelectedMessage((expression) => evaluate(expression, apiContext), 'QA preview conversation')
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => (value.conversations.find((item) => item.id === ${JSON.stringify(previewConversation.id)})?.messages.length || 0) > 0)`, 60_000)
  await evaluate('window.astraDesktop.interrupt()', apiContext)
  await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.runningConversationIds.includes(${JSON.stringify(previewConversation.id)}))`, 60_000)
}
await waitFor(`(() => {
  const header = ${workspaceItem('QA 工作区')};
  return header?.closest('.workspace-group')?.querySelector('.workspace-show-more')?.textContent.includes('展开显示 (1)');
})()`)
const createdGroup = `${workspaceItem('QA 工作区')}.closest('.workspace-group')`
assert(await evaluate('document.querySelectorAll(".workspace-rail").length === 0'), 'Legacy workspace rail is still rendered.')
assert(await evaluate(`${createdGroup}.querySelectorAll('.conversation-item').length`) === 5, 'Workspace preview did not limit conversations to five.')
await evaluate(`${createdGroup}.querySelector('.workspace-show-more').click()`)
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 6`)
await evaluate(`${createdGroup}.querySelector('.workspace-show-more').click()`)
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 5`)
await evaluate(`${createdGroup}.querySelector('button[aria-label="收起工作区 QA 工作区"]').click()`)
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 0`)
await evaluate(`${createdGroup}.querySelector('button[aria-label="展开工作区 QA 工作区"]').click()`)
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 5`)

const recentGroup = '.desktop-sidebar .recent-conversation-group'
await waitFor(`Boolean(document.querySelector(${JSON.stringify(recentGroup)}))`)
const recentState = await evaluate(`(async () => {
  const value = await window.astraDesktop.getSnapshot();
  const expectedTitles = value.conversations
    .filter((item) => !item.archivedAt)
    .sort((a, b) => new Date(b.updatedAt).getTime() - new Date(a.updatedAt).getTime())
    .slice(0, 10)
    .map((item) => item.title);
  const group = document.querySelector(${JSON.stringify(recentGroup)});
  return {
    expectedTitles,
    actualTitles: [...group.querySelectorAll('.conversation-select')].map((item) => item.title),
    isLast: group.parentElement.lastElementChild === group,
    heading: group.querySelector('h2')?.textContent,
  };
})()`)
assert(recentState.isLast, 'Recent conversations are not below all workspace groups.')
assert(recentState.heading === '最近', 'Recent conversation heading is missing.')
assert(JSON.stringify(recentState.actualTitles) === JSON.stringify(recentState.expectedTitles), 'Recent conversations are not the latest ten cross-workspace conversations in update order.')
assert(recentState.actualTitles.includes('请只回复 QA，不要使用任何工具。'), 'A conversation is not reused from its workspace in the recent list.')
await evaluate(`document.querySelector(${JSON.stringify(recentGroup)}).querySelector('button[aria-label="收起最近会话"]').click()`)
await waitFor(`document.querySelectorAll(${JSON.stringify(`${recentGroup} .conversation-item`)}).length === 0`)
assert(await evaluate(`Boolean(document.querySelector(${JSON.stringify(recentGroup)}))`), 'Collapsing recent conversations removed the section heading.')
await evaluate(`document.querySelector(${JSON.stringify(recentGroup)}).querySelector('button[aria-label="展开最近会话"]').focus()`)
await pressKey('Enter', 'Enter', 13)
await waitFor(`document.querySelectorAll(${JSON.stringify(`${recentGroup} .conversation-item`)}).length === ${recentState.expectedTitles.length}`)

await evaluate('document.querySelector(\'.desktop-sidebar [aria-label="打开应用功能"]\').click()')
await waitFor('Boolean(document.querySelector(".app-navigation-menu:not(.ant-dropdown-hidden)"))')
const appMenuText = await evaluate('document.querySelector(".app-navigation-menu:not(.ant-dropdown-hidden)").textContent')
for (const label of ['目标与任务', '定时任务', '记忆中心', '数据导入', '导入 Astra 历史', '能力中心', '协作中心', 'Token 用量']) {
  assert(appMenuText.includes(label), `Missing app navigation item: ${label}`)
}
await pressKey('Escape', 'Escape', 27)
await evaluate('document.querySelector(\'button[aria-label="收起对话面板"]\').click()')
await waitFor('document.querySelector(".desktop-navigation").getBoundingClientRect().width === 0')
await evaluate('document.querySelector(\'button[aria-label="展开对话面板"]\').click()')
await waitFor('document.querySelector(".desktop-navigation").getBoundingClientRect().width > 0')
await evaluate('document.querySelector(\'button[aria-label="批量操作"]\').click()')
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 6`)
assert(await evaluate(`${createdGroup}.querySelector('.workspace-show-more') === null`), 'Batch mode still hides conversations behind preview pagination.')
await clickButton('.batch-toolbar button', '完成')
await waitFor(`${createdGroup}.querySelectorAll('.conversation-item').length === 5`)
await setInput('.conversation-search input', 'QA')
await waitFor('Boolean(document.querySelector(".desktop-sidebar .conversation-group .conversation-select"))')
assert(await evaluate('document.querySelectorAll(".desktop-sidebar .workspace-group").length') === 0, 'Search did not switch to flat cross-workspace results.')
assert(await evaluate(`document.querySelectorAll(${JSON.stringify(recentGroup)}).length`) === 0, 'Search still shows the separate recent conversation group.')
await setInput('.conversation-search input', '')
await waitFor(`Boolean(${createdGroup})`)
await screenshot('workspace-groups-1440', 1440, 900)
const desktopLayout = await evaluate(`(() => ({
  bodyWidth: document.body.scrollWidth,
  viewportWidth: innerWidth,
  navigationWidth: document.querySelector('.desktop-navigation').getBoundingClientRect().width,
  sidebarWidth: document.querySelector('.desktop-sidebar').getBoundingClientRect().width,
  workspaceGroups: document.querySelectorAll('.desktop-sidebar .workspace-group').length,
  recentGroups: document.querySelectorAll('.desktop-sidebar .recent-conversation-group').length,
}))()`)
assert(desktopLayout.bodyWidth <= desktopLayout.viewportWidth, 'Desktop grouped sidebar caused horizontal overflow.')
assert(desktopLayout.navigationWidth === desktopLayout.sidebarWidth, 'Navigation still reserves a second rail column.')
assert(desktopLayout.workspaceGroups >= 2, 'Not all workspaces are represented in the grouped sidebar.')
assert(desktopLayout.recentGroups === 1, 'The grouped sidebar does not have exactly one recent conversation group.')
await evaluate('window.astraDesktop.updateSettings({ themeMode: "dark" })', apiContext)
await waitFor('document.documentElement.dataset.themeMode === "dark"')
await screenshot('workspace-groups-dark-1440', 1440, 900)
await evaluate('window.astraDesktop.updateSettings({ themeMode: "light" })', apiContext)
await waitFor('document.documentElement.dataset.themeMode === "light"')
const longWorkspaceName = 'QA 工作区 with a very long project name 用于验证超长名称不会挤坏分组导航'
const longConversationTitle = 'QA preview conversation with a very long title 用于验证会话标题截断和悬浮提示是否正常工作'
const activePreviewId = await evaluate('window.astraDesktop.getSnapshot().then((value) => value.settings.activeConversationId)', apiContext)
await evaluate(`window.astraDesktop.updateWorkspace(${JSON.stringify(created.id)}, { name: ${JSON.stringify(longWorkspaceName)} })`, apiContext)
await evaluate(`window.astraDesktop.updateConversationMetadata([${JSON.stringify(activePreviewId)}], { title: ${JSON.stringify(longConversationTitle)} })`, apiContext)
await waitFor(`document.querySelector('.workspace-group-select[aria-current="page"] .workspace-group-name')?.textContent === ${JSON.stringify(longWorkspaceName)}`)
const longContentLayout = await evaluate(`(() => {
  const group = document.querySelector('.workspace-group-select[aria-current="page"]').closest('.workspace-group');
  const workspaceName = group.querySelector('.workspace-group-name');
  const conversationTitle = group.querySelector('.conversation-title');
  const sidebar = document.querySelector('.desktop-sidebar');
  return {
    workspaceTruncated: workspaceName.scrollWidth > workspaceName.clientWidth,
    conversationTruncated: conversationTitle.scrollWidth > conversationTitle.clientWidth,
    sidebarWidth: sidebar.clientWidth,
    sidebarContentWidth: sidebar.scrollWidth,
  };
})()`)
assert(longContentLayout.workspaceTruncated && longContentLayout.conversationTruncated, 'Long workspace or conversation content is not using the intended ellipsis strategy.')
assert(longContentLayout.sidebarContentWidth <= longContentLayout.sidebarWidth, 'Long content overflowed the grouped sidebar.')
await screenshot('workspace-groups-long-content-1440', 1440, 900)
await evaluate(`window.astraDesktop.updateWorkspace(${JSON.stringify(created.id)}, { name: "QA 工作区" })`, apiContext)
await evaluate(`window.astraDesktop.updateConversationMetadata([${JSON.stringify(activePreviewId)}], { title: "QA preview conversation" })`, apiContext)
await waitFor(`document.querySelector('.workspace-group-select[aria-current="page"]')?.getAttribute('aria-label') === '切换工作区 QA 工作区'`)

await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 1, mobile: false })
await evaluate('document.querySelector(".mobile-menu").click()')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .recent-conversation-group"))')
await waitFor(`(() => {
  const rect = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect();
  return rect.left >= -1 && rect.right <= innerWidth + 1;
})()`)
await screenshot('workspace-recent-390', 390, 844)
const mobileRecentLayout = await evaluate(`(() => {
  const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect();
  const sidebar = document.querySelector('.ant-drawer-open .sidebar');
  return {
    bodyWidth: document.body.scrollWidth,
    viewportWidth: innerWidth,
    drawerLeft: drawer.left,
    drawerRight: drawer.right,
    sidebarWidth: sidebar.clientWidth,
    sidebarContentWidth: sidebar.scrollWidth,
  };
})()`)
assert(mobileRecentLayout.bodyWidth <= mobileRecentLayout.viewportWidth, 'Mobile recent conversations caused horizontal page overflow.')
assert(mobileRecentLayout.sidebarContentWidth <= mobileRecentLayout.sidebarWidth, 'Mobile recent conversations overflowed the sidebar.')
assert(mobileRecentLayout.drawerLeft >= -1 && mobileRecentLayout.drawerRight <= mobileRecentLayout.viewportWidth + 1, `Mobile recent conversation drawer exceeds the viewport: ${JSON.stringify(mobileRecentLayout)}`)
await pressKey('Escape', 'Escape', 27)
await waitFor('!document.querySelector(".ant-drawer-open")')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })

await openMenu('QA 工作区')
const menuText = await evaluate('document.querySelector(".workspace-menu-overlay").textContent')
for (const label of ['置顶', '重命名', '设置表情与外观', '在 Finder 中显示', '归档工作区内会话', '移除工作区']) {
  assert(menuText.includes(label), `Missing workspace menu item: ${label}`)
}
await screenshot('workspace-menu-1440', 1440, 900)

await clickMenu('设置表情与外观')
await waitFor('Boolean(document.querySelector(".workspace-appearance-modal .ant-modal"))')
await clickButton('.workspace-emoji-grid button', '🚀')
await evaluate('document.querySelector(".workspace-color-options button[aria-label=\\"使用颜色蓝色\\"]").click()')
await clickButton('.workspace-shape-options .ant-radio-button-wrapper', '菱形')
await waitFor('document.querySelector(".workspace-appearance-preview .workspace-icon")?.classList.contains("workspace-shape-diamond")')
await waitFor('document.querySelector(".workspace-appearance-preview .workspace-icon")?.classList.contains("workspace-color-blue")')
await screenshot('workspace-appearance-1440', 1440, 900)

await setInput('#workspace-emoji', '🚀🎮')
await clickButton('.workspace-appearance-modal .ant-modal-footer button', '保存')
await waitFor('document.body.textContent.includes("请输入一个表情")')
assert(await evaluate('[...document.querySelectorAll(".workspace-appearance-modal .ant-modal")].some((element) => element.getBoundingClientRect().width > 0)'), 'Appearance modal closed after invalid input.')
await setInput('#workspace-emoji', '🚀')
await clickButton('.workspace-appearance-modal .ant-modal-footer button', '保存')
await waitFor('![...document.querySelectorAll(".workspace-appearance-modal .ant-modal")].some((element) => element.getBoundingClientRect().width > 0 && getComputedStyle(element).opacity !== "0")')
let current = await snapshot(apiContext)
let edited = current.workspaces.find((item) => item.id === created.id)
assert(edited?.emoji === '🚀' && edited.color === 'blue' && edited.shape === 'diamond', 'Workspace appearance was not saved.')

await openMenu('QA 工作区')
await clickMenu('置顶')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.workspaces[0]?.id === ${JSON.stringify(created.id)} && value.workspaces[0]?.pinned === true)`)

await openMenu('QA 工作区')
await clickMenu('重命名')
await setInput('input[aria-label="工作区名称"]', 'QA 已改名')
await clickButton('.ant-modal-root .ant-modal-footer button', '保存')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.workspaces.find((item) => item.id === ${JSON.stringify(created.id)})?.name === 'QA 已改名')`)
current = await snapshot(apiContext)
edited = current.workspaces.find((item) => item.id === created.id)
assert(edited?.path === created.path, 'Renaming changed the workspace path.')

await openMenu('QA 已改名')
await clickMenu('归档工作区内会话')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => value.conversations.find((item) => item.id === ${JSON.stringify(conversation.id)})?.archivedAt)`)
await evaluate('document.querySelector("button[aria-label=\\"查看已归档\\"]").click()')
await waitFor('Boolean(document.querySelector(".conversation-list .conversation-select"))')

const removable = await evaluate('window.astraDesktop.createWorkspace("QA 待移除")', apiContext)
await evaluate(`window.astraDesktop.activateWorkspace(${JSON.stringify(removable.id)})`, apiContext)
await openMenu('QA 待移除')
await clickMenu('移除工作区')
await waitFor('document.querySelector(".ant-modal-confirm")?.textContent.includes("移除工作区 QA 待移除")')
await clickButton('.ant-modal-confirm button', '移除工作区')
await waitFor(`window.astraDesktop.getSnapshot().then((value) => !value.workspaces.some((item) => item.id === ${JSON.stringify(removable.id)}))`)
await access(removable.path)

await new Promise((resolve) => setTimeout(resolve, 6000))
await screenshot('workspace-390-before', 390, 844)
await evaluate('document.querySelector(".mobile-menu").click()')
await waitFor('Boolean(document.querySelector(".ant-drawer-open .workspace-group-list"))')
await waitFor(`(() => {
  const rect = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect();
  return rect.left >= -1 && rect.right <= innerWidth + 1;
})()`)
assert(await evaluate(`getComputedStyle(document.querySelector('.ant-drawer-open .workspace-group-menu-button')).visibility`) === 'visible', 'Workspace menu is not directly available in the mobile drawer.')
await screenshot('workspace-groups-390', 390, 844)
const mobileNavigationLayout = await evaluate(`(() => {
  const drawer = document.querySelector('.ant-drawer-open .ant-drawer-content-wrapper').getBoundingClientRect();
  return { bodyWidth: document.body.scrollWidth, viewportWidth: innerWidth, drawerLeft: drawer.left, drawerRight: drawer.right };
})()`)
assert(mobileNavigationLayout.bodyWidth <= mobileNavigationLayout.viewportWidth, 'Mobile grouped sidebar caused horizontal overflow.')
assert(mobileNavigationLayout.drawerLeft >= -1 && mobileNavigationLayout.drawerRight <= mobileNavigationLayout.viewportWidth + 1, `Mobile grouped sidebar exceeds the viewport: ${JSON.stringify(mobileNavigationLayout)}`)
await openMenu('QA 已改名', true)
await clickMenu('设置表情与外观')
await waitFor('Boolean(document.querySelector(".workspace-appearance-modal .ant-modal"))')
await screenshot('workspace-appearance-390', 390, 844)
const layout = await evaluate(`(() => {
  const modal = document.querySelector('.workspace-appearance-modal .ant-modal').getBoundingClientRect();
  return { bodyWidth: document.body.scrollWidth, viewportWidth: innerWidth, modalLeft: modal.left, modalRight: modal.right };
})()`)
assert(layout.bodyWidth <= layout.viewportWidth, 'Horizontal overflow detected at 390px.')
assert(layout.modalLeft >= 0 && layout.modalRight <= layout.viewportWidth, 'Appearance modal exceeds the viewport.')

await pressKey('Escape', 'Escape', 27)
await waitFor('![...document.querySelectorAll(".workspace-appearance-modal .ant-modal")].some((element) => element.getBoundingClientRect().width > 0 && getComputedStyle(element).opacity !== "0")')
await pressKey('Escape', 'Escape', 27)
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false })
menuWorkspaceId = edited.id
await evaluate(`(() => {
  const button = [...document.querySelectorAll('.workspace-group-select')]
    .find((candidate) => candidate.getAttribute('aria-label') === '切换工作区 QA 已改名' && candidate.getBoundingClientRect().width > 0);
  if (!button) throw new Error('Keyboard workspace target not found.');
  button.focus();
})()`)
await pressKey('F10', 'F10', 121, 8)
await waitFor(`Boolean(${`(() => { return [...document.querySelectorAll('.workspace-menu-${menuWorkspaceId} .ant-dropdown-menu-item')].find((candidate) => candidate.getBoundingClientRect().width > 0) || null; })()`})`)
await screenshot('workspace-keyboard-menu-1440', 1440, 900)
await pressKey('Escape', 'Escape', 27)
await new Promise((resolve) => setTimeout(resolve, 300))
const focusLabel = await evaluate('document.activeElement?.getAttribute("aria-label")')
assert(focusLabel === '切换工作区 QA 已改名', `Focus did not return to the workspace button: ${focusLabel}`)
assert(errors.length === 0, `Renderer errors: ${JSON.stringify(errors)}`)

await writeFile(new URL('../test-evidence/workspace-result.json', import.meta.url), `${JSON.stringify({ edited, recentState, desktopLayout, longContentLayout, mobileRecentLayout, mobileNavigationLayout, layout, errors }, null, 2)}\n`)
console.log(JSON.stringify({ edited, removablePathPreserved: true, recentState, desktopLayout, longContentLayout, mobileRecentLayout, mobileNavigationLayout, layout, errors }, null, 2))
socket.close()
