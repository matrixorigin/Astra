export type AutomationMode = 'idle' | 'running' | 'human' | 'stopped'

export type AutomationState = {
  mode: AutomationMode
  activeApp: string
  lastAction: string
  error: string
}

export type BrowserPageContent = {
  url: string
  title: string
  text: string
  truncated: boolean
  links: Array<{ text: string; href: string }>
  fields: Array<{ name: string; type: string; label: string }>
}

export type BrowserScreenshotResult = {
  path: string
  width: number
  height: number
}

export type BrowserDownloadResult = {
  path: string
  filename: string
  size: number
}

export type DesktopCoordinateSpace = 'dip' | 'physical'

export type DesktopScreenshotResult = {
  path: string
  width: number
  height: number
  scaleFactor: number
}

export type AutomationToolDefinition = {
  name: string
  description: string
  inputSchema: {
    type: 'object'
    properties: Record<string, unknown>
    required?: string[]
    additionalProperties: boolean
  }
}

export const AUTOMATION_TOOLS: AutomationToolDefinition[] = [
  {
    name: 'browser_open',
    description: '在后台打开 Astra Desktop 内置浏览器，可选地导航到 HTTP/HTTPS 网址；不会自动显示浏览器面板。',
    inputSchema: { type: 'object', properties: { url: { type: 'string' } }, additionalProperties: false },
  },
  {
    name: 'browser_navigate',
    description: '导航内置浏览器并等待页面加载完成。',
    inputSchema: { type: 'object', properties: { url: { type: 'string' } }, required: ['url'], additionalProperties: false },
  },
  {
    name: 'browser_read',
    description: '读取当前网页标题、正文、链接和表单字段，不执行页面脚本。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'browser_screenshot',
    description: '对内置浏览器当前页面截图，返回 Astra Desktop 私有目录中的 PNG 路径。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'browser_click',
    description: '在内置浏览器中点击 CSS 选择器、可见文本或视口坐标。',
    inputSchema: {
      type: 'object',
      properties: {
        selector: { type: 'string' },
        text: { type: 'string' },
        x: { type: 'number' },
        y: { type: 'number' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'browser_type',
    description: '在指定 CSS 选择器的输入框中输入文本，可选择先清空。',
    inputSchema: {
      type: 'object',
      properties: { selector: { type: 'string' }, text: { type: 'string' }, clear: { type: 'boolean' } },
      required: ['selector', 'text'],
      additionalProperties: false,
    },
  },
  {
    name: 'browser_download',
    description: '从当前页面下载链接或直接下载 HTTP/HTTPS 文件，保存到 Astra Desktop 私有下载目录。',
    inputSchema: {
      type: 'object',
      properties: { url: { type: 'string' }, selector: { type: 'string' } },
      additionalProperties: false,
    },
  },
  {
    name: 'desktop_list_apps',
    description: '列出当前运行的 macOS 应用。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'desktop_activate',
    description: '激活指定 macOS 应用，后续鼠标和键盘操作将作用于该应用。',
    inputSchema: { type: 'object', properties: { app: { type: 'string' } }, required: ['app'], additionalProperties: false },
  },
  {
    name: 'desktop_screenshot',
    description: '截取 macOS 屏幕，返回私有 PNG 路径、物理像素尺寸和 scaleFactor。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'desktop_click',
    description: '在 macOS 屏幕坐标处点击鼠标；截图像素坐标需使用 coordinateSpace=physical。',
    inputSchema: {
      type: 'object',
      properties: {
        x: { type: 'number' },
        y: { type: 'number' },
        coordinateSpace: { type: 'string', enum: ['dip', 'physical'] },
      },
      required: ['x', 'y'],
      additionalProperties: false,
    },
  },
  {
    name: 'desktop_type',
    description: '向当前 macOS 应用输入文本。',
    inputSchema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
  },
  {
    name: 'desktop_key',
    description: '向当前 macOS 应用发送按键或组合键，例如 command+c。',
    inputSchema: {
      type: 'object',
      properties: { key: { type: 'string' }, modifiers: { type: 'array', items: { type: 'string' } } },
      required: ['key'],
      additionalProperties: false,
    },
  },
  {
    name: 'desktop_takeover',
    description: '暂停桌面自动控制，把鼠标和键盘交给用户；只能由用户恢复。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'desktop_stop',
    description: '停止当前桌面自动化并清除活动应用状态。',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
]

export const EMPTY_AUTOMATION_STATE: AutomationState = {
  mode: 'idle',
  activeApp: '',
  lastAction: '',
  error: '',
}
