import { readFile, readdir } from 'node:fs/promises'
import path from 'node:path'
import type { ImportedPluginInfo, PluginCompatibilityCheck } from '@shared/types'

type JsonRecord = Record<string, unknown>

export interface PluginManifestInfo {
  name: string
  version: string
  directory: string
  manifest: JsonRecord
}

export interface PluginSkillSource {
  plugin: string
  name: string
  path: string
}

export interface PluginMcpConfiguration {
  plugin: string
  name: string
  config: JsonRecord
}

function isRecord(value: unknown): value is JsonRecord {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value)
}

async function readJson(filePath: string): Promise<unknown> {
  try {
    return JSON.parse(await readFile(filePath, 'utf8'))
  } catch {
    return null
  }
}

function containsRedacted(value: unknown): boolean {
  if (typeof value === 'string') return value.includes('<redacted>')
  if (Array.isArray(value)) return value.some(containsRedacted)
  if (isRecord(value)) return Object.values(value).some(containsRedacted)
  return false
}

function isInside(parent: string, candidate: string): boolean {
  const relative = path.relative(parent, candidate)
  return relative === '' || (!relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative))
}

export async function readPluginManifests(snapshotRoot: string): Promise<PluginManifestInfo[]> {
  const manifests: PluginManifestInfo[] = []
  async function walk(directory: string, depth: number): Promise<void> {
    if (depth > 8) return
    for (const entry of await readdir(directory, { withFileTypes: true }).catch(() => [])) {
      if (!entry.isDirectory()) continue
      const child = path.join(directory, entry.name)
      if (entry.name === '.codex-plugin') {
        const manifest = await readJson(path.join(child, 'plugin.json'))
        if (isRecord(manifest) && typeof manifest.name === 'string') {
          manifests.push({
            name: manifest.name,
            version: typeof manifest.version === 'string' ? manifest.version : '未知版本',
            directory: path.dirname(child),
            manifest,
          })
        }
        continue
      }
      await walk(child, depth + 1)
    }
  }
  await walk(path.join(snapshotRoot, 'plugins'), 0)
  return manifests
}

export async function pluginSkillSources(manifest: PluginManifestInfo): Promise<PluginSkillSource[]> {
  if (typeof manifest.manifest.skills !== 'string') return []
  const root = path.resolve(manifest.directory, manifest.manifest.skills)
  if (!isInside(manifest.directory, root)) return []
  const sources: PluginSkillSource[] = []
  for (const entry of await readdir(root, { withFileTypes: true }).catch(() => [])) {
    if (!entry.isDirectory()) continue
    const skillPath = path.join(root, entry.name)
    const definition = await readFile(path.join(skillPath, 'SKILL.md'), 'utf8').catch(() => '')
    if (definition) sources.push({ plugin: manifest.name, name: entry.name, path: skillPath })
  }
  return sources
}

async function mcpDeclaration(manifest: PluginManifestInfo): Promise<unknown> {
  const declaration = manifest.manifest.mcpServers
  if (isRecord(declaration)) return declaration
  if (typeof declaration !== 'string') return null
  const filePath = path.resolve(manifest.directory, declaration)
  if (!isInside(manifest.directory, filePath)) return null
  return readJson(filePath)
}

export async function pluginMcpConfigurations(manifest: PluginManifestInfo): Promise<PluginMcpConfiguration[]> {
  const declaration = await mcpDeclaration(manifest)
  if (!isRecord(declaration)) return []
  const servers = isRecord(declaration.mcpServers) ? declaration.mcpServers : declaration
  return Object.entries(servers).flatMap(([name, config]) => (
    isRecord(config) && (typeof config.command === 'string' || typeof config.url === 'string')
      ? [{ plugin: manifest.name, name, config }]
      : []
  ))
}

function mcpCheck(config: JsonRecord): PluginCompatibilityCheck['status'] {
  if (containsRedacted(config)) return 'needs_setup'
  if (typeof config.command === 'string' && /ChatGPT\.app|Codex\.app|\.codex[\\/]/i.test(config.command)) return 'needs_setup'
  return 'ready'
}

export async function diagnoseImportedPlugin(id: string, manifests: PluginManifestInfo[]): Promise<Omit<ImportedPluginInfo, 'enabled'>> {
  const name = id.split('@')[0]
  const manifest = manifests.find((item) => item.name === name)
  if (!manifest) {
    if (/browser/i.test(id)) return { id, status: 'builtin_equivalent', detail: 'Astra Desktop 已内置浏览器读取、点击、输入、截图与下载能力。', checks: [{ capability: 'browser', status: 'builtin', detail: '使用 Astra 内置浏览器。' }] }
    if (/computer-use|app-tools/i.test(id)) return { id, status: 'builtin_equivalent', detail: 'Astra Desktop 已内置 macOS 桌面自动化与人工接管能力。', checks: [{ capability: 'desktop', status: 'builtin', detail: '使用 Astra 内置桌面自动化。' }] }
    return { id, status: 'unsupported', detail: '缺少插件清单，无法验证运行依赖。', checks: [{ capability: 'package', status: 'unsupported', detail: '未找到 .codex-plugin/plugin.json。' }] }
  }

  const checks: PluginCompatibilityCheck[] = []
  const skills = await pluginSkillSources(manifest)
  if (skills.length > 0) checks.push({ capability: 'skills', status: 'ready', detail: `${skills.length} 个 Skill 可导入注册。` })
  if (typeof manifest.manifest.skills === 'string' && skills.length === 0) checks.push({ capability: 'skills', status: 'unsupported', detail: '插件声明了 Skills，但没有找到 SKILL.md。' })

  const mcpServers = await pluginMcpConfigurations(manifest)
  for (const server of mcpServers) {
    const status = mcpCheck(server.config)
    checks.push({
      capability: 'mcp',
      status,
      detail: status === 'ready'
        ? `MCP ${server.name} 可注册。`
        : `MCP ${server.name} 需要补充凭据或替换 Codex 专用启动命令。`,
    })
  }
  if (manifest.manifest.hooks) checks.push({ capability: 'hooks', status: 'unsupported', detail: 'Astra 当前没有 Codex 生命周期 Hooks 运行时。' })
  if (manifest.manifest.apps) checks.push({ capability: 'apps', status: 'unsupported', detail: 'Codex Connector/UI 宿主不能直接迁移；可移植的 Skill 或 MCP 可单独使用。' })
  if (/browser/i.test(id)) checks.push({ capability: 'browser', status: 'builtin', detail: '浏览器操作可使用 Astra 内置实现。' })
  if (/computer-use|app-tools/i.test(id)) checks.push({ capability: 'desktop', status: 'builtin', detail: '桌面操作可使用 Astra 内置实现。' })

  const hasSetup = checks.some((check) => check.status === 'needs_setup')
  const hasReady = checks.some((check) => check.status === 'ready')
  const hasUnsupported = checks.some((check) => check.status === 'unsupported')
  const hasBuiltin = checks.some((check) => check.status === 'builtin')
  const status: ImportedPluginInfo['status'] = hasBuiltin && !hasSetup
    ? 'builtin_equivalent'
    : hasSetup
      ? 'needs_setup'
      : hasReady && hasUnsupported
        ? 'partial'
        : hasReady
          ? 'ready'
          : 'unsupported'
  return {
    id,
    version: manifest.version,
    status,
    detail: checks.map((check) => check.detail).join(' ') || '插件没有声明可迁移能力。',
    checks,
  }
}
