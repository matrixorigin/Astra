import { constants } from 'node:fs'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { access, chmod, mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type { ExternalCapabilities, McpCredentialConfigurationInput, McpScope, McpServerInput, McpServerInfo, McpTestResult, McpToolInfo } from '@shared/types'
import { runCli } from './cli'

const execute = promisify(execFile)
const KEYCHAIN_SERVICE = 'local.matrixorigin.astra-desktop.wechatide-mcp'
const KEYCHAIN_ACCOUNT = 'mcp-token'
export const MCP_SECRET_PLACEHOLDER = '__ASTRA_SECRET__'
const SECRET_KEY_PATTERN = /(?:^|[_-])(?:token|secret|password|credential)s?$|api[_-]?key|authorization/i
const SECRET_FLAG_PATTERN = /^--?(?:token|secret|password|credential|api[_-]?key)$/i
const SECRET_INLINE_FLAG_PATTERN = /^--?(?:token|secret|password|credential|api[_-]?key|authorization)=/i

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`
}

function userMcpConfigPath(home = os.homedir()): string {
  const stateRoot = process.env.ASTRA_LOCAL_STATE_ROOT
  return stateRoot ? path.join(stateRoot, 'mcp.json') : path.join(home, '.astra', 'mcp.json')
}

export function mcpConfigPath(scope: McpScope, workspacePath: string): string {
  return scope === 'project'
    ? path.join(workspacePath, '.astra', 'mcp.json')
    : userMcpConfigPath()
}

function transportFor(config: Record<string, unknown>): McpServerInfo['transport'] {
  if (typeof config.command === 'string') return 'stdio'
  if (config.type === 'sse') return 'sse'
  if (config.type === 'ws') return 'ws'
  return 'http'
}

const isRecord = (value: unknown): value is Record<string, unknown> => Boolean(value) && typeof value === 'object' && !Array.isArray(value)

const isSecretKey = (key: string) => SECRET_KEY_PATTERN.test(key)
const isInlineSecretArgument = (value: string) => SECRET_INLINE_FLAG_PATTERN.test(value)
const isSecretPlaceholder = (value: unknown) => value === MCP_SECRET_PLACEHOLDER
  || (typeof value === 'string' && isInlineSecretArgument(value) && value.endsWith(`=${MCP_SECRET_PLACEHOLDER}`))

function redactInlineSecret(value: string): string {
  return `${value.slice(0, value.indexOf('=') + 1)}${MCP_SECRET_PLACEHOLDER}`
}

function redactConfig(value: unknown): unknown {
  if (Array.isArray(value)) return value.map((item) => redactConfig(item))
  if (!isRecord(value)) return value
  const result: Record<string, unknown> = {}
  for (const [key, item] of Object.entries(value)) {
    if (key === 'headers') {
      result[key] = Object.fromEntries(Object.entries(isRecord(item) ? item : {}).map(([name, headerValue]) => [
        name,
        typeof headerValue === 'string' && headerValue ? MCP_SECRET_PLACEHOLDER : headerValue,
      ]))
      continue
    }
    if (key === 'args' && Array.isArray(item)) {
      result[key] = item.map((argument, index) => {
        if (typeof argument === 'string' && isInlineSecretArgument(argument)) return redactInlineSecret(argument)
        return typeof argument === 'string' && index > 0 && typeof item[index - 1] === 'string' && SECRET_FLAG_PATTERN.test(item[index - 1])
          ? MCP_SECRET_PLACEHOLDER
          : redactConfig(argument)
      })
      continue
    }
    if (isSecretKey(key) && item !== null && item !== undefined && typeof item !== 'object') {
      result[key] = item === '' ? item : MCP_SECRET_PLACEHOLDER
      continue
    }
    result[key] = redactConfig(item)
  }
  return result
}

function restoreSecrets(value: unknown, previous: unknown): unknown {
  if (typeof value === 'string' && isSecretPlaceholder(value) && isInlineSecretArgument(value) && typeof previous === 'string') {
    return `${value.slice(0, value.indexOf('=') + 1)}${previous.slice(previous.indexOf('=') + 1)}`
  }
  if (value === MCP_SECRET_PLACEHOLDER) return previous
  if (Array.isArray(value) && Array.isArray(previous)) return value.map((item, index) => restoreSecrets(item, previous[index]))
  if (!isRecord(value) || !isRecord(previous)) return value
  const result: Record<string, unknown> = {}
  for (const [key, item] of Object.entries(value)) result[key] = restoreSecrets(item, previous[key])
  return result
}

function hasSecretPlaceholder(value: unknown): boolean {
  if (isSecretPlaceholder(value)) return true
  if (Array.isArray(value)) return value.some(hasSecretPlaceholder)
  if (isRecord(value)) return Object.values(value).some(hasSecretPlaceholder)
  return false
}

function hasCredentials(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(hasCredentials)
  if (!isRecord(value)) return false
  return Object.entries(value).some(([key, item]) => (
    (isSecretKey(key) && item !== null && item !== undefined && item !== '') ||
    (key === 'args' && Array.isArray(item) && item.some((argument, index) => (
      typeof argument === 'string' &&
      ((isInlineSecretArgument(argument) && !isSecretPlaceholder(argument)) || (
        index > 0 &&
        typeof item[index - 1] === 'string' &&
        SECRET_FLAG_PATTERN.test(item[index - 1])
      ))
    ))) ||
    (key === 'headers' && isRecord(item) && Object.values(item).some(Boolean)) ||
    hasCredentials(item)
  ))
}

function hasRedactedValue(value: unknown): boolean {
  if (typeof value === 'string') return value.includes('<redacted>')
  if (Array.isArray(value)) return value.some(hasRedactedValue)
  if (isRecord(value)) return Object.values(value).some(hasRedactedValue)
  return false
}

export function parseMcpServers(raw: unknown, scope: McpScope): McpServerInfo[] {
  if (!raw || typeof raw !== 'object') return []
  const servers = (raw as { mcpServers?: unknown }).mcpServers
  if (!isRecord(servers)) return []
  return Object.entries(servers).flatMap(([name, value]) => {
    if (!isRecord(value)) return []
    return [{
      name,
      scope,
      transport: transportFor(value),
      enabled: value.disabled !== true,
      credentialsConfigured: !hasRedactedValue(value) && hasCredentials(value),
      configurationRequired: hasRedactedValue(value),
      editableConfig: `${JSON.stringify(redactConfig(value), null, 2)}\n`,
    }]
  })
}

async function readJson(filePath: string): Promise<unknown> {
  try {
    return JSON.parse(await readFile(filePath, 'utf8')) as unknown
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return null
    throw error
  }
}

export async function readMcpServers(workspacePath: string): Promise<McpServerInfo[]> {
  const [user, project] = await Promise.all([
    readJson(userMcpConfigPath()),
    readJson(path.join(workspacePath, '.astra', 'mcp.json')),
  ])
  return [...parseMcpServers(project, 'project'), ...parseMcpServers(user, 'user')]
    .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN'))
}

async function readMcpConfig(scope: McpScope, workspacePath: string): Promise<Record<string, unknown>> {
  try {
    return JSON.parse(await readFile(mcpConfigPath(scope, workspacePath), 'utf8')) as Record<string, unknown>
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return {}
    if (error instanceof SyntaxError) throw new Error('MCP 配置不是有效 JSON。')
    throw error
  }
}

async function writeMcpConfig(scope: McpScope, workspacePath: string, config: Record<string, unknown>): Promise<void> {
  const filePath = mcpConfigPath(scope, workspacePath)
  const temporary = `${filePath}.tmp-${crypto.randomUUID()}`
  await mkdir(path.dirname(filePath), { recursive: true })
  await writeFile(temporary, `${JSON.stringify(config, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 })
  await rename(temporary, filePath)
  await chmod(filePath, 0o600)
}

function serverConfig(scopeConfig: Record<string, unknown>): Record<string, unknown> {
  const servers = scopeConfig.mcpServers
  return isRecord(servers) ? servers : {}
}

function normalizeScope(scope: McpScope): McpScope {
  return scope === 'user' ? 'user' : 'project'
}

function normalizeServerName(name: string): string {
  const normalized = name.trim()
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/.test(normalized)) {
    throw new Error('MCP 名称只能使用英文、数字、点、下划线和连字符，且不超过 64 个字符。')
  }
  return normalized
}

const configTooLarge = (value: string) => value.length > 64 * 1024

export function validateMcpConfig(config: unknown): asserts config is Record<string, unknown> {
  if (!isRecord(config)) throw new Error('MCP 配置必须是一个 JSON 对象。')
  if ('mcpServers' in config) throw new Error('请填写单个连接配置，不要包裹 mcpServers。')
  const stdio = typeof config.command === 'string' && config.command.trim().length > 0
  const remote = typeof config.url === 'string' && config.url.trim().length > 0
  if (!stdio && !remote) throw new Error('MCP 配置必须包含 command 或 url。')
  if (configTooLarge(JSON.stringify(config))) throw new Error('MCP 配置过大。')
}

export async function saveMcpServer(workspacePath: string, input: McpServerInput): Promise<void> {
  const name = normalizeServerName(input.name)
  const scope = normalizeScope(input.scope)
  if (configTooLarge(input.config)) throw new Error('MCP 配置过大。')
  let parsed: unknown
  try {
    parsed = JSON.parse(input.config)
  } catch {
    throw new Error('MCP 配置不是有效 JSON。')
  }
  validateMcpConfig(parsed)
  const scopeConfig = await readMcpConfig(scope, workspacePath)
  const servers = serverConfig(scopeConfig)
  const config = restoreSecrets(parsed, servers[name]) as Record<string, unknown>
  if (hasSecretPlaceholder(config)) throw new Error('凭据占位符没有原值可恢复，请输入新凭据或删除该字段。')
  if (input.enabled) delete config.disabled
  else config.disabled = true
  scopeConfig.mcpServers = { ...servers, [name]: config }
  await writeMcpConfig(scope, workspacePath, scopeConfig)
}

export function applyMcpCredential(config: Record<string, unknown>, credential: McpCredentialConfigurationInput['credential']): Record<string, unknown> {
  const name = credential.name.trim()
  const value = credential.value.trim()
  if (!name) throw new Error('请输入凭据字段名称。')
  if (!value) throw new Error('请输入访问密钥或 Token。')
  const next = structuredClone(config)
  if (credential.kind === 'env') {
    const env = isRecord(next.env) ? next.env : {}
    env[name] = value
    next.env = env
  } else if (credential.kind === 'header') {
    const headers = isRecord(next.headers) ? next.headers : {}
    headers[name] = `${credential.prefix || ''}${value}`
    next.headers = headers
  } else {
    next.auth_token = value
  }
  if (hasRedactedValue(next)) throw new Error('仍有其他脱敏字段，请在 JSON 高级编辑中补齐。')
  return next
}

export async function configureMcpCredential(workspacePath: string, input: McpCredentialConfigurationInput): Promise<void> {
  let parsed: unknown
  try {
    parsed = JSON.parse(input.config)
  } catch {
    throw new Error('MCP 连接配置不是有效 JSON。')
  }
  validateMcpConfig(parsed)
  const config = applyMcpCredential(parsed, input.credential)
  await saveMcpServer(workspacePath, { ...input, config: `${JSON.stringify(config, null, 2)}\n` })
}

export async function setMcpServerEnabled(
  workspacePath: string,
  name: string,
  scope: McpScope,
  enabled: boolean,
): Promise<void> {
  const normalizedScope = normalizeScope(scope)
  const scopeConfig = await readMcpConfig(normalizedScope, workspacePath)
  const servers = serverConfig(scopeConfig)
  const config = servers[String(name || '')]
  if (!isRecord(config)) throw new Error('MCP 连接器不存在。')
  const next = { ...config }
  if (enabled) delete next.disabled
  else next.disabled = true
  scopeConfig.mcpServers = { ...servers, [String(name)]: next }
  await writeMcpConfig(normalizedScope, workspacePath, scopeConfig)
}

export async function findCommand(command: string): Promise<string | undefined> {
  const candidates = [
    ...(process.env.PATH || '').split(path.delimiter).filter(Boolean).map((directory) => path.join(directory, command)),
    `/usr/local/bin/${command}`,
    `/opt/homebrew/bin/${command}`,
  ]
  for (const candidate of new Set(candidates)) {
    try {
      await access(candidate, constants.X_OK)
      return candidate
    } catch {
      continue
    }
  }
  return undefined
}

export async function getExternalCapabilities(workspacePath: string): Promise<ExternalCapabilities> {
  const [wechatIde, mcpServers] = await Promise.all([
    findCommand('wechatide'),
    readMcpServers(workspacePath),
  ])
  return {
    shell: true,
    fileEditing: true,
    browserControl: true,
    guiAutomation: process.platform === 'darwin',
    wechatCli: Boolean(wechatIde),
    wechatMcp: Boolean(wechatIde) && mcpServers.some((server) => server.name === 'wechatide' && server.enabled),
    mcpServers,
  }
}

export async function configureWechatMcp(
  executable: string,
  workspacePath: string,
  userDataPath: string,
  token: string,
): Promise<ExternalCapabilities> {
  const normalized = token.trim()
  if (!normalized) throw new Error('请输入微信开发者工具 MCP Token。')
  if (normalized.length > 4096) throw new Error('MCP Token 长度无效。')
  const wechatIde = await findCommand('wechatide')
  if (!wechatIde) throw new Error('未找到 wechatide，请先安装或修复微信开发者工具 CLI。')
  await execute('/usr/bin/security', [
    'add-generic-password', '-U',
    '-s', KEYCHAIN_SERVICE,
    '-a', KEYCHAIN_ACCOUNT,
    '-w', normalized,
  ])
  const bin = path.join(userDataPath, 'bin')
  await mkdir(bin, { recursive: true, mode: 0o700 })
  const wrapperPath = path.join(bin, 'wechatide-mcp')
  const wrapper = [
    '#!/bin/sh',
    'set -eu',
    `token=$(/usr/bin/security find-generic-password -s ${shellQuote(KEYCHAIN_SERVICE)} -a ${shellQuote(KEYCHAIN_ACCOUNT)} -w)`,
    `exec ${shellQuote(wechatIde)} mcp --token "$token"`,
    '',
  ].join('\n')
  await writeFile(wrapperPath, wrapper, { encoding: 'utf8', mode: 0o700 })
  await chmod(wrapperPath, 0o700)
  const config = JSON.stringify({ command: wrapperPath, args: [] })
  await runCli(executable, ['mcp', 'add-json', 'wechatide', config, '-s', 'user'], workspacePath)
  return getExternalCapabilities(workspacePath)
}

export async function testMcpServer(
  executable: string,
  workspacePath: string,
  name: string,
  scope: McpScope,
): Promise<McpTestResult> {
  try {
    const { stdout, stderr } = await runCli(executable, ['mcp', 'test', name, '-s', scope], workspacePath, 30_000)
    const detail = [stdout, stderr].filter(Boolean).join('\n').trim().slice(0, 4000)
    return { ok: true, detail: detail || '连接成功。', tools: parseMcpTools(detail), checkedAt: new Date().toISOString() }
  } catch (error) {
    const stderr = typeof error === 'object' && error !== null && 'stderr' in error
      ? String((error as { stderr: unknown }).stderr)
      : ''
    const detail = (stderr.trim() || (error instanceof Error ? error.message : '连接失败。')).slice(0, 1000)
    return { ok: false, detail, tools: [], checkedAt: new Date().toISOString() }
  }
}

export function parseMcpTools(detail: string): McpToolInfo[] {
  const lines = detail.split('\n')
  const marker = lines.findIndex((line) => line.trim() === 'Tools:')
  if (marker < 0) return []
  return lines.slice(marker + 1).flatMap((line) => {
    const match = line.match(/^ {4}(\S+)(?:\s+(.+))?$/)
    if (!match || line.trim().startsWith('●')) return []
    return [{ name: match[1], description: (match[2] || '').trim() }]
  })
}

export async function removeMcpServer(
  executable: string,
  workspacePath: string,
  name: string,
  scope: McpScope,
): Promise<ExternalCapabilities> {
  await runCli(executable, ['mcp', 'remove', name, '-s', scope], workspacePath)
  return getExternalCapabilities(workspacePath)
}
