import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, it } from 'vitest'
import { applyMcpCredential, configureMcpCredential, parseMcpServers, parseMcpTools, saveMcpServer, setMcpServerEnabled } from '../src/main/mcp'

describe('MCP configuration parsing', () => {
  it('lists server names and transports without exposing connection settings', () => {
    const servers = parseMcpServers({
      mcpServers: {
        wechatide: { command: '/usr/local/bin/wechatide', args: ['mcp', '--token', 'secret'] },
        docs: { type: 'streamable_http', url: 'https://example.invalid/mcp', headers: { authorization: 'secret' } },
        events: { type: 'sse', url: 'https://example.invalid/events' },
      },
    }, 'user')
    expect(servers.map(({ name, scope, transport, enabled, credentialsConfigured }) => ({ name, scope, transport, enabled, credentialsConfigured }))).toEqual([
      { name: 'wechatide', scope: 'user', transport: 'stdio', enabled: true, credentialsConfigured: true },
      { name: 'docs', scope: 'user', transport: 'http', enabled: true, credentialsConfigured: true },
      { name: 'events', scope: 'user', transport: 'sse', enabled: true, credentialsConfigured: false },
    ])
    expect(JSON.stringify(servers)).not.toContain('secret')
  })

  it('keeps disabled servers visible without exposing their credentials', () => {
    const servers = parseMcpServers({
      mcpServers: {
        paused: {
          type: 'streamable_http',
          url: 'https://example.invalid/mcp',
          auth_token: 'secret-token',
          disabled: true,
        },
      },
    }, 'project')
    expect(servers).toMatchObject([{ name: 'paused', enabled: false, credentialsConfigured: true }])
    expect(JSON.stringify(servers)).not.toContain('secret-token')
    expect(JSON.parse(servers[0].editableConfig)).toEqual({
      type: 'streamable_http',
      url: 'https://example.invalid/mcp',
      auth_token: '__ASTRA_SECRET__',
      disabled: true,
    })
  })

  it('redacts and restores inline credential arguments without hiding ordinary arguments', async () => {
    const workspacePath = await mkdtemp(path.join(os.tmpdir(), 'astra-mcp-inline-'))
    try {
      const config = {
        command: '/tmp/mcp',
        args: ['--token=inline-secret', '--mode', 'production', '--api-key=second-secret'],
      }
      await saveMcpServer(workspacePath, { name: 'inline', scope: 'project', config: JSON.stringify(config), enabled: true })
      const configFile = path.join(workspacePath, '.astra', 'mcp.json')
      const server = parseMcpServers(JSON.parse(await readFile(configFile, 'utf8')), 'project')[0]
      expect(server.credentialsConfigured).toBe(true)
      expect(server.editableConfig).not.toContain('inline-secret')
      expect(server.editableConfig).not.toContain('second-secret')
      expect(server.editableConfig).toContain('--mode')
      expect(server.editableConfig).toContain('production')

      await saveMcpServer(workspacePath, { name: 'inline', scope: 'project', config: server.editableConfig, enabled: true })
      const restored = JSON.parse(await readFile(configFile, 'utf8'))
      expect(restored.mcpServers.inline.args).toEqual(config.args)
    } finally {
      await rm(workspacePath, { recursive: true, force: true })
    }
  })

  it('marks redacted imported credentials as needing configuration', () => {
    const servers = parseMcpServers({
      mcpServers: {
        imported: { command: '/usr/local/bin/imported-mcp', env: { API_TOKEN: '<redacted>' }, disabled: true },
      },
    }, 'user')
    expect(servers[0]).toMatchObject({ enabled: false, credentialsConfigured: false, configurationRequired: true })
  })

  it('parses tools from MCP test output', () => {
    expect(parseMcpTools([
      '  ● Connected successfully (2 tools, uptime 0s)',
      '',
      '  Tools:',
      '    list_items List available items.',
      '    inspect_item Inspect one item.',
      '',
      '  ● Disconnected.',
    ].join('\n'))).toEqual([
      { name: 'list_items', description: 'List available items.' },
      { name: 'inspect_item', description: 'Inspect one item.' },
    ])
  })

  it('restores redacted credentials without returning plaintext configuration', async () => {
    const workspacePath = await mkdtemp(path.join(os.tmpdir(), 'astra-mcp-'))
    try {
      await saveMcpServer(workspacePath, {
        name: 'secure-server',
        scope: 'project',
        config: JSON.stringify({ type: 'streamable_http', url: 'https://example.invalid/mcp', auth_token: 'secret-token', disabled: false }),
        enabled: true,
      })
      const configFile = path.join(workspacePath, '.astra', 'mcp.json')
      const initialServer = parseMcpServers(JSON.parse(await readFile(configFile, 'utf8')), 'project')[0]
      expect(JSON.stringify(initialServer)).not.toContain('secret-token')

      await saveMcpServer(workspacePath, {
        name: 'secure-server',
        scope: 'project',
        config: JSON.stringify({ ...JSON.parse(initialServer.editableConfig), url: 'https://example.invalid/v2' }),
        enabled: true,
      })
      const raw = JSON.parse(await readFile(configFile, 'utf8')) as { mcpServers: Record<string, { url?: string; auth_token?: string; disabled?: boolean }> }
      expect(raw.mcpServers['secure-server']).toMatchObject({ url: 'https://example.invalid/v2', auth_token: 'secret-token' })

      await setMcpServerEnabled(workspacePath, 'secure-server', 'project', false)
      const afterDisable = JSON.parse(await readFile(configFile, 'utf8')) as { mcpServers: Record<string, { disabled?: boolean }> }
      expect(afterDisable.mcpServers['secure-server'].disabled).toBe(true)
    } finally {
      await rm(workspacePath, { recursive: true, force: true })
    }
  })

  it('ignores malformed configuration', () => {
    expect(parseMcpServers(null, 'project')).toEqual([])
    expect(parseMcpServers({ mcpServers: [] }, 'project')).toEqual([])
    expect(parseMcpServers({ mcpServers: { broken: null } }, 'project')).toEqual([])
  })

  it('injects credentials by environment, header, or auth_token without mutating the base config', () => {
    const base = { command: '/tmp/mcp', env: {}, headers: {} }
    expect(applyMcpCredential(base, { kind: 'env', name: 'API_KEY', value: 'secret' })).toMatchObject({ env: { API_KEY: 'secret' } })
    expect(applyMcpCredential(base, { kind: 'header', name: 'Authorization', value: 'secret', prefix: 'Bearer ' })).toMatchObject({ headers: { Authorization: 'Bearer secret' } })
    expect(applyMcpCredential(base, { kind: 'auth_token', name: 'auth_token', value: 'secret' })).toMatchObject({ auth_token: 'secret' })
    expect(base).toEqual({ command: '/tmp/mcp', env: {}, headers: {} })
    expect(() => applyMcpCredential(base, { kind: 'env', name: '', value: 'secret' })).toThrow('字段名称')
    expect(() => applyMcpCredential({ ...base, other: '<redacted>' }, { kind: 'env', name: 'API_KEY', value: 'secret' })).toThrow('其他脱敏字段')
  })

  it('saves guided credentials in a user-only configuration while redacting the reader', async () => {
    const workspacePath = await mkdtemp(path.join(os.tmpdir(), 'astra-mcp-guided-'))
    try {
      await configureMcpCredential(workspacePath, {
        name: 'guided',
        scope: 'project',
        enabled: true,
        config: JSON.stringify({ command: '/tmp/mcp', args: [] }),
        credential: { kind: 'env', name: 'API_TOKEN', value: 'dummy-secret' },
      })
      const configFile = path.join(workspacePath, '.astra', 'mcp.json')
      const raw = JSON.parse(await readFile(configFile, 'utf8'))
      expect(raw.mcpServers.guided.env.API_TOKEN).toBe('dummy-secret')
      expect(JSON.stringify(parseMcpServers(raw, 'project'))).not.toContain('dummy-secret')
    } finally {
      await rm(workspacePath, { recursive: true, force: true })
    }
  })
})
