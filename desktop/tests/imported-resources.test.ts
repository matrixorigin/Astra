import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { activateImportedResources, ensureImportedResourcesActivated, importCodexWorkspaceSkills, readImportedResourceInventory, resetImportedCodexResources } from '../src/main/imported-resources'

let root = ''
let snapshotRoot = ''
let stateRoot = ''
let codexHome = ''
const previousStateRoot = process.env.ASTRA_LOCAL_STATE_ROOT
const previousCodexHome = process.env.CODEX_HOME

async function writeJson(filePath: string, value: unknown): Promise<void> {
  await mkdir(path.dirname(filePath), { recursive: true })
  await writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, 'utf8')
}

describe('imported resource activation', () => {
  beforeEach(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), 'astra-imported-resources-'))
    snapshotRoot = path.join(root, 'snapshot')
    stateRoot = path.join(root, 'state')
    codexHome = path.join(root, 'codex-home')
    process.env.ASTRA_LOCAL_STATE_ROOT = stateRoot
    process.env.CODEX_HOME = codexHome
    await mkdir(snapshotRoot, { recursive: true })
    await mkdir(stateRoot, { recursive: true })
    await mkdir(codexHome, { recursive: true })
  })

  afterEach(async () => {
    if (previousStateRoot === undefined) delete process.env.ASTRA_LOCAL_STATE_ROOT
    else process.env.ASTRA_LOCAL_STATE_ROOT = previousStateRoot
    if (previousCodexHome === undefined) delete process.env.CODEX_HOME
    else process.env.CODEX_HOME = previousCodexHome
    await rm(root, { recursive: true, force: true })
  })

  it('registers skills in Astra storage, rewrites Codex paths, and preserves conflicts', async () => {
    await mkdir(path.join(snapshotRoot, 'skills', 'qa-skill'), { recursive: true })
    await writeFile(path.join(snapshotRoot, 'skills', 'qa-skill', 'SKILL.md'), `---\nname: qa-skill\ndescription: QA\n---\nRead ${codexHome}/reference.md and ~/.codex/notes.md.\n`, 'utf8')
    await mkdir(path.join(snapshotRoot, 'skills', 'conflict-skill'), { recursive: true })
    await writeFile(path.join(snapshotRoot, 'skills', 'conflict-skill', 'SKILL.md'), '---\nname: conflict-skill\ndescription: Imported\n---\nimported\n', 'utf8')
    await mkdir(path.join(stateRoot, 'skills', 'conflict-skill'), { recursive: true })
    await writeFile(path.join(stateRoot, 'skills', 'conflict-skill', 'SKILL.md'), '---\nname: conflict-skill\ndescription: Existing\n---\nexisting\n', 'utf8')
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { servers: {} })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), { plugins: {} })

    const result = await activateImportedResources(snapshotRoot, codexHome)

    expect(result.skills).toEqual({ total: 2, activated: 1, conflicts: ['conflict-skill'] })
    expect(await readFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'utf8')).toContain(snapshotRoot)
    expect(await readFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'utf8')).not.toContain(codexHome)
    expect(await readFile(path.join(stateRoot, 'skills', 'conflict-skill', 'SKILL.md'), 'utf8')).toContain('existing')
    expect(JSON.parse(await readFile(path.join(snapshotRoot, 'resources.json'), 'utf8'))).toMatchObject(result)
  })

  it('merges portable MCP servers and disables configurations that need credentials or Codex runtime', async () => {
    await mkdir(path.join(snapshotRoot, 'skills'), { recursive: true })
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), {
      servers: {
        portable: { url: 'http://127.0.0.1:9527/mcp', default_tools_approval_mode: 'prompt' },
        secure: { command: '/usr/local/bin/secure-mcp', env: { API_TOKEN: '<redacted>' } },
        bundled: { command: '/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl', env: {} },
      },
    })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), { plugins: {} })

    const result = await activateImportedResources(snapshotRoot, codexHome)
    const config = JSON.parse(await readFile(path.join(stateRoot, 'mcp.json'), 'utf8')) as { mcpServers: Record<string, { disabled?: boolean; url?: string; default_tools_approval_mode?: string }> }

    expect(result.mcpServers).toEqual({ total: 3, activated: 1, pending: ['secure', 'bundled'], conflicts: [] })
    expect(config.mcpServers.portable).toEqual({ url: 'http://127.0.0.1:9527/mcp' })
    expect(config.mcpServers.secure.disabled).toBe(true)
    expect(config.mcpServers.bundled.disabled).toBe(true)
  })

  it('reports built-in equivalents, unsupported plugins, and retained automations', async () => {
    await mkdir(path.join(snapshotRoot, 'skills'), { recursive: true })
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { servers: {} })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), {
      plugins: {
        'browser@openai-bundled': { enabled: true },
        'documents@openai-primary-runtime': { enabled: true },
      },
    })
    await writeJson(path.join(snapshotRoot, 'automations', 'weekly.json'), {
      id: 'weekly',
      name: 'Weekly QA',
      rrule: 'FREQ=WEEKLY',
      status: 'PAUSED',
      prompt: 'Run QA',
    })

    const result = await activateImportedResources(snapshotRoot, codexHome)
    const inventory = await readImportedResourceInventory(snapshotRoot)

    expect(result.plugins).toEqual({ total: 2, builtinEquivalent: 1, unsupported: 1 })
    expect(result.automations).toEqual({ total: 1, schedulable: 0 })
    expect(inventory.plugins.find((plugin) => plugin.id.startsWith('browser'))?.status).toBe('builtin_equivalent')
    expect(inventory.plugins.find((plugin) => plugin.id.startsWith('documents'))?.status).toBe('unsupported')
    expect(inventory.automations[0]).toMatchObject({ id: 'weekly', schedule: 'FREQ=WEEKLY', sourceStatus: 'PAUSED' })
  })

  it('keeps workspace skills in the matching Astra workspace without renaming them', async () => {
    const source = path.join(root, 'source-workspace')
    const destination = path.join(root, 'imported-workspace')
    await mkdir(path.join(source, '.agents', 'skills', 'workspace-skill'), { recursive: true })
    await writeFile(path.join(source, '.agents', 'skills', 'workspace-skill', 'SKILL.md'), `---\nname: workspace-skill\ndescription: Workspace only\n---\nRead ${codexHome}/workspace.md\n`, 'utf8')
    await mkdir(path.join(source, '.agents', 'skills', 'existing-skill'), { recursive: true })
    await writeFile(path.join(source, '.agents', 'skills', 'existing-skill', 'SKILL.md'), 'imported conflict\n', 'utf8')
    await mkdir(path.join(destination, '.astra', 'skills', 'existing-skill'), { recursive: true })
    await writeFile(path.join(destination, '.astra', 'skills', 'existing-skill', 'SKILL.md'), 'existing\n', 'utf8')

    await importCodexWorkspaceSkills(source, destination, snapshotRoot)
    await importCodexWorkspaceSkills(source, destination, snapshotRoot)

    expect(await readFile(path.join(destination, '.astra', 'skills', 'workspace-skill', 'SKILL.md'), 'utf8')).toContain('name: workspace-skill')
    expect(await readFile(path.join(destination, '.astra', 'skills', 'workspace-skill', 'SKILL.md'), 'utf8')).toContain(snapshotRoot)
    expect(await readFile(path.join(destination, '.astra', 'skills', 'existing-skill', 'SKILL.md'), 'utf8')).toBe('existing\n')
    expect(await readFile(path.join(source, '.agents', 'skills', 'workspace-skill', 'SKILL.md'), 'utf8')).toContain(codexHome)
    expect(JSON.parse(await readFile(path.join(destination, '.astra', 'codex-skills-import.json'), 'utf8'))).toMatchObject({ version: 1, imported: 1, conflicts: ['existing-skill'] })
  })

  it('does not create an empty workspace just to record that no skills were found', async () => {
    const source = path.join(root, 'empty-source')
    const destination = path.join(root, 'empty-destination')
    await mkdir(source, { recursive: true })
    await importCodexWorkspaceSkills(source, destination, snapshotRoot)
    await expect(readFile(path.join(destination, '.astra', 'codex-skills-import.json'), 'utf8')).rejects.toThrow()
  })

  it('removes only resources owned by the Codex importer', async () => {
    await mkdir(path.join(stateRoot, 'skills', 'qa-skill'), { recursive: true })
    await mkdir(path.join(stateRoot, 'skills', 'user-skill'), { recursive: true })
    await writeJson(path.join(stateRoot, 'codex-imported-skills.json'), { version: 1, targets: { 'qa-skill': '/snapshot/skills/qa-skill' } })
    await writeJson(path.join(stateRoot, 'codex-imported-mcp.json'), { version: 1, names: ['portable'] })
    await writeJson(path.join(stateRoot, 'mcp.json'), {
      mcpServers: {
        portable: { url: 'http://127.0.0.1:9527/imported' },
        personal: { url: 'http://127.0.0.1:9527/personal' },
      },
    })

    await resetImportedCodexResources()
    await expect(readFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'utf8')).rejects.toThrow()
    expect(JSON.parse(await readFile(path.join(stateRoot, 'mcp.json'), 'utf8'))).toEqual({
      mcpServers: { personal: { url: 'http://127.0.0.1:9527/personal' } },
    })
    await expect(readFile(path.join(stateRoot, 'codex-imported-skills.json'), 'utf8')).rejects.toThrow()
    await expect(readFile(path.join(stateRoot, 'codex-imported-mcp.json'), 'utf8')).rejects.toThrow()
  })

  it('activates an existing snapshot once during startup', async () => {
    await mkdir(path.join(snapshotRoot, 'skills', 'qa-skill'), { recursive: true })
    await writeFile(path.join(snapshotRoot, 'skills', 'qa-skill', 'SKILL.md'), '---\nname: qa-skill\ndescription: QA\n---\nbody\n', 'utf8')
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { servers: {} })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), { plugins: {} })

    await ensureImportedResourcesActivated(snapshotRoot, codexHome)
    await writeFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'user edited\n', 'utf8')
    await ensureImportedResourcesActivated(snapshotRoot, codexHome)

    expect(await readFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'utf8')).toBe('user edited\n')
  })

  it('does not activate or rewrite resource categories that were not selected', async () => {
    await mkdir(path.join(snapshotRoot, 'skills', 'qa-skill'), { recursive: true })
    await writeFile(path.join(snapshotRoot, 'skills', 'qa-skill', 'SKILL.md'), 'name: qa-skill\n', 'utf8')
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { servers: { portable: { url: 'http://127.0.0.1:9527/mcp' } } })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), { plugins: {} })

    const result = await activateImportedResources(snapshotRoot, codexHome, { automations: false, memories: false, skills: false, mcpServers: false, plugins: false })
    expect(result.skills).toEqual({ total: 0, activated: 0, conflicts: [] })
    expect(result.mcpServers).toEqual({ total: 0, activated: 0, pending: [], conflicts: [] })
    expect(result.plugins.total).toBe(0)
    expect(result.automations.total).toBe(0)
    await expect(readFile(path.join(stateRoot, 'mcp.json'), 'utf8')).rejects.toThrow()
    await expect(readFile(path.join(stateRoot, 'skills', 'qa-skill', 'SKILL.md'), 'utf8')).rejects.toThrow()
  })

  it('activates portable plugin resources and reports capability-level diagnostics', async () => {
    await mkdir(path.join(snapshotRoot, 'skills'), { recursive: true })
    const plugin = async (name: string, manifest: Record<string, unknown>) => {
      const directory = path.join(snapshotRoot, 'plugins', 'market', name, '1.0.0')
      await mkdir(path.join(directory, '.codex-plugin'), { recursive: true })
      await writeJson(path.join(directory, '.codex-plugin', 'plugin.json'), { name, version: '1.0.0', ...manifest })
      return directory
    }
    const visual = await plugin('visual', { skills: './skills/', apps: './.app.json' })
    await mkdir(path.join(visual, 'skills', 'visualize'), { recursive: true })
    await writeFile(path.join(visual, 'skills', 'visualize', 'SKILL.md'), 'name: visualize\n', 'utf8')
    const portable = await plugin('portable', { skills: './skills/' })
    await mkdir(path.join(portable, 'skills', 'review'), { recursive: true })
    await writeFile(path.join(portable, 'skills', 'review', 'SKILL.md'), 'name: review\n', 'utf8')
    const secure = await plugin('secure', { mcpServers: './.mcp.json' })
    await writeJson(path.join(secure, '.mcp.json'), {
      mcpServers: { secureServer: { command: '/usr/bin/secure', env: { TOKEN: '<redacted>' } } },
    })
    await plugin('hooks-only', { hooks: { Stop: [] } })
    await writeJson(path.join(snapshotRoot, 'mcp-servers.json'), { servers: {} })
    await writeJson(path.join(snapshotRoot, 'plugin-config.json'), {
      plugins: {
        'visual@market': { enabled: true },
        'portable@market': { enabled: true },
        'secure@market': { enabled: true },
        'hooks-only@market': { enabled: false },
        'browser@openai-bundled': { enabled: true },
      },
    })

    const result = await activateImportedResources(snapshotRoot, codexHome)
    const inventory = await readImportedResourceInventory(snapshotRoot)

    expect(result.skills).toEqual({ total: 2, activated: 2, conflicts: [] })
    expect(result.mcpServers).toEqual({ total: 1, activated: 0, pending: ['secure:secureServer'], conflicts: [] })
    expect(result.plugins).toEqual({ total: 5, builtinEquivalent: 1, unsupported: 1, ready: 1, needsSetup: 1, partial: 1 })
    expect(inventory.plugins.find((plugin) => plugin.id === 'visual@market')).toMatchObject({ status: 'partial', version: '1.0.0' })
    expect(inventory.plugins.find((plugin) => plugin.id === 'portable@market')).toMatchObject({ status: 'ready' })
    expect(inventory.plugins.find((plugin) => plugin.id === 'secure@market')).toMatchObject({ status: 'needs_setup' })
    expect(inventory.plugins.find((plugin) => plugin.id === 'hooks-only@market')).toMatchObject({ status: 'unsupported' })
    expect(inventory.plugins.find((plugin) => plugin.id === 'visual@market')?.checks).toEqual(expect.arrayContaining([
      expect.objectContaining({ capability: 'skills', status: 'ready' }),
      expect.objectContaining({ capability: 'apps', status: 'unsupported' }),
    ]))
    expect(await readFile(path.join(stateRoot, 'skills', 'visualize', 'SKILL.md'), 'utf8')).toBe('name: visualize\n')
    expect(await readFile(path.join(stateRoot, 'skills', 'review', 'SKILL.md'), 'utf8')).toBe('name: review\n')
  })
})
