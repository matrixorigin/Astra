import { mkdir, readFile, rename, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'
import type { Workspace, WorkspaceInstructions } from '@shared/types'

export const WORKSPACE_INSTRUCTIONS_RELATIVE_PATH = path.join('.astra', 'instructions.md')
const MAX_INSTRUCTIONS_CHARS = 64_000

function instructionPath(workspace: Workspace): string {
  return path.join(workspace.path, WORKSPACE_INSTRUCTIONS_RELATIVE_PATH)
}

function validateInput(input: { content?: string; enabled?: boolean }): { content?: string; enabled?: boolean } {
  if (input.content !== undefined && (typeof input.content !== 'string' || input.content.length > MAX_INSTRUCTIONS_CHARS)) {
    throw new Error(`工作区指令不能超过 ${MAX_INSTRUCTIONS_CHARS.toLocaleString()} 个字符。`)
  }
  if (input.enabled !== undefined && typeof input.enabled !== 'boolean') throw new Error('工作区指令状态无效。')
  return input
}

export async function readWorkspaceInstructions(workspace: Workspace): Promise<WorkspaceInstructions> {
  if (workspace.available === false) throw new Error(`项目目录不存在：${workspace.path}`)
  const filePath = instructionPath(workspace)
  let exists = true
  let content = ''
  try {
    content = await readFile(filePath, 'utf8')
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
    exists = false
  }
  return {
    path: WORKSPACE_INSTRUCTIONS_RELATIVE_PATH,
    workspacePath: workspace.path,
    exists,
    enabled: workspace.instructionsEnabled !== false,
    content,
  }
}

export async function saveWorkspaceInstructions(
  workspace: Workspace,
  input: { content?: string; enabled?: boolean },
): Promise<WorkspaceInstructions> {
  const normalized = validateInput(input)
  if (workspace.available === false) throw new Error(`项目目录不存在：${workspace.path}`)
  if (normalized.content !== undefined) {
    const filePath = instructionPath(workspace)
    await mkdir(path.dirname(filePath), { recursive: true })
    const temporary = `${filePath}.astra-tmp-${process.pid}`
    await writeFile(temporary, normalized.content, 'utf8')
    await rename(temporary, filePath)
  }
  try {
    await stat(instructionPath(workspace))
  } catch {
    await mkdir(path.join(workspace.path, '.astra'), { recursive: true })
    await writeFile(instructionPath(workspace), '', 'utf8')
  }
  return {
    path: WORKSPACE_INSTRUCTIONS_RELATIVE_PATH,
    workspacePath: workspace.path,
    exists: true,
    enabled: normalized.enabled ?? workspace.instructionsEnabled !== false,
    content: normalized.content ?? await readFile(instructionPath(workspace), 'utf8'),
  }
}
