import { chmod, mkdir, unlink, writeFile } from 'node:fs/promises'
import net from 'node:net'
import path from 'node:path'
import type { CollaborationTask, Conversation, ConversationReference } from '@shared/types'

export const MAX_COLLABORATION_DEPTH = 3
export const MAX_COLLABORATION_INSTRUCTION_CHARS = 12_000
const MAX_SOCKET_FRAME_CHARS = 64 * 1024

export type CollaborationCommand = 'list' | 'read' | 'send' | 'status'

export interface CollaborationRequest {
  originConversationId: string
  sessionToken: string
  command: CollaborationCommand
  args: string[]
  requestId: string
}

type CollaborationHandler = (request: CollaborationRequest) => Promise<unknown>

export function collaborationInstructions(): string {
  return [
    '<conversation_collaboration>',
    '当前工作区的其他对话可以通过本机协作命令读取或派发任务。仅在用户明确要求了解其他对话、协作或派发时使用，不要自行互派。',
    '命令：node "$ASTRA_DESKTOP_COLLABORATION_CLI" list',
    '读取：node "$ASTRA_DESKTOP_COLLABORATION_CLI" read <conversationId>',
    '派发：node "$ASTRA_DESKTOP_COLLABORATION_CLI" send <conversationId> <instruction>',
    '查询派发结果：node "$ASTRA_DESKTOP_COLLABORATION_CLI" status <taskId>',
    '派发前先 list 确认目标。目标忙碌时会排队，禁止向自己或不同工作区派发，最多三层协作。完成后向用户报告 taskId 和状态。',
    '</conversation_collaboration>',
  ].join('\n')
}

export function referencedConversationsPrompt(references: readonly ConversationReference[], prompt: string): string {
  const context = references.map((reference) => [
    `会话：${reference.title}`,
    `工作区：${reference.workspaceName}`,
    `来源更新时间：${reference.sourceUpdatedAt}`,
    reference.summary,
  ].join('\n')).join('\n\n')
  return [
    '以下是你主动加入当前对话的其他会话最新摘要。把它们作为协作上下文，不要假设已读取完整原文。',
    '<referenced_conversations>',
    context,
    '</referenced_conversations>',
    '<new_user_message>',
    prompt,
    '</new_user_message>',
  ].join('\n')
}

export function collaborationInstructionPrompt(task: CollaborationTask, originTitle: string): string {
  const escape = (value: string) => value.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;')
  return [
    `对话“${escape(originTitle)}”向你派发了一个协作任务。请独立完成任务；结果会自动回传，不需要再次调用协作命令回复来源。`,
    `<collaboration_task id="${escape(task.id)}" depth="${task.depth}">`,
    escape(task.instruction),
    '</collaboration_task>',
  ].join('\n')
}

export function collaborationContinuationPrompt(task: CollaborationTask, targetTitle: string, prompt: string): string {
  return [
    '用户已主动把一次完成的协作结果交给你审阅。请评价结果、指出问题并继续完成必要工作，不要再次调用协作命令回复来源。',
    `<collaboration_review task="${task.id}" target="${targetTitle}">`,
    `<original_instruction>${task.instruction}</original_instruction>`,
    `<result>${task.result || task.error || '目标对话已完成，但没有文字结果。'}</result>`,
    `<user_request>${prompt}</user_request>`,
    '</collaboration_review>',
  ].join('\n')
}

export function validateCollaborationDispatch(
  origin: Conversation | undefined,
  target: Conversation | undefined,
  instruction: string,
  tasks: readonly CollaborationTask[],
): number {
  if (!origin || !target) throw new Error('来源或目标对话不存在。')
  if (origin.id === target.id) throw new Error('不能向当前对话自己派发任务。')
  if (origin.workspaceId !== target.workspaceId) throw new Error('只能在同一工作区内派发任务。')
  if (target.archivedAt) throw new Error('请先恢复目标对话，再派发任务。')
  if (target.subagent || target.sideTask) throw new Error('侧边任务和子智能体不能作为派发目标。')
  if (target.resumeUnavailable) throw new Error('目标对话当前无法续聊。')
  const normalized = instruction.trim()
  if (!normalized) throw new Error('派发内容不能为空。')
  if (normalized.length > MAX_COLLABORATION_INSTRUCTION_CHARS) throw new Error('派发内容不能超过 12000 个字符。')
  const originDepth = tasks.filter((task) => task.targetConversationId === origin.id && task.status !== 'failed' && task.status !== 'interrupted')
    .reduce((depth, task) => Math.max(depth, task.depth), 0)
  if (originDepth + 1 > MAX_COLLABORATION_DEPTH) throw new Error('协作最多支持三层，请在原对话中直接继续。')
  return originDepth + 1
}

export function conversationReadout(conversation: Conversation, running: boolean, limit = 24) {
  const messages = conversation.messages.slice(-Math.max(1, Math.min(100, limit))).map((message) => ({
    id: message.id,
    role: message.role,
    status: message.status,
    createdAt: message.createdAt,
    collaborationTaskId: message.collaborationTaskId,
    text: message.text.slice(0, 4_000),
    tools: message.tools.map((tool) => ({ name: tool.name, status: tool.status, description: tool.description.slice(0, 500) })),
  }))
  return {
    conversationId: conversation.id,
    workspaceId: conversation.workspaceId,
    title: conversation.title,
    updatedAt: conversation.updatedAt,
    running,
    archived: Boolean(conversation.archivedAt),
    messages,
    truncated: conversation.messages.length > messages.length,
  }
}

export function conversationListItem(conversation: Conversation, running: boolean) {
  const latest = conversation.messages.at(-1)
  return {
    conversationId: conversation.id,
    workspaceId: conversation.workspaceId,
    title: conversation.title,
    updatedAt: conversation.updatedAt,
    running,
    archived: Boolean(conversation.archivedAt),
    latest: latest ? {
      role: latest.role,
      status: latest.status,
      text: latest.text.slice(0, 240),
    } : null,
  }
}

export class ConversationCollaborationServer {
  private server: net.Server | null = null

  constructor(
    readonly socketPath: string,
    private readonly handler: CollaborationHandler,
    private readonly onError: (error: Error) => void = () => undefined,
  ) {}

  async start(): Promise<void> {
    if (this.server) return
    await mkdir(path.dirname(this.socketPath), { recursive: true })
    await unlink(this.socketPath).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error
    })
    const server = net.createServer((socket) => {
      let buffer = ''
      socket.setEncoding('utf8')
      socket.on('data', (chunk: string) => {
        buffer += chunk
        if (buffer.length > MAX_SOCKET_FRAME_CHARS) {
          socket.end(`${JSON.stringify({ ok: false, error: '协作请求过大。' })}\n`)
          return
        }
        const newline = buffer.indexOf('\n')
        if (newline < 0) return
        const line = buffer.slice(0, newline)
        buffer = ''
        void this.handle(line).then((response) => socket.end(`${JSON.stringify(response)}\n`))
      })
      socket.on('error', () => undefined)
    })
    this.server = server
    server.on('error', this.onError)
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(this.socketPath, () => resolve())
    }).catch(async (error) => {
      this.server = null
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()))
      await unlink(this.socketPath).catch(() => undefined)
      throw error
    })
    try {
      await chmod(this.socketPath, 0o600)
    } catch (error) {
      this.server = null
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()))
      await unlink(this.socketPath).catch(() => undefined)
      throw error
    }
  }

  private async handle(line: string): Promise<{ ok: boolean; data?: unknown; error?: string }> {
    try {
      const request = JSON.parse(line) as CollaborationRequest
      if (!request.originConversationId || !request.sessionToken || !request.command || !Array.isArray(request.args)) throw new Error('协作请求格式不正确。')
      return { ok: true, data: await this.handler(request) }
    } catch (error) {
      return { ok: false, error: error instanceof Error ? error.message : String(error) }
    }
  }

  async stop(): Promise<void> {
    const server = this.server
    this.server = null
    if (server) await new Promise<void>((resolve) => server.close(() => resolve()))
    await unlink(this.socketPath).catch(() => undefined)
  }
}

const CLI_SOURCE = String.raw`#!/usr/bin/env node
const net = require('node:net')
const { randomUUID } = require('node:crypto')

const socketPath = process.env.ASTRA_DESKTOP_COLLABORATION_SOCKET
const originConversationId = process.env.ASTRA_DESKTOP_CONVERSATION_ID
const sessionToken = process.env.ASTRA_DESKTOP_COLLABORATION_TOKEN
const [command, ...args] = process.argv.slice(2)
if (!socketPath || !originConversationId || !sessionToken || !command) {
  console.error('缺少协作命令或当前对话环境。')
  process.exit(1)
}
const request = { originConversationId, sessionToken, command, args, requestId: randomUUID() }
const socket = net.createConnection(socketPath)
let buffer = ''
socket.setEncoding('utf8')
socket.on('connect', () => socket.write(JSON.stringify(request) + '\n'))
socket.on('data', (chunk) => { buffer += chunk })
socket.setTimeout(10_000, () => {
  console.error('协作服务响应超时。')
  socket.destroy()
  process.exitCode = 1
})
socket.on('error', (error) => {
  console.error(error.message)
  process.exitCode = 1
})
socket.on('close', () => {
  try {
    const response = JSON.parse(buffer)
    if (response.ok) console.log(JSON.stringify(response.data, null, 2))
    else {
      console.error(response.error || '协作请求失败。')
      process.exitCode = 1
    }
  } catch {
    console.error('协作服务返回了无效响应。')
    process.exitCode = 1
  }
})
`

export async function ensureCollaborationCli(userDataPath: string): Promise<string> {
  const directory = path.join(userDataPath, 'bin')
  const file = path.join(directory, 'conversation-collaboration.cjs')
  await mkdir(directory, { recursive: true, mode: 0o700 })
  await writeFile(file, CLI_SOURCE, { encoding: 'utf8', mode: 0o700 })
  await chmod(file, 0o700)
  return file
}
