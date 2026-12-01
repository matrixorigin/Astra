import type { ChatMessage, Conversation, FileAttachment } from '@shared/types'

export type ConversationExportFormat = 'markdown' | 'json'

export type BranchAction = 'branch' | 'resend' | 'regenerate' | 'checkpoint'

export type BranchPlan = {
  action: BranchAction
  messages: ChatMessage[]
  prompt?: string
  attachments?: FileAttachment[]
  titlePrefix: string
}

export function branchHistory(parent: Conversation, messageId: string): ChatMessage[] {
  const index = parent.messages.findIndex((message) => message.id === messageId)
  if (index < 0) throw new Error('Message not found.')
  return cloneMessages(parent.messages.slice(0, index + 1))
}

export function planConversationBranch(
  parent: Conversation,
  messageId: string,
  action: 'branch',
): BranchPlan
export function planConversationBranch(
  parent: Conversation,
  messageId: string,
  action: 'resend' | 'regenerate',
  promptOverride: string,
): BranchPlan
export function planConversationBranch(
  parent: Conversation,
  messageId: string,
  action: BranchAction,
  promptOverride?: string,
): BranchPlan {
  const index = parent.messages.findIndex((message) => message.id === messageId)
  if (index < 0) throw new Error('Message not found.')
  const message = parent.messages[index]

  if (action === 'branch') {
    if (message.role === 'system' || message.status === 'queued' || message.status === 'streaming') {
      throw new Error('This message cannot start a branch.')
    }
    return { action, messages: cloneMessages(parent.messages.slice(0, index + 1)), titlePrefix: '分支' }
  }

  if (action === 'resend') {
    if (message.role !== 'user' || message.status === 'queued' || message.status === 'streaming') {
      throw new Error('Only completed user messages can be edited and resent.')
    }
    const prompt = (promptOverride ?? message.text).trim()
    const attachments = cloneAttachments(message.attachments || [])
    if (!prompt && attachments.length === 0) throw new Error('Resent message cannot be empty.')
    return {
      action,
      messages: cloneMessages(parent.messages.slice(0, index)),
      prompt,
      ...(attachments.length ? { attachments } : {}),
      titlePrefix: '编辑重发',
    }
  }

  if (message.role !== 'assistant' || message.status === 'streaming') {
    throw new Error('Only an assistant answer can be regenerated.')
  }
  const previousUser = [...parent.messages.slice(0, index)].reverse()
    .find((entry) => entry.role === 'user' && entry.status !== 'queued' && entry.status !== 'streaming')
  if (!previousUser) throw new Error('No original user message was found for this answer.')
  const prompt = (promptOverride ?? previousUser.text).trim()
  const attachments = cloneAttachments(previousUser.attachments || [])
  if (!prompt && attachments.length === 0) throw new Error('Original message cannot be empty.')
  return {
    action,
    messages: cloneMessages(parent.messages.slice(0, index)),
    prompt,
    ...(attachments.length ? { attachments } : {}),
    titlePrefix: '重新生成',
  }
}

export function planConversationCheckpoint(parent: Conversation, messageId: string): BranchPlan {
  const assistantIndex = parent.messages.findIndex((message) => message.id === messageId && message.role === 'assistant')
  if (assistantIndex < 0 || parent.messages[assistantIndex].status === 'streaming') {
    throw new Error('没有找到可恢复的任务检查点。')
  }
  const previousUser = [...parent.messages.slice(0, assistantIndex)].reverse()
    .find((message) => message.role === 'user' && message.status !== 'queued' && message.status !== 'streaming')
  const promptIndex = previousUser ? parent.messages.indexOf(previousUser) : -1
  if (promptIndex < 0) throw new Error('检查点缺少原始任务消息。')
  return {
    action: 'checkpoint',
    messages: cloneMessages(parent.messages.slice(0, promptIndex + 1)),
    titlePrefix: '检查点',
  }
}

export function branchTitle(parentTitle: string, plan: BranchPlan): string {
  const source = parentTitle.length > 30 ? `${parentTitle.slice(0, 30)}…` : parentTitle
  return `${plan.titlePrefix} · ${source}`
}

export function applyConversationResend(
  conversation: Conversation,
  plan: BranchPlan,
  runtimeId?: string,
): { prompt: string; attachments: FileAttachment[] } {
  conversation.messages = plan.messages
  conversation.runtimeId = runtimeId
  conversation.context = undefined
  conversation.contextSeeded = false
  conversation.branchSeed = true
  if (plan.messages.length === 0) conversation.workspaceContextSeeded = false
  conversation.resumeUnavailable = false
  return { prompt: plan.prompt || '', attachments: plan.attachments || [] }
}

export function conversationExportFileName(
  conversation: Pick<Conversation, 'title' | 'updatedAt'>,
  format: ConversationExportFormat,
  now = new Date(),
): string {
  const safeTitle = conversation.title.replace(/[\\/:*?"<>|\s]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 48) || 'conversation'
  const stamp = now.toISOString().slice(0, 10)
  return `${safeTitle}-${stamp}.${format}`
}

function cloneMessages(messages: ChatMessage[]): ChatMessage[] {
  return structuredClone(messages)
}

function cloneAttachments(attachments: FileAttachment[]): FileAttachment[] {
  return structuredClone(attachments)
}

function messageHeading(message: ChatMessage, index: number): string {
  const role = message.role === 'user' ? '用户' : message.role === 'assistant' ? '助手' : '系统'
  const status = message.status ? ` · ${message.status}` : ''
  return `${index + 1}. ${role} · ${message.createdAt}${status}`
}

function codeFence(text: string): string {
  const longest = [...text.matchAll(/`+/g)].reduce((max, match) => Math.max(max, match[0].length), 2)
  return '`'.repeat(Math.max(3, longest + 1))
}

function codeLanguage(text: string): string {
  const match = text.trimStart().match(/^`{3,}\s*([^\s`]*)/)
  return match?.[1] || 'text'
}

export function conversationToMarkdown(conversation: Conversation): string {
  const details = [
    `- Workspace ID：${conversation.workspaceId}`,
    `- Model：${conversation.model}`,
    `- Created：${conversation.createdAt}`,
    `- Updated：${conversation.updatedAt}`,
    ...(conversation.source ? [`- Source：${conversation.source}`] : []),
  ]
  const messages = conversation.messages.map((message, index) => {
    const sections = [
      `## ${messageHeading(message, index)}`,
      message.text ? `${codeFence(message.text)}${codeLanguage(message.text)}\n${message.text}\n${codeFence(message.text)}` : null,
      message.attachments?.length ? `附件：${message.attachments.map((attachment) => attachment.name).join('、')}` : null,
      message.tools.length ? `工具：${message.tools.map((tool) => `${tool.name}（${tool.status}）`).join('、')}` : null,
      message.usage ? `Token：输入 ${message.usage.input}，输出 ${message.usage.output}` : null,
    ].filter(Boolean)
    return sections.join('\n\n')
  })
  return `# ${conversation.title}\n\n${details.join('\n')}\n\n## Messages\n\n${messages.join('\n\n')}\n`
}

export function conversationToJson(conversation: Conversation, exportedAt = new Date()): string {
  return `${JSON.stringify({
    version: 1,
    exportedAt: exportedAt.toISOString(),
    conversation,
  }, null, 2)}\n`
}
