import type { CollaborationTask, Conversation } from '@shared/types'

export const COLLABORATION_RESTART_INTERRUPT_REASON = 'Astra Desktop 重启前，这次协作仍在运行。为避免重复执行，已标记停止，请确认后重试。'
export const COLLABORATION_QUEUE_INCOMPLETE_REASON = '协作队列状态不完整。为避免重复执行，已标记停止，请确认后重试。'

export interface CollaborationRecoveryPlan {
  resumeConversationIds: string[]
  interruptTasks: Array<{ taskId: string; reason: string }>
}

export function interruptRecoveredConversationRuntime(conversation: Conversation, now = new Date().toISOString()): boolean {
  let changed = false
  for (const message of conversation.messages) {
    if (message.status === 'streaming') {
      message.status = 'interrupted'
      changed = true
    }
    for (const tool of message.tools) {
      if (tool.status !== 'running') continue
      tool.status = 'failed'
      changed = true
    }
  }
  for (const checkpoint of conversation.checkpoints || []) {
    if (checkpoint.status !== 'running') continue
    const message = conversation.messages.find((item) => item.id === checkpoint.messageId)
    checkpoint.status = message?.status === 'completed' ? 'completed' : message?.status === 'failed' ? 'failed' : 'interrupted'
    checkpoint.updatedAt = now
    changed = true
  }
  return changed
}

/** Running work is never replayed; only persisted, not-yet-started queue entries resume. */
export function planCollaborationRecovery(
  conversations: readonly Conversation[],
  tasks: readonly CollaborationTask[],
): CollaborationRecoveryPlan {
  const resume = new Set<string>()
  const interruptTasks: CollaborationRecoveryPlan['interruptTasks'] = []
  for (const task of tasks) {
    if (task.status === 'running') {
      interruptTasks.push({ taskId: task.id, reason: COLLABORATION_RESTART_INTERRUPT_REASON })
      continue
    }
    if (task.status !== 'queued') continue
    const target = conversations.find((conversation) => conversation.id === task.targetConversationId)
    if (!target || target.archivedAt || target.resumeUnavailable) {
      interruptTasks.push({ taskId: task.id, reason: '目标对话当前无法恢复协作，请恢复目标后重试。' })
      continue
    }
    const queued = target.messages.some((message) => message.collaborationTaskId === task.id && message.status === 'queued')
    if (queued) resume.add(target.id)
    else interruptTasks.push({ taskId: task.id, reason: COLLABORATION_QUEUE_INCOMPLETE_REASON })
  }
  return { resumeConversationIds: [...resume], interruptTasks }
}
