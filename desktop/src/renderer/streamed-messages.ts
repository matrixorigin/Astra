import type { AstraEvent, DesktopSnapshot } from '@shared/types'

export function acceptSnapshot(current: DesktopSnapshot | null, incoming: DesktopSnapshot): DesktopSnapshot {
  return current && (current.revision ?? 0) > (incoming.revision ?? 0) ? current : incoming
}

export function applyMessageDelta(current: DesktopSnapshot | null, event: AstraEvent): DesktopSnapshot | null {
  const delta = event.messageDelta
  if (!current || !delta || (current.revision ?? 0) >= delta.revision) return current
  if (event.conversationId !== current.settings.activeConversationId) return current

  const conversation = current.conversations.find((item) => item.id === event.conversationId)
  const message = conversation?.messages.find((item) => item.id === delta.messageId)
  if (!conversation || !message) return current
  let text = message.text
  let steps = delta.steps ?? message.steps
  if (delta.stepId) {
    const step = steps?.find((item) => item.id === delta.stepId)
    if (!step || (step.detail || '').length < delta.offset) return current
    steps = steps?.map((item) => item === step
      ? { ...item, detail: appendAt(step.detail || '', delta.offset, delta.text) }
      : item)
  } else {
    if (text.length < delta.offset) return current
    text = appendAt(text, delta.offset, delta.text)
  }
  return {
    ...current,
    revision: delta.revision,
    quietConversationIds: current.quietConversationIds?.filter((id) => id !== conversation.id),
    conversations: current.conversations.map((item) => item === conversation
      ? {
          ...item,
          updatedAt: delta.updatedAt,
          messages: item.messages.map((entry) => entry === message ? { ...entry, text, steps, status: 'streaming' } : entry),
        }
      : item),
  }
}

function appendAt(current: string, offset: number, text: string): string {
  return current + text.slice(current.length - offset)
}
