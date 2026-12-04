import type { Conversation } from '@shared/types'

export function snapshotConversations(
  conversations: Conversation[],
  activeConversationId: string | null,
  include: (conversation: Conversation) => boolean = () => false,
): Conversation[] {
  return conversations.map((conversation) => {
    const firstMessage = conversation.messages.find((message) => message.role === 'user') || conversation.messages[0]
    const summary: Conversation = {
      ...conversation,
      messages: conversation.id === activeConversationId || include(conversation) ? conversation.messages : [],
      messageCount: conversation.messages.length,
      preview: firstMessage?.text.replace(/\s+/g, ' ').slice(0, 180) || '',
      collaborationNoticeIds: conversation.messages
        .filter((message) => message.role === 'system' && message.status === 'completed' && message.text.startsWith('协作回传'))
        .map((message) => message.id),
    }
    return summary
  })
}
