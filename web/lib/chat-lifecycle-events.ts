export type ChatLifecycleEventDetail =
  | { action: 'create'; chatId: string; background?: { href: string; started: boolean } }
  | { action: 'move'; chatId: string }
  | { action: 'delete'; chatId: string }
  | { action: 'archive' | 'unarchive'; chatId: string; archivedAt?: string | null }
  | { action: 'clearArchived'; deleted: number | null };

const CHAT_LIFECYCLE_EVENT = 'astra:chat-lifecycle';

// A retained page unsubscribes while hidden. One counter detects missed
// changes without keeping chat IDs or conversation data in a global cache.
let archiveRevision = 0;

export function getArchiveRevision() {
  return archiveRevision;
}

export function emitChatLifecycleChange(detail: ChatLifecycleEventDetail) {
  if (typeof window === 'undefined') {
    return;
  }
  if (detail.action === 'archive' || detail.action === 'unarchive' || detail.action === 'delete' ||
      (detail.action === 'clearArchived' && detail.deleted !== 0)) {
    archiveRevision++;
  }
  window.dispatchEvent(new CustomEvent<ChatLifecycleEventDetail>(CHAT_LIFECYCLE_EVENT, { detail }));
}

export function subscribeChatLifecycleChange(
  listener: (detail: ChatLifecycleEventDetail) => void,
) {
  if (typeof window === 'undefined') {
    return () => {};
  }

  const handler = (event: Event) => {
    listener((event as CustomEvent<ChatLifecycleEventDetail>).detail);
  };
  window.addEventListener(CHAT_LIFECYCLE_EVENT, handler);
  return () => window.removeEventListener(CHAT_LIFECYCLE_EVENT, handler);
}
