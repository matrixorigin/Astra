'use client';

import { useCallback, useState } from 'react';
import { usePageVisit } from '@/hooks/use-page-visit';
import { useRouter } from 'next/navigation';
import {
  archiveChat as archiveChatRequest,
  clearArchivedChats as clearArchivedChatsRequest,
  deleteChat as deleteChatRequest,
} from '@/lib/api/chats';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';

type ActionOptions = {
  redirectHref?: string;
  redirectToChats?: boolean;
  replace?: boolean;
};

type UseChatLifecycleActionsOptions = {
  pageKey?: string;
  onError?: (message: string) => void;
};

function errorMessage(error: unknown, fallback: string) {
  return error instanceof Error ? error.message : fallback;
}

function navigateAfterChange(router: ReturnType<typeof useRouter>, options: ActionOptions) {
  const href = options.redirectHref || (options.redirectToChats ? '/chats' : null);
  if (!href) {
    router.refresh();
    return;
  }
  if (options.replace) router.replace(href);
  else router.push(href);
}

export function useChatLifecycleActions({
  pageKey,
  onError,
}: UseChatLifecycleActionsOptions = {}) {
  const router = useRouter();
  const captureVisit = usePageVisit(pageKey);
  const [busyChatId, setBusyChatId] = useState<string | null>(null);
  const [clearingArchived, setClearingArchived] = useState(false);

  const reportError = useCallback((message: string) => {
    if (onError) {
      onError(message);
      return;
    }
    window.alert(message);
  }, [onError]);

  const setArchived = useCallback(async (
    chatId: string,
    archived: boolean,
    options: ActionOptions = {},
  ) => {
    try {
      setBusyChatId(chatId);
      const isCurrent = captureVisit();
      const detail = await archiveChatRequest(chatId, archived);
      emitChatLifecycleChange({
        action: archived ? 'archive' : 'unarchive',
        chatId,
        // A new visit may already have observed a newer archive state.
        ...(isCurrent() ? { archivedAt: detail.chat.archivedAt ?? null } : {}),
      });
      if (isCurrent()) navigateAfterChange(router, options);
      return true;
    } catch (error) {
      reportError(errorMessage(error, 'Failed to update archive state.'));
      return false;
    } finally {
      setBusyChatId(null);
    }
  }, [reportError, router, captureVisit]);

  const permanentlyDelete = useCallback(async (
    chatId: string,
    options: ActionOptions = {},
  ) => {
    try {
      setBusyChatId(chatId);
      const isCurrent = captureVisit();
      await deleteChatRequest(chatId);
      emitChatLifecycleChange({ action: 'delete', chatId });
      if (isCurrent()) navigateAfterChange(router, options);
      return true;
    } catch (error) {
      reportError(errorMessage(error, 'Failed to delete chat.'));
      return false;
    } finally {
      setBusyChatId(null);
    }
  }, [reportError, router, captureVisit]);

  const clearArchived = useCallback(async (options: ActionOptions = {}) => {
    try {
      setClearingArchived(true);
      const isCurrent = captureVisit();
      const result = await clearArchivedChatsRequest();
      emitChatLifecycleChange({ action: 'clearArchived' });
      if (isCurrent()) navigateAfterChange(router, options);
      return result.deleted;
    } catch (error) {
      const detail = errorMessage(error, 'Failed to clear archived chats.');
      reportError(`${detail} Some chats may already have been deleted. Check the archive before retrying.`);
      return null;
    } finally {
      setClearingArchived(false);
    }
  }, [reportError, router, captureVisit]);

  return {
    busyChatId,
    clearingArchived,
    archive: (chatId: string, options?: ActionOptions) => setArchived(chatId, true, options),
    unarchive: (chatId: string, options?: ActionOptions) => setArchived(chatId, false, options),
    permanentlyDelete,
    clearArchived,
  };
}
