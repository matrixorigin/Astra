'use client';

import { useCallback, useState } from 'react';
import { useRouter } from 'next/navigation';
import {
  archiveChat as archiveChatRequest,
  clearArchivedChats as clearArchivedChatsRequest,
  deleteChat as deleteChatRequest,
} from '@/lib/api/chats';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';
import type { ChatDetail } from '@/lib/api/types';

type ActionOptions = {
  redirectHref?: string;
  redirectToChats?: boolean;
  replace?: boolean;
};

type UseChatLifecycleActionsOptions = {
  onChatUpdated?: (chat: ChatDetail) => void;
  onError?: (message: string) => void;
};

function errorMessage(error: unknown, fallback: string) {
  return error instanceof Error ? error.message : fallback;
}

function navigateAfterChange(router: ReturnType<typeof useRouter>, sourcePath: string, options: ActionOptions) {
  const href = options.redirectHref || (options.redirectToChats ? '/chats' : null);
  if (!href) {
    router.refresh();
    return;
  }
  // The sidebar survives route changes. Only redirect the page that started the action.
  if (window.location.pathname !== sourcePath) return;
  if (options.replace) router.replace(href);
  else router.push(href);
}

export function useChatLifecycleActions({
  onChatUpdated,
  onError,
}: UseChatLifecycleActionsOptions = {}) {
  const router = useRouter();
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
      const sourcePath = window.location.pathname;
      const chat = await archiveChatRequest(chatId, archived);
      onChatUpdated?.(chat);
      emitChatLifecycleChange({
        action: archived ? 'archive' : 'unarchive',
        chatId,
        archived,
        chat,
      });
      navigateAfterChange(router, sourcePath, options);
      return chat;
    } catch (error) {
      reportError(errorMessage(error, 'Failed to update archive state.'));
      return null;
    } finally {
      setBusyChatId(null);
    }
  }, [onChatUpdated, reportError, router]);

  const permanentlyDelete = useCallback(async (
    chatId: string,
    options: ActionOptions = {},
  ) => {
    try {
      setBusyChatId(chatId);
      const sourcePath = window.location.pathname;
      await deleteChatRequest(chatId);
      emitChatLifecycleChange({ action: 'delete', chatId });
      navigateAfterChange(router, sourcePath, options);
      return true;
    } catch (error) {
      reportError(errorMessage(error, 'Failed to delete chat.'));
      return false;
    } finally {
      setBusyChatId(null);
    }
  }, [reportError, router]);

  const clearArchived = useCallback(async (options: ActionOptions = {}) => {
    try {
      setClearingArchived(true);
      const sourcePath = window.location.pathname;
      const result = await clearArchivedChatsRequest();
      emitChatLifecycleChange({ action: 'clearArchived' });
      navigateAfterChange(router, sourcePath, options);
      return result.deleted;
    } catch (error) {
      const detail = errorMessage(error, 'Failed to clear archived chats.');
      reportError(`${detail} Some chats may already have been deleted. Check the archive before retrying.`);
      return null;
    } finally {
      setClearingArchived(false);
    }
  }, [reportError, router]);

  return {
    busyChatId,
    clearingArchived,
    setArchived,
    archive: (chatId: string, options?: ActionOptions) => setArchived(chatId, true, options),
    unarchive: (chatId: string, options?: ActionOptions) => setArchived(chatId, false, options),
    permanentlyDelete,
    clearArchived,
  };
}
