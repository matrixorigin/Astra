'use client';

import { useRouter } from 'next/navigation';
import { useState } from 'react';
import { usePageVisit } from '@/hooks/use-page-visit';
import { createChat, startPendingChat } from '@/lib/api/chats';
import { isAuthRequiredError } from '@/lib/api/errors';
import type { ComposerOptions, WorkspaceSelection } from '@/lib/api/types';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';

export function useNewChat(projectId: string | null, workspaceSelection: WorkspaceSelection | null) {
  const router = useRouter();
  const captureVisit = usePageVisit(projectId ?? undefined);
  const [busy, setBusy] = useState(false);

  async function submit({ text, options }: { text: string; options: ComposerOptions }) {
    const isCurrent = captureVisit();
    setBusy(true);
    try {
      const { model, ...settings } = options;
      const { chatId } = await createChat({
        message: text, model, options: settings, projectId, workspaceSelection,
      });
      const prefix = projectId ? `/projects/${encodeURIComponent(projectId)}` : '';
      const href = `${prefix}/chats/${encodeURIComponent(chatId)}`;
      if (!isCurrent()) {
        // The user left before ChatView could take over the pending turn.
        void startPendingChat(chatId).then((started) => {
          emitChatLifecycleChange({ action: 'create', chatId, background: { href, started } });
        });
      } else if (projectId) {
        router.push(href);
      } else {
        router.replace(href);
      }
    } catch (error) {
      if (!projectId && isCurrent() && isAuthRequiredError(error)) {
        router.push('/login?next=/');
        return;
      }
      throw error;
    } finally {
      setBusy(false);
    }
  }

  return { busy, submit };
}
