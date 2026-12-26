'use client';

import { useRouter } from 'next/navigation';
import { useLayoutEffect, useRef, useState } from 'react';
import { createChat } from '@/lib/api/chats';
import { isAuthRequiredError } from '@/lib/api/errors';
import type { ComposerOptions, WorkspaceSelection } from '@/lib/api/types';

export function useCreateChat(projectId: string | null, workspaceSelection: WorkspaceSelection | null) {
  const router = useRouter();
  const [busy, setBusy] = useState(false);
  const visit = useRef(0);

  // A completed request belongs to the visit that submitted it, even if the
  // same page is later shown again with its state preserved.
  useLayoutEffect(() => () => {
    visit.current++;
  }, [projectId]);

  async function submitChat({ text, options }: { text: string; options: ComposerOptions }) {
    const submitted = visit.current;
    setBusy(true);
    try {
      const result = await createChat({
        message: text,
        model: options.model,
        options: {
          webSearch: options.webSearch,
          thinking: options.thinking,
          activeSkills: options.activeSkills,
          activeTools: options.activeTools,
        },
        projectId,
        workspaceSelection,
      });
      if (submitted !== visit.current) return;
      if (projectId === null) router.replace(`/chats/${result.chatId}`);
      else router.push(`/projects/${projectId}/chats/${result.chatId}`);
    } catch (error) {
      if (projectId !== null || !isAuthRequiredError(error)) throw error;
      if (submitted === visit.current) router.push('/login?next=/');
    } finally {
      setBusy(false);
    }
  }

  return { busy, submitChat };
}
