'use client';

import { MessageSquare } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';
import { PageHeader } from '@/components/ui/page-header';
import { SearchField } from '@/components/ui/search-field';
import { ChatRow } from '@/components/app/chat-row';
import { listChats } from '@/lib/api/chats';
import type { ChatSummary } from '@/lib/api/types';
import { relativeTime } from '@/lib/utils/time';
import { useDebouncedValue } from '@/hooks/use-debounced-value';
import { subscribeChatLifecycleChange } from '@/lib/chat-lifecycle-events';

type ChatPageCursor = { cursor: string; request: number };

export function ChatsList({ projectId = null }: { projectId?: string | null }) {
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const [items, setItems] = useState<ChatSummary[]>([]);
  const [nextPage, setNextPage] = useState<ChatPageCursor | null>(null);
  const [loading, setLoading] = useState<'first' | 'more' | null>('first');
  const [error, setError] = useState<string | null>(null);
  const latestRequest = useRef(0);

  const loadPage = useCallback(async (page?: ChatPageCursor) => {
    // An older Load more button can still be clickable until React commits a reload.
    if (page && page.request !== latestRequest.current) return;
    const request = ++latestRequest.current;
    setLoading(page ? 'more' : 'first');
    setError(null);
    if (!page) {
      setItems([]);
      setNextPage(null);
    }
    try {
      const result = await listChats({ projectId, q: debounced, cursor: page?.cursor, limit: 50 });
      if (request !== latestRequest.current) return;
      setItems((current) => {
        if (!page) return result.items;
        // Activity between offset-based reads can push a visible chat onto
        // the next page. Refresh its summary in place and append new rows.
        const byId = new Map(current.map((chat) => [chat.id, chat]));
        for (const chat of result.items) byId.set(chat.id, chat);
        return Array.from(byId.values());
      });
      setNextPage(result.nextCursor ? { cursor: result.nextCursor, request } : null);
    } catch (err) {
      if (request !== latestRequest.current) return;
      if (page) setNextPage({ cursor: page.cursor, request });
      setError(err instanceof Error ? err.message : 'Failed to load chats');
    } finally {
      if (request === latestRequest.current) setLoading(null);
    }
  }, [debounced, projectId]);

  useEffect(() => {
    const reload = () => void loadPage();
    reload();
    const unsubscribe = subscribeChatLifecycleChange(reload);
    return () => {
      latestRequest.current += 1;
      unsubscribe();
    };
  }, [loadPage]);

  return (
    <div className="h-full overflow-y-auto overscroll-contain px-8 py-8">
      <div className="mx-auto w-full max-w-5xl">
        <PageHeader
          title={projectId ? 'Project chats' : 'Chats'}
          description={
            projectId
              ? 'Conversations grounded in this project workspace.'
              : 'Continue durable sessions or start a new line of work.'
          }
          action={<Button href="/">New chat</Button>}
        />
        <SearchField
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="Search chats..."
          containerClassName="mt-6"
        />

      {error ? (
        <div className="mt-6 rounded-card border border-danger/20 bg-danger/5 px-4 py-3 text-sm text-danger">
          {error}
        </div>
      ) : null}

      <div className="mt-6 space-y-2">
        {loading === 'first'
          ? Array.from({ length: 10 }).map((_, index) => (
              <div key={index} className="h-16 rounded-card border border-border bg-surface" />
            ))
          : items.map((chat) => (
              <ChatRow
                key={chat.id}
                chatId={chat.id}
                title={chat.title || 'Untitled'}
                subtitle={`Last message ${relativeTime(chat.lastMessageAt)}`}
                href={chat.projectId ? `/projects/${chat.projectId}/chats/${chat.id}` : `/chats/${chat.id}`}
                archived={Boolean(chat.archivedAt)}
                afterMutationHref={chat.projectId ? `/projects/${chat.projectId}` : '/chats'}
              />
            ))}
      </div>

      {!loading && !error && items.length === 0 ? (
        <div className="mt-8">
          <EmptyState
            icon={query ? MessageSquare : MessageSquare}
            title={query ? `No results for "${query}"` : 'No chats yet'}
            description={query ? undefined : 'Start a new conversation to see it here.'}
            cta={!query ? <Button href="/">New chat</Button> : null}
          />
        </div>
      ) : null}

      {nextPage ? (
        <div className="mt-6 flex justify-center">
          <Button variant="ghost" disabled={loading !== null} onClick={() => void loadPage(nextPage)}>
            Load more
          </Button>
        </div>
      ) : null}
      </div>
    </div>
  );
}
