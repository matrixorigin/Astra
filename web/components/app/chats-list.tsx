'use client';

import { MessageSquare } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';
import { PageHeader } from '@/components/ui/page-header';
import { SearchField } from '@/components/ui/search-field';
import { ChatRow } from '@/components/app/chat-row';
import { listChats } from '@/lib/api/chats';
import { usePagedList } from '@/hooks/use-paged-list';
import { relativeTime } from '@/lib/utils/time';
import { useDebouncedValue } from '@/hooks/use-debounced-value';
import { subscribeChatLifecycleChange } from '@/lib/chat-lifecycle-events';

export function ChatsList({ projectId = null }: { projectId?: string | null }) {
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const normalizedQuery = debounced.trim();
  const read = useCallback((cursor?: string) =>
    listChats({ projectId, q: normalizedQuery, cursor, limit: 50 }), [normalizedQuery, projectId]);
  const { items, loading, error, reload, loadMore } = usePagedList(read);
  useEffect(() => subscribeChatLifecycleChange(reload), [reload]);
  const searching = query.trim() !== normalizedQuery;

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
          aria-label="Search chats"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="Search chats..."
          containerClassName="mt-6"
        />

        {!searching && error ? (
          <div className="mt-6 rounded-card border border-danger/20 bg-danger/5 px-4 py-3 text-sm text-danger">
            <span role="alert">{error}</span>
            {!loadMore && <Button size="sm" variant="ghost" onClick={reload}>Retry</Button>}
          </div>
        ) : null}

        <div className="mt-6 space-y-2">
          {searching || loading === 'first'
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

        {!searching && !loading && !error && items.length === 0 ? (
          <div className="mt-8">
            <EmptyState
              icon={MessageSquare}
              title={query ? `No results for "${query}"` : 'No chats yet'}
              description={query ? undefined : 'Start a new conversation to see it here.'}
              cta={!query ? <Button href="/">New chat</Button> : null}
            />
          </div>
        ) : null}

        {!searching && loadMore ? (
          <div className="mt-6 flex justify-center">
            <Button variant="ghost" disabled={loading !== null} onClick={loadMore}>
              Load more
            </Button>
          </div>
        ) : null}
      </div>
    </div>
  );
}
