'use client';

import { Command } from 'cmdk';
import { useRouter } from 'next/navigation';
import { useEffect, useState } from 'react';
import { TuiEntityMark } from '@/components/app/tui-entity-mark';
import { Modal } from '@/components/ui/modal';
import { searchWorkspace } from '@/lib/api/search';
import type { SearchResponse } from '@/lib/api/types';
import { compactRelativeTime } from '@/lib/utils/time';
import { useDebouncedValue } from '@/hooks/use-debounced-value';

export function SearchModal({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
  const router = useRouter();
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const [retry, setRetry] = useState(0);
  const [page, setPage] = useState<{ query: string; results: SearchResponse | null } | null>(null);

  // Keep the query across openings, but discard selectable rows on close.
  if (!open && page) setPage(null);

  useEffect(() => {
    if (!open) return;
    // A new lookup invalidates selectable rows from the prior query.
    setPage(null);
    let cancelled = false;
    searchWorkspace(debounced)
      .then((value) => {
        if (!cancelled) {
          setPage({ query: debounced, results: value });
        }
      })
      .catch(() => {
        if (!cancelled) {
          setPage({ query: debounced, results: null });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [debounced, open, retry]);

  // The server also matches descriptions and message previews, not just these row labels.
  const currentPage = page?.query === query ? page : null;
  const results = currentPage?.results;
  const emptyText = !currentPage ? 'Searching...'
    : !results ? 'Workspace search is unavailable. Try again.'
    : query.trim() ? `No results for "${query.trim()}"` : 'No recent chats or projects';

  function go(href: string) {
    onOpenChange(false);
    router.push(href);
  }

  return (
    <Modal open={open} onOpenChange={onOpenChange} title="Search workspace" titleHidden width={720}>
      <Command shouldFilter={false} className="bg-surface p-3">
        <Command.Input
          autoFocus
          value={query}
          onValueChange={setQuery}
          placeholder="Search chats and projects"
          className="h-12 w-full rounded-control border border-border bg-surface px-4 text-sm outline-none focus:border-accent"
        />
        <Command.List className="mt-2 max-h-[420px] overflow-y-auto">
          <Command.Empty className="px-3 py-8 text-center text-sm text-text-muted">
            {emptyText}
            {currentPage && !results && (
              <button type="button" className="ml-2 underline" onClick={() => {
                setPage(null);
                setRetry(value => value + 1);
              }}>Retry</button>
            )}
          </Command.Empty>

          {results?.projects.length ? (
            <Command.Group heading="Projects" className="py-2 text-xs text-text-muted">
              {results.projects.map((project) => (
                <Command.Item
                  key={`project-${project.id}`}
                  value={`project-${project.id}`}
                  onSelect={() => go(`/projects/${project.id}`)}
                  className="flex cursor-default items-center gap-3 rounded-control px-3 py-2 text-sm text-text outline-none aria-selected:bg-surface-muted"
                >
                  <TuiEntityMark kind="project" />
                  <span className="min-w-0 flex-1 truncate">{project.name}</span>
                  <span className="text-xs text-text-muted">{compactRelativeTime(project.updatedAt)}</span>
                </Command.Item>
              ))}
            </Command.Group>
          ) : null}

          {results?.chats.length ? (
            <Command.Group heading="Chats" className="py-2 text-xs text-text-muted">
              {results.chats.map((chat) => (
                <Command.Item
                  key={`chat-${chat.id}`}
                  value={`chat-${chat.id}`}
                  onSelect={() => go(chat.projectId ? `/projects/${chat.projectId}/chats/${chat.id}` : `/chats/${chat.id}`)}
                  className="flex cursor-default items-center gap-3 rounded-control px-3 py-2 text-sm text-text outline-none aria-selected:bg-surface-muted"
                >
                  <TuiEntityMark kind="chat" />
                  <span className="min-w-0 flex-1 truncate">{chat.title ?? 'Untitled'}</span>
                  <span className="text-xs text-text-muted">{compactRelativeTime(chat.updatedAt)}</span>
                </Command.Item>
              ))}
            </Command.Group>
          ) : null}
        </Command.List>
      </Command>
    </Modal>
  );
}
