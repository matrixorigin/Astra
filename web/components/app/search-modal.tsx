'use client';

import { Command } from 'cmdk';
import { useRouter } from 'next/navigation';
import { useEffect, useRef, useState } from 'react';
import { TuiEntityMark } from '@/components/app/tui-entity-mark';
import { Modal } from '@/components/ui/modal';
import { searchWorkspace } from '@/lib/api/search';
import type { SearchResponse } from '@/lib/api/types';
import { compactRelativeTime } from '@/lib/utils/time';
import { useDebouncedValue } from '@/hooks/use-debounced-value';

const searchLabel = 'Search chats and projects';

export function SearchModal({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
  const router = useRouter();
  const inputRef = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const [retry, setRetry] = useState(0);
  const [page, setPage] = useState<{ query: string; results: SearchResponse | null } | null>(null);

  // Returning to an earlier term must never revive its previous rows.
  if (page && (!open || page.query !== debounced)) setPage(null);

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    const { signal } = controller;
    searchWorkspace(debounced, signal)
      .then(results => {
        if (!signal.aborted) setPage({ query: debounced, results });
      })
      .catch(() => {
        if (!signal.aborted) setPage({ query: debounced, results: null });
      });
    return () => controller.abort();
  }, [debounced, open, retry]);

  // The server also matches descriptions and message previews, not just these row labels.
  const currentPage = query === debounced ? page : null;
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
      <Command label={searchLabel} shouldFilter={false} className="bg-surface p-3">
        <Command.Input
          ref={inputRef}
          autoFocus
          value={query}
          onValueChange={setQuery}
          placeholder={searchLabel}
          className="h-12 w-full rounded-control border border-border bg-surface px-4 text-sm outline-none focus:border-accent"
        />
        <Command.List className="mt-2 max-h-[420px] overflow-y-auto">
          <Command.Empty className="px-3 py-8 text-center text-sm text-text-muted">
            {emptyText}
            {currentPage && !results && (
              <button
                type="button"
                className="ml-2 underline"
                onKeyDown={event => {
                  // cmdk would cancel the button's native Enter activation.
                  if (event.key === 'Enter') event.stopPropagation();
                }}
                onClick={() => {
                  inputRef.current?.focus();
                  setPage(null);
                  setRetry(value => value + 1);
                }}
              >
                Retry
              </button>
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
