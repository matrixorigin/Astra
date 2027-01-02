'use client';

import { Folder, Plus } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { ListItem } from '@/components/ui/list-item';
import { Modal } from '@/components/ui/modal';
import { SearchField } from '@/components/ui/search-field';
import { listProjects } from '@/lib/api/projects';
import { updateChatProject } from '@/lib/api/chats';
import type { ChatDetail } from '@/lib/api/types';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';
import { usePagedList } from '@/hooks/use-paged-list';
import { useDebouncedValue } from '@/hooks/use-debounced-value';

export function MoveChatModal({
  open,
  chatId,
  currentProjectId,
  onOpenChange,
  onMoved,
}: {
  open: boolean;
  chatId: string;
  currentProjectId: string | null;
  onOpenChange: (open: boolean) => void;
  onMoved: (chat: ChatDetail) => void;
}) {
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query.trim(), 250);
  const read = useCallback((cursor?: string) =>
    listProjects({ q: debounced, limit: 20, ...(cursor && { cursor }) }), [debounced]);
  const searching = query.trim() !== debounced;
  const { items: projects, loading, error, loadMore, reload } = usePagedList(read, open && !searching);
  const pending = useRef(false);
  const [moveState, setMoveState] = useState<'idle' | 'moving' | 'failed'>('idle');

  useEffect(() => () => { pending.current = false; }, []);

  useEffect(() => {
    if (open && !pending.current) setMoveState('idle');
  }, [open]);

  async function move(projectId: string | null) {
    if (pending.current) return;
    pending.current = true;
    setMoveState('moving');
    const sourcePath = window.location.pathname;
    const updated = await updateChatProject(chatId, projectId).catch(() => null);
    // Recents still needs the new link if the user left while the move was pending.
    if (updated) emitChatLifecycleChange({ action: 'move', chatId: updated.chat.id });
    if (!pending.current) return;
    pending.current = false;
    if (!updated) {
      setMoveState('failed');
      return;
    }
    setMoveState('idle');
    if (window.location.pathname === sourcePath) onMoved(updated);
    onOpenChange(false);
  }

  return (
    <Modal open={open} onOpenChange={onOpenChange} title="Move chat" width={480}>
      <fieldset className="min-w-0 p-4" disabled={moveState === 'moving'} aria-busy={moveState === 'moving'}>
        {moveState === 'failed' ? <p role="alert" className="mb-3 text-sm text-danger">Could not move this chat. Try again.</p> : null}
        <SearchField
          aria-label="Search projects"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="Search projects..."
        />
        <div className="mt-3 max-h-72 space-y-1 overflow-y-auto">
          {searching || loading === 'first' ? <p role="status">Searching…</p> : projects.map((project) => (
            <ListItem
              key={project.id}
              icon={Folder}
              title={project.name}
              subtitle={project.description ?? 'Private project'}
              onClick={() => move(project.id)}
              active={currentProjectId === project.id}
              aria-current={currentProjectId === project.id || undefined}
            />
          ))}
          {!searching && error && <p role="alert">Could not load projects. <Button variant="ghost" onClick={loadMore ?? reload}>Retry</Button></p>}
          {!searching && !error && loadMore && <Button variant="ghost" onClick={loadMore} disabled={loading !== null}>Load more</Button>}
          {!searching && !loading && !error && !projects.length && <p role="status">No projects found</p>}
        </div>
        <div className="mt-4 flex flex-col gap-2 border-t border-border pt-4">
          <Button href="/projects/new" variant="ghost" leadingIcon={Plus}>Create new project</Button>
          {currentProjectId ? (
            <Button variant="ghost" onClick={() => move(null)}>Remove from current project</Button>
          ) : null}
        </div>
      </fieldset>
    </Modal>
  );
}
