'use client';

import { FolderPlus, Plus } from 'lucide-react';
import { useRouter, useSearchParams } from 'next/navigation';
import { useCallback, useEffect, useId, useState } from 'react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';
import { PageHeader } from '@/components/ui/page-header';
import { SearchField } from '@/components/ui/search-field';
import { ProjectCard } from '@/components/app/project-card';
import { listProjects } from '@/lib/api/projects';
import { usePagedList } from '@/hooks/use-paged-list';
import { useDebouncedValue } from '@/hooks/use-debounced-value';

type SortMode = 'activity' | 'created' | 'name';

export function ProjectsList() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const sortId = useId();
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const urlSort = searchParams.get('sort');
  const selectedSort: SortMode = urlSort === 'name' || urlSort === 'created' ? urlSort : 'activity';
  const [sort, setSort] = useState(selectedSort);
  const read = useCallback((cursor?: string) =>
    listProjects({ q: debounced, sort, cursor }), [debounced, sort]);
  const { items, loading, error, reload, loadMore } = usePagedList(read);

  useEffect(() => {
    setSort(selectedSort);
  }, [selectedSort, urlSort]);

  function changeSort(next: SortMode) {
    setSort(next);
    const params = new URLSearchParams(searchParams.toString());
    params.set('sort', next);
    router.replace(`/projects?${params.toString()}`, { scroll: false });
  }

  const searching = query !== debounced;
  return (
    <div className="h-full overflow-y-auto overscroll-contain px-8 py-8">
      <div className="mx-auto w-full max-w-[1200px]">
        <PageHeader
          title="Projects"
          description="Group conversations, files, instructions, and durable context around an outcome."
          action={<Button href="/projects/new" variant="primary" leadingIcon={Plus}>New project</Button>}
        />

        <SearchField
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="Search projects..."
          containerClassName="mt-6"
        />

        <div className="mt-6 flex items-center justify-end gap-3">
          <label htmlFor={sortId} className="text-sm text-text-secondary">Sort by</label>
          <select
            id={sortId}
            value={sort}
            onChange={(event) => changeSort(event.target.value as SortMode)}
            className="h-9 rounded-control border border-border bg-surface px-3 text-sm outline-none focus:border-accent"
          >
            <option value="activity">Activity</option>
            <option value="created">Created</option>
            <option value="name">Name</option>
          </select>
        </div>

        {!searching && error ? (
          <div className="mt-6 rounded-card border border-danger/20 bg-danger/5 px-4 py-3 text-sm text-danger">
            {error}
            {!loadMore && <Button size="sm" variant="ghost" onClick={reload}>Retry</Button>}
          </div>
        ) : null}

        <div className="mt-6 grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
          {searching || loading === 'first'
            ? Array.from({ length: 6 }).map((_, index) => (
                <div key={index} className="h-[140px] rounded-card border border-border bg-surface" />
              ))
            : items.map((project) => <ProjectCard key={project.id} project={project} />)}
        </div>

        {!searching && loadMore ? (
          <div className="mt-6 flex justify-center">
            <Button variant="ghost" disabled={loading !== null} onClick={loadMore}>
              Load more
            </Button>
          </div>
        ) : null}

        {!searching && !loading && !error && items.length === 0 ? (
          <div className="mt-8">
            <EmptyState
              icon={FolderPlus}
              title={query ? `No results for "${query}"` : "No projects yet"}
              description="Group chats and knowledge into projects."
              cta={<Button href="/projects/new">New project</Button>}
            />
          </div>
        ) : null}
      </div>
    </div>
  );
}
