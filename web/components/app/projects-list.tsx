'use client';

import { FolderPlus, Plus } from 'lucide-react';
import { useRouter, useSearchParams } from 'next/navigation';
import { useCallback, useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';
import { PageHeader } from '@/components/ui/page-header';
import { SearchField } from '@/components/ui/search-field';
import { ProjectCard } from '@/components/app/project-card';
import { listProjects } from '@/lib/api/projects';
import type { ProjectSummary } from '@/lib/api/types';
import { useDebouncedValue } from '@/hooks/use-debounced-value';

type SortMode = 'activity' | 'created' | 'name';

type ProjectPage = { cursor: string; request: number };

export function ProjectsList() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const [query, setQuery] = useState('');
  const debounced = useDebouncedValue(query, 250);
  const [sort, setSort] = useState<SortMode>((searchParams.get('sort') as SortMode) || 'activity');
  const [items, setItems] = useState<ProjectSummary[]>([]);
  const [nextPage, setNextPage] = useState<ProjectPage | null>(null);
  const [loading, setLoading] = useState<'first' | 'more' | null>('first');
  const latestRequest = useRef(0);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const params = new URLSearchParams(searchParams.toString());
    params.set('sort', sort);
    router.replace(`/projects?${params.toString()}`, { scroll: false });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sort]);

  const loadPage = useCallback(async (page?: ProjectPage) => {
    if (page && page.request !== latestRequest.current) return;
    const request = ++latestRequest.current;
    setLoading(page ? 'more' : 'first');
    setError(null);
    if (!page) {
      setItems([]);
      setNextPage(null);
    }
    try {
      const result = await listProjects({ q: debounced, sort, cursor: page?.cursor });
      if (request !== latestRequest.current) return;
      setItems((current) => {
        if (!page) return result.items;
        // An offset can overlap the last page if another project moves up in the list.
        const projects = new Map(current.map((project) => [project.id, project]));
        for (const project of result.items) projects.set(project.id, project);
        return [...projects.values()];
      });
      setNextPage(result.nextCursor ? { cursor: result.nextCursor, request } : null);
    } catch (err) {
      if (request !== latestRequest.current) return;
      if (page) setNextPage({ cursor: page.cursor, request });
      setError(err instanceof Error ? err.message : 'Failed to load projects');
    } finally {
      if (request === latestRequest.current) setLoading(null);
    }
  }, [debounced, sort]);

  useEffect(() => {
    void loadPage();
    return () => { latestRequest.current += 1; };
  }, [loadPage]);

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
          <span className="text-sm text-text-secondary">Sort by</span>
          <select
            value={sort}
            onChange={(event) => setSort(event.target.value as SortMode)}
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
          </div>
        ) : null}

        <div className="mt-6 grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
          {searching || loading === 'first'
            ? Array.from({ length: 6 }).map((_, index) => (
                <div key={index} className="h-[140px] rounded-card border border-border bg-surface" />
              ))
            : items.map((project) => <ProjectCard key={project.id} project={project} />)}
        </div>

        {!searching && nextPage ? (
          <div className="mt-6 flex justify-center">
            <Button variant="ghost" disabled={loading !== null} onClick={() => void loadPage(nextPage)}>
              Load more
            </Button>
          </div>
        ) : null}

        {!searching && !loading && !error && items.length === 0 ? (
          <div className="mt-8">
            <EmptyState
              icon={FolderPlus}
              title="No projects yet"
              description="Group chats and knowledge into projects."
              cta={<Button href="/projects/new">New project</Button>}
            />
          </div>
        ) : null}
      </div>
    </div>
  );
}
