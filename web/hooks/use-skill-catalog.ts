'use client';

import { useCallback, useRef, useState } from 'react';
import { listSkills } from '@/lib/api/skills';
import type { SkillSummary } from '@/lib/api/types';
import type { RuntimeSkillListCursor } from '@astra/sdk';

type UseSkillCatalogOptions = {
  pageSize?: number;
  maxItems?: number;
};

type Catalog = {
  items: SkillSummary[];
  nextCursor: RuntimeSkillListCursor | null;
};

export function useSkillCatalog({
  pageSize = 100,
  maxItems = 5_000,
}: UseSkillCatalogOptions = {}) {
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const inFlight = useRef(false);

  // The picker requests a page at a time. Slash completion loads a bounded
  // catalog. Commit the items and cursor together so a retry resumes safely.
  const load = useCallback(async (mode: 'page' | 'all') => {
    if (inFlight.current || catalog?.nextCursor === null) return;
    inFlight.current = true;
    setLoading(true);
    setError(null);
    try {
      const byName = new Map(catalog?.items.map(skill => [skill.name, skill]));
      let cursor = catalog?.nextCursor ?? null;
      const seen = new Set<string>();
      // Count rows, including multiple versions of the same skill, against
      // the automatic lookup budget. A manual page always remains available.
      let remaining = maxItems;
      do {
        if (cursor) {
          const key = JSON.stringify([cursor.skill_name, cursor.version, cursor.skill_id]);
          if (seen.has(key)) throw new Error('The skill catalog returned a repeated page.');
          seen.add(key);
        }
        const limit = mode === 'all' ? Math.min(pageSize, remaining) : pageSize;
        const page = await listSkills({ limit, cursor });
        for (const skill of page.items) {
          byName.set(skill.name, skill);
          if (mode === 'all' && --remaining === 0) break;
        }
        cursor = page.nextCursor;
        if (mode === 'page') break;
        if (!page.items.length || remaining <= 0) cursor = null;
      } while (cursor);
      const items = [...byName.values()].sort((a, b) => a.name.localeCompare(b.name));
      setCatalog({ items, nextCursor: cursor });
    } catch (err) {
      setError(err instanceof Error && err.message ? err.message : 'Failed to load skills.');
    } finally {
      inFlight.current = false;
      setLoading(false);
    }
  }, [catalog, maxItems, pageSize]);

  const loadNextPage = useCallback(() => load('page'), [load]);
  const loadAll = useCallback(() => load('all'), [load]);

  return {
    items: catalog?.items ?? [],
    nextCursor: catalog?.nextCursor ?? null,
    loadedInitial: catalog !== null,
    loadedAll: catalog?.nextCursor === null,
    loading,
    error,
    loadNextPage,
    loadAll,
  };
}
