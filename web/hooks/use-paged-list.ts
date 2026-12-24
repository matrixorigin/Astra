import { useCallback, useEffect, useRef, useState } from 'react';

type Page<T> = { items: T[]; nextCursor: string | null };
type Continuation = { cursor: string; request: number };

// Bind each continuation to the read that produced it. An old button can
// still receive a click between a reload and React committing the new list.
export function usePagedList<T extends { id: string }>(
  read: (cursor?: string) => Promise<Page<T>>,
  enabled = true,
) {
  const latest = useRef(0);
  const [items, setItems] = useState<T[]>([]);
  const [next, setNext] = useState<Continuation | null>(null);
  const [loading, setLoading] = useState<'first' | 'more' | null>('first');
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async (page?: Continuation) => {
    if (!enabled || (page && page.request !== latest.current)) return;
    const request = ++latest.current;
    setLoading(page ? 'more' : 'first');
    setError(null);
    if (!page) {
      setItems([]);
      setNext(null);
    }
    try {
      const result = await read(page?.cursor);
      if (request !== latest.current) return;
      if (page && result.nextCursor === page.cursor) {
        throw new Error('Pagination did not advance. Try again.');
      }
      setItems(current => {
        // Activity can move an existing row onto another offset page.
        const rows = new Map((page ? current : []).map(item => [item.id, item]));
        for (const item of result.items) rows.set(item.id, item);
        return [...rows.values()];
      });
      setNext(result.nextCursor ? { cursor: result.nextCursor, request } : null);
    } catch (reason) {
      if (request !== latest.current) return;
      if (page) setNext({ cursor: page.cursor, request });
      setError(reason instanceof Error && reason.message.trim() ? reason.message : 'Could not load results.');
    } finally {
      if (request === latest.current) setLoading(null);
    }
  }, [enabled, read]);

  const reload = useCallback(() => void load(), [load]);
  useEffect(() => {
    reload();
    return () => { latest.current += 1; };
  }, [reload]);

  return { items, loading, error, reload, loadMore: next && (() => void load(next)) };
}
