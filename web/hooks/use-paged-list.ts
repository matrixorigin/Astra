import { useCallback, useEffect, useRef, useState } from 'react';

type ReadPage<T> = (cursor?: string) => Promise<{ items: T[]; nextCursor: string | null }>;
type Result<T> = {
  read: ReadPage<T>;
  request: number;
  items: T[];
  nextCursor: string | null;
  loadingMore: boolean;
  error: string | null;
};

export function usePagedList<T extends { id: string }>(read: ReadPage<T>, enabled = true) {
  const latest = useRef(0);
  const [result, setResult] = useState<Result<T> | null>(null);

  const load = useCallback(async (previous?: Result<T>) => {
    // A second click can arrive before React disables the old continuation.
    if (!enabled || (previous && previous.request !== latest.current)) return;
    const request = ++latest.current;
    setResult(previous ? { ...previous, loadingMore: true, error: null } : null);
    try {
      const page = await read(previous?.nextCursor ?? undefined);
      if (request !== latest.current) return;
      if (previous && page.nextCursor === previous.nextCursor) {
        throw new Error('Pagination did not advance. Try again.');
      }
      // Activity can move an existing row onto another offset page.
      const rows = new Map<string, T>();
      for (const item of previous?.items ?? []) rows.set(item.id, item);
      for (const item of page.items) rows.set(item.id, item);
      setResult({
        read, request, items: [...rows.values()], nextCursor: page.nextCursor, loadingMore: false, error: null,
      });
    } catch (reason) {
      if (request !== latest.current) return;
      setResult({
        read, request, items: previous?.items ?? [], nextCursor: previous?.nextCursor ?? null,
        loadingMore: false,
        error: reason instanceof Error && reason.message.trim() ? reason.message : 'Could not load results.',
      });
    }
  }, [enabled, read]);

  const reload = useCallback(() => void load(), [load]);
  useEffect(() => {
    reload();
    return () => { latest.current += 1; };
  }, [reload]);

  // A committed query can render before its effect starts. Never pair the new
  // query with the previous rows, error or cursor, even for that first frame.
  const current = result?.read === read ? result : null;
  const loading: 'first' | 'more' | null = !current ? 'first' : current.loadingMore ? 'more' : null;
  return {
    items: current?.items ?? [],
    loading,
    error: current?.error ?? null,
    reload,
    loadMore: current?.nextCursor ? () => void load(current) : null,
  };
}
