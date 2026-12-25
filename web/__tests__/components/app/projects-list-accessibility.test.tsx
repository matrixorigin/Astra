import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ProjectsList } from '@/components/app/projects-list';
import type { ProjectSummary } from '@/lib/api/types';

const replace = vi.hoisted(() => vi.fn());
vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace }),
  useSearchParams: () => new URLSearchParams('sort=name'),
}));

const alpha: ProjectSummary = {
  id: 'a', name: 'Alpha', description: null, updatedAt: '2026-01-01T00:00:00Z',
  starred: false, visibility: 'private',
};
const zebra: ProjectSummary = { ...alpha, id: 'z', name: 'Zebra' };

function renderProjects() {
  replace.mockClear();
  const fetch = vi.fn(async (url: string) => {
    const sort = new URL(url, 'https://example.invalid').searchParams.get('sort');
    return Response.json({ items: sort === 'created' ? [zebra, alpha] : [alpha, zebra], nextCursor: null });
  });
  vi.stubGlobal('fetch', fetch);
  render(<ProjectsList />);
  return fetch;
}

function projectNames() {
  return screen.getAllByRole('heading', { level: 3 }).map((heading) => heading.textContent);
}

afterEach(() => vi.unstubAllGlobals());

describe('project sort control', () => {
  it('exposes the visible Sort by label to assistive technology', async () => {
    renderProjects();
    await screen.findByRole('heading', { name: 'Alpha' });
    const sort = screen.getByRole('combobox', { name: 'Sort by' });
    expect(sort).toHaveValue('name');
    expect(sort).toHaveAccessibleName('Sort by');
  });

  it('preserves the existing project list ordering interaction', async () => {
    const fetch = renderProjects();
    await screen.findByRole('heading', { name: 'Alpha' });
    expect(projectNames()).toEqual(['Alpha', 'Zebra']);

    fireEvent.change(screen.getByRole('combobox'), { target: { value: 'created' } });
    await waitFor(() => expect(projectNames()).toEqual(['Zebra', 'Alpha']));
    expect(fetch).toHaveBeenLastCalledWith('/api/projects?sort=created', expect.any(Object));
    expect(replace).toHaveBeenLastCalledWith('/projects?sort=created', { scroll: false });
  });
});
