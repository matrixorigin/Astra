import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import ProjectsPage from '@/app/(workspace)/projects/page';
import type { ProjectSummary } from '@/lib/api/types';

let locationQuery = 'sort=name';
const replace = vi.hoisted(() => vi.fn());
vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace }),
  useSearchParams: () => new URLSearchParams(locationQuery),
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
  const { rerender } = render(<ProjectsPage />);
  return { fetch, rerender };
}

function projectNames() {
  return screen.getAllByRole('heading', { level: 3 }).map((heading) => heading.textContent);
}

afterEach(() => {
  locationQuery = 'sort=name';
  vi.unstubAllGlobals();
});

describe('project sort control', () => {
  it('exposes the visible Sort by label to assistive technology', async () => {
    renderProjects();
    await screen.findByRole('heading', { name: 'Alpha' });
    const sort = screen.getByRole('combobox', { name: 'Sort by' });
    expect(sort).toHaveValue('name');
    expect(sort).toHaveAccessibleName('Sort by');
  });

  it('preserves the existing project list ordering interaction', async () => {
    const { fetch } = renderProjects();
    await screen.findByRole('heading', { name: 'Alpha' });
    expect(projectNames()).toEqual(['Alpha', 'Zebra']);

    fireEvent.change(screen.getByRole('combobox'), { target: { value: 'created' } });
    await waitFor(() => expect(projectNames()).toEqual(['Zebra', 'Alpha']));
    expect(fetch).toHaveBeenLastCalledWith('/api/projects?sort=created', expect.any(Object));
    expect(replace).toHaveBeenLastCalledWith('/projects?sort=created', { scroll: false });
  });
});

it('updates the selected order and rows when navigating within Projects', async () => {
  const { fetch, rerender } = renderProjects();
  await screen.findByRole('heading', { name: 'Alpha' });
  expect(projectNames()).toEqual(['Alpha', 'Zebra']);

  locationQuery = 'sort=created';
  rerender(<ProjectsPage />);
  await waitFor(() => expect(projectNames()).toEqual(['Zebra', 'Alpha']));
  expect(screen.getByRole('combobox')).toHaveValue('created');
  expect(fetch).toHaveBeenLastCalledWith('/api/projects?sort=created', expect.any(Object));

  locationQuery = 'sort=name';
  rerender(<ProjectsPage />);
  await waitFor(() => expect(projectNames()).toEqual(['Alpha', 'Zebra']));
  expect(screen.getByRole('combobox')).toHaveValue('name');
  expect(replace).not.toHaveBeenCalled();

  locationQuery = '';
  rerender(<ProjectsPage />);
  await waitFor(() => expect(screen.getByRole('combobox')).toHaveValue('activity'));
  await waitFor(() => expect(fetch).toHaveBeenLastCalledWith('/api/projects?sort=activity', expect.any(Object)));
});

it('keeps the last selection when choosing the original sort before navigation completes', async () => {
  locationQuery = 'sort=name&view=all';
  renderProjects();
  await screen.findByRole('heading', { name: 'Alpha' });
  const sort = screen.getByRole('combobox');
  fireEvent.change(sort, { target: { value: 'created' } });
  fireEvent.change(sort, { target: { value: 'name' } });
  expect(replace).toHaveBeenLastCalledWith('/projects?sort=name&view=all', { scroll: false });
  await waitFor(() => expect(projectNames()).toEqual(['Alpha', 'Zebra']));
});
