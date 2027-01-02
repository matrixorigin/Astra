import { act, fireEvent, render, screen } from '@testing-library/react';
import { Profiler } from 'react';
import { ProjectsList } from '@/components/app/projects-list';
import { listProjects } from '@/lib/api/projects';
import type { ProjectListResponse } from '@/lib/api/types';
import { createProject, listProjects as readProjects } from '@/lib/api/web-store';

let locationQuery = 'sort=name';
vi.mock('next/navigation', () => ({
  useRouter: () => ({ replace: vi.fn() }),
  useSearchParams: () => new URLSearchParams(locationQuery),
}));
vi.mock('@/lib/api/projects', () => ({ listProjects: vi.fn() }));

const owner = 'projects-list-test';
const list = vi.mocked(listProjects);

beforeEach(() => {
  locationQuery = 'sort=name';
  globalThis.__astraWebStores = undefined;
  list.mockReset().mockImplementation(async params => readProjects(owner, params));
});

it('lets the user reach projects past the default first page in the selected order', async () => {
  for (let n = 25; n > 0; n--) {
    createProject(owner, { name: 'Project ' + String(n).padStart(2, '0') });
  }
  render(<ProjectsList />);
  await screen.findByText('Project 24');
  expect(screen.queryByText('Project 25')).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: 'Load more' }));
  expect(await screen.findByText('Project 25')).toBeVisible();
  expect(screen.getByText('Project 01')).toBeVisible();
  expect(screen.queryByText('Load more')).toBeNull();
});

it('keeps loaded project pages when only surrounding search whitespace changes', async () => {
  for (let n = 1; n <= 25; n++) {
    createProject(owner, { name: 'Lake ' + String(n).padStart(2, '0') });
  }
  render(<ProjectsList />);
  const search = screen.getByRole('textbox', { name: 'Search projects' });
  fireEvent.change(search, { target: { value: 'Lake' } });
  fireEvent.click(await screen.findByRole('button', { name: 'Load more' }));
  await screen.findByText('Lake 25');

  vi.useFakeTimers();
  try {
    fireEvent.change(search, { target: { value: ' Lake ' } });
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });
    expect(search).toHaveValue(' Lake ');
    expect(screen.queryByText('Lake 25')).toBeVisible();
    expect(screen.queryByText('Load more')).toBeNull();
  } finally {
    vi.useRealTimers();
  }
});

it('returns to the empty project list when a search is cleared with spaces', async () => {
  list.mockResolvedValue({ items: [], nextCursor: null });
  render(<ProjectsList />);
  const search = screen.getByRole('textbox', { name: 'Search projects' });
  fireEvent.change(search, { target: { value: 'Lake' } });
  await screen.findByText('No results for "Lake"');
  fireEvent.change(search, { target: { value: '   ' } });
  expect(await screen.findByText('No projects yet')).toBeVisible();
});

it('retains the first page and retries the same filtered cursor after a failure', async () => {
  const first = createProject(owner, { name: 'Lake north' });
  const second = createProject(owner, { name: 'Lake south' });
  const more = Promise.withResolvers<ProjectListResponse>();
  list.mockResolvedValueOnce({ items: [], nextCursor: null })
    .mockResolvedValueOnce({ items: [first], nextCursor: 'next' })
    .mockReturnValueOnce(more.promise)
    .mockResolvedValueOnce({ items: [first, second], nextCursor: null });
  render(<ProjectsList />);
  await screen.findByText('No projects yet');
  fireEvent.change(screen.getByPlaceholderText('Search projects...'), { target: { value: 'Lake' } });
  await screen.findByText(first.name);
  const button = screen.getByRole('button', { name: 'Load more' });
  act(() => {
    fireEvent.click(button);
    fireEvent.click(button);
  });
  expect(button).toBeDisabled();
  expect(list).toHaveBeenCalledTimes(3);
  await act(async () => more.reject(new Error('page unavailable')));
  const alert = screen.getByRole('alert');
  expect(alert).toBeVisible();
  expect(alert).toHaveTextContent('page unavailable');
  expect(screen.getByText(first.name)).toBeVisible();
  fireEvent.click(button);
  expect(await screen.findByText(second.name)).toBeVisible();
  expect(screen.getByText(first.name)).toBeVisible();
  expect(screen.queryByText('page unavailable')).toBeNull();
  expect(screen.queryByRole('alert')).toBeNull();
  expect(list).toHaveBeenLastCalledWith({ q: 'Lake', sort: 'name', cursor: 'next' });
});

it('hides old rows on the first commit of a new sort and ignores their late continuation', async () => {
  const old = createProject(owner, { name: 'Old' });
  const fresh = createProject(owner, { name: 'Fresh' });
  const more = Promise.withResolvers<ProjectListResponse>();
  list.mockResolvedValueOnce({ items: [old], nextCursor: 'next' })
    .mockReturnValueOnce(more.promise)
    .mockResolvedValueOnce({ items: [fresh], nextCursor: null });
  const frames: string[][] = [];
  const recordRows = () => {
    frames.push(screen.queryAllByRole('heading', { level: 3 }).map(row => row.textContent ?? ''));
  };
  const page = () => <Profiler id="projects" onRender={recordRows}><ProjectsList /></Profiler>;
  const { rerender } = render(page());
  fireEvent.click(await screen.findByText('Load more'));
  expect(frames.at(-1)).toEqual([old.name]);
  frames.length = 0;
  locationQuery = 'sort=created';
  rerender(page());
  expect(frames[0]).toEqual([]);
  await screen.findByText(fresh.name);
  await act(async () => more.resolve({ items: [old], nextCursor: 'stale' }));
  expect(screen.queryByText(old.name)).toBeNull();
  expect(screen.queryByText('Load more')).toBeNull();
  expect(screen.getByText(fresh.name)).toBeVisible();
});

it('does not present stale cards or a false empty state when a new search fails', async () => {
  const old = createProject(owner, { name: 'Old' });
  list.mockResolvedValueOnce({ items: [old], nextCursor: 'next' })
    .mockRejectedValueOnce(new Error('search failed'))
    .mockResolvedValueOnce({ items: [], nextCursor: null });
  render(<ProjectsList />);
  await screen.findByText(old.name);
  fireEvent.change(screen.getByPlaceholderText('Search projects...'), { target: { value: 'Lake' } });
  expect(await screen.findByRole('alert')).toHaveTextContent(/^search failed$/);
  expect(screen.queryByText(old.name)).toBeNull();
  expect(screen.queryByText('Load more')).toBeNull();
  expect(screen.queryByText('No projects yet')).toBeNull();
  expect(screen.queryByText('No results for "Lake"')).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
  expect(await screen.findByText('No results for "Lake"')).toBeVisible();
  expect(screen.queryByText('search failed')).toBeNull();
  expect(screen.queryByRole('alert')).toBeNull();
});

it('applies the whole newer row when an overlapping page updates a project', async () => {
  const first = createProject(owner, { name: 'Before' });
  const updated = { ...first, name: 'After', starred: true };
  list.mockResolvedValueOnce({ items: [first], nextCursor: '1' })
    .mockResolvedValueOnce({ items: [updated], nextCursor: null });
  render(<ProjectsList />);
  fireEvent.click(await screen.findByText('Load more'));
  expect(await screen.findByText('After')).toBeVisible();
  expect(screen.getByRole('button', { name: 'Unstar project' })).toBeEnabled();
  expect(screen.queryByText('Before')).not.toBeInTheDocument();
});
