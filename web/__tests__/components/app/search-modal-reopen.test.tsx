import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { AppShell } from '@/components/app/app-shell';
import { SearchModal } from '@/components/app/search-modal';
import { searchWorkspace } from '@/lib/api/search';
import type { SearchResponse } from '@/lib/api/types';

const push = vi.hoisted(() => vi.fn());
vi.mock('@/components/app/sidebar', () => ({ Sidebar: () => null }));
vi.mock('next/navigation', () => ({ usePathname: () => '/now', useRouter: () => ({ push }) }));
vi.mock('@/lib/api/search', () => ({ searchWorkspace: vi.fn() }));

const scrollIntoView = Object.getOwnPropertyDescriptor(Element.prototype, 'scrollIntoView');

beforeAll(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
  Object.defineProperty(Element.prototype, 'scrollIntoView', { configurable: true, value: vi.fn() });
});

afterAll(() => {
  vi.unstubAllGlobals();
  if (scrollIntoView) Object.defineProperty(Element.prototype, 'scrollIntoView', scrollIntoView);
  else Reflect.deleteProperty(Element.prototype, 'scrollIntoView');
});

function results(id: string, name: string): SearchResponse {
  return {
    projects: [{ id, name, updatedAt: '2026-07-03T05:54:00Z' }],
    chats: [],
  };
}

test('links the focused search field to the selected result until the list clears', async () => {
  const matches = results('first', 'Atlas');
  matches.projects.push(...results('second', 'Atlas').projects);
  vi.mocked(searchWorkspace).mockReset()
    .mockResolvedValueOnce(matches)
    .mockResolvedValue({ projects: [], chats: [] });
  render(<SearchModal open onOpenChange={vi.fn()} />);
  const input = screen.getByRole('combobox');
  const rows = await screen.findAllByRole('option', { name: /Atlas/ });
  expect(input).toHaveFocus();
  await waitFor(() => expect(input).toHaveAttribute('aria-activedescendant', rows[0]!.id));
  fireEvent.keyDown(input, { key: 'ArrowDown' });
  expect(input).toHaveAttribute('aria-activedescendant', rows[1]!.id);

  fireEvent.change(input, { target: { value: 'missing' } });
  expect(input).not.toHaveAttribute('aria-activedescendant');
  await screen.findByText('No results for "missing"');
  expect(input).not.toHaveAttribute('aria-activedescendant');
});

test.each(['', 'Atlas'])('reopening workspace search with unchanged query %j refreshes before selection', async query => {
  push.mockClear();
  vi.mocked(searchWorkspace).mockReset().mockResolvedValue(results('old-id', 'Old Atlas'));
  const onOpenChange = vi.fn();
  const { rerender } = render(<SearchModal open onOpenChange={onOpenChange} />);
  expect(await screen.findByRole('option', { name: /Old Atlas/ })).toBeVisible();
  if (query) {
    fireEvent.change(screen.getByRole('combobox'), { target: { value: query } });
    await waitFor(() => expect(searchWorkspace).toHaveBeenLastCalledWith(query, expect.any(AbortSignal)));
    expect(await screen.findByRole('option', { name: /Old Atlas/ })).toBeVisible();
  }

  vi.mocked(searchWorkspace).mockClear();
  rerender(<SearchModal open={false} onOpenChange={onOpenChange} />);
  expect(searchWorkspace).not.toHaveBeenCalled();
  let finish!: (value: SearchResponse) => void;
  vi.mocked(searchWorkspace).mockImplementation(() => new Promise(resolve => { finish = resolve; }));
  vi.mocked(searchWorkspace).mockClear();
  rerender(<SearchModal open onOpenChange={onOpenChange} />);

  expect(searchWorkspace).toHaveBeenCalledWith(query, expect.any(AbortSignal));
  const input = screen.getByRole('combobox');
  expect(input).toHaveValue(query);
  expect(input).not.toHaveAttribute('aria-activedescendant');
  expect(screen.queryByRole('option', { name: /Old Atlas/ })).not.toBeInTheDocument();
  expect(screen.getByText('Searching...')).toBeVisible();
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).not.toHaveBeenCalled();

  await act(async () => { finish(results('new-id', 'New Atlas')); });
  const fresh = await screen.findByRole('option', { name: /New Atlas/ });
  await waitFor(() => expect(input).toHaveAttribute('aria-activedescendant', fresh.id));
  fireEvent.click(fresh);
  expect(push).toHaveBeenCalledWith('/projects/new-id');
});

test('a previously queried term cannot be selected while its newer lookup is pending', async () => {
  push.mockClear();
  let atlasRequests = 0;
  let finishAtlas!: (value: SearchResponse) => void;
  let finishBeta!: (value: SearchResponse) => void;
  vi.mocked(searchWorkspace).mockReset().mockImplementation(query => {
    if (query === 'Atlas') {
      atlasRequests += 1;
      return atlasRequests === 1
        ? Promise.resolve(results('old-id', 'Old Atlas'))
        : new Promise(resolve => { finishAtlas = resolve; });
    }
    if (query === 'Beta') return new Promise(resolve => { finishBeta = resolve; });
    return Promise.resolve({ projects: [], chats: [] });
  });
  render(<SearchModal open onOpenChange={vi.fn()} />);
  const input = screen.getByRole('combobox');

  fireEvent.change(input, { target: { value: 'Atlas' } });
  const old = await screen.findByRole('option', { name: /Old Atlas/ });
  expect(old).toBeVisible();
  await waitFor(() => expect(input).toHaveAttribute('aria-activedescendant', old.id));

  fireEvent.change(input, { target: { value: 'Beta' } });
  expect(input).not.toHaveAttribute('aria-activedescendant');
  await waitFor(() => expect(searchWorkspace).toHaveBeenLastCalledWith('Beta', expect.any(AbortSignal)));
  expect(screen.queryByRole('option', { name: /Old Atlas/ })).not.toBeInTheDocument();

  fireEvent.change(input, { target: { value: 'Atlas' } });
  expect(screen.queryByRole('option', { name: /Old Atlas/ })).not.toBeInTheDocument();
  await waitFor(() => expect(atlasRequests).toBe(2));
  const beta = vi.mocked(searchWorkspace).mock.calls.find(([term]) => term === 'Beta');
  expect(beta?.[1]?.aborted).toBe(true);
  expect(screen.queryByRole('option', { name: /Old Atlas/ })).not.toBeInTheDocument();
  expect(screen.getByText('Searching...')).toBeVisible();
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).not.toHaveBeenCalled();

  await act(async () => { finishAtlas(results('new-id', 'New Atlas')); });
  await act(async () => { finishBeta(results('beta-id', 'Beta project')); });
  expect(screen.queryByRole('option', { name: /Beta project/ })).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole('option', { name: /New Atlas/ }));
  expect(push).toHaveBeenCalledWith('/projects/new-id');
});

test.each(['ctrlKey', 'metaKey'])('holding %s+K toggles workspace search only once', async modifier => {
  vi.mocked(searchWorkspace).mockReset().mockResolvedValue(results('id', 'Atlas'));
  render(<AppShell>Workspace</AppShell>);
  const shortcut = { key: 'k', [modifier]: true };
  expect(fireEvent.keyDown(document.body, { ...shortcut, isComposing: true })).toBe(true);
  expect(screen.queryByRole('dialog')).toBeNull();
  fireEvent.keyDown(document.body, shortcut);
  const input = await screen.findByRole('combobox');
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();

  expect(fireEvent.keyDown(input, { ...shortcut, repeat: true })).toBe(false);
  expect(input).toBeVisible();
  expect(searchWorkspace).toHaveBeenCalledTimes(1);

  fireEvent.keyUp(input, shortcut);
  fireEvent.keyDown(input, shortcut);
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
});
