import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { SearchModal } from '@/components/app/search-modal';
import { searchWorkspace } from '@/lib/api/search';
import { createChatWithMessage, createProject, searchData } from '@/lib/api/web-store';
import type { SearchResponse } from '@/lib/api/types';

const push = vi.hoisted(() => vi.fn());
vi.mock('next/navigation', () => ({ useRouter: () => ({ push }) }));
vi.mock('@/lib/api/search', () => ({ searchWorkspace: vi.fn() }));

const owner = 'search-modal-test';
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

beforeEach(() => {
  globalThis.__astraWebStores = undefined;
  push.mockClear();
  vi.mocked(searchWorkspace).mockReset().mockImplementation(async query => searchData(owner, query));
});

function openSearch() {
  render(<SearchModal open onOpenChange={() => {}} />);
  return screen.getByRole('combobox');
}

test('shows project-description and chat-preview matches from the workspace search', async () => {
  createProject(owner, { name: 'Atlas', description: 'Notes from Kyoto' });
  const chat = await createChatWithMessage(owner, {
    message: 'This discussion starts with a deliberately long title before we reach Kyoto.',
    model: 'test-model',
    options: { webSearch: false, thinking: false },
  });
  const matches = searchData(owner, 'Kyoto');
  expect(matches.projects.map(p => p.name)).toEqual(['Atlas']);
  expect(matches.chats.map(c => c.id)).toEqual([chat.chatId]);
  expect(matches.chats[0]!.title).not.toContain('Kyoto');

  const input = openSearch();
  fireEvent.change(input, { target: { value: 'Kyoto' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('Kyoto', expect.any(AbortSignal)));
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();
  expect(input).toHaveAccessibleName('Search chats and projects');
  const row = screen.getByRole('option', { name: /This discussion/ });
  fireEvent.click(row);
  expect(push).toHaveBeenCalledWith(`/chats/${chat.chatId}`);
});

test('a new query does not leave previous results selectable during the debounce or the request', async () => {
  createProject(owner, { name: 'Atlas', description: 'First trip' });
  let finish!: (results: SearchResponse) => void;
  vi.mocked(searchWorkspace).mockImplementation(query => query === 'elsewhere'
    ? new Promise(resolve => { finish = resolve; })
    : Promise.resolve(searchData(owner, query)));

  const input = openSearch();
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();
  fireEvent.change(input, { target: { value: 'elsewhere' } });
  expect(screen.queryByRole('option')).not.toBeInTheDocument();
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('elsewhere', expect.any(AbortSignal)));
  expect(screen.queryByRole('option')).not.toBeInTheDocument();
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).not.toHaveBeenCalled();
  await act(async () => { finish(searchData(owner, 'elsewhere')); });
  expect(screen.getByText('No results for "elsewhere"')).toBeVisible();
});

test('does not report no matches when searching the workspace fails', async () => {
  vi.mocked(searchWorkspace).mockImplementation(query => query === 'kyoto'
    ? Promise.reject(new Error('503'))
    : Promise.resolve(searchData(owner, query)));

  const input = openSearch();
  fireEvent.change(input, { target: { value: 'kyoto' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('kyoto', expect.any(AbortSignal)));
  expect(await screen.findByText('Workspace search is unavailable. Try again.')).toBeVisible();
  expect(screen.queryByText('No results for "kyoto"')).not.toBeInTheDocument();
  vi.mocked(searchWorkspace).mockResolvedValueOnce(searchData(owner, 'kyoto'));
  fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
  expect(await screen.findByText('No results for "kyoto"')).toBeVisible();
  expect(searchWorkspace).toHaveBeenLastCalledWith('kyoto', expect.any(AbortSignal));
  expect(push).not.toHaveBeenCalled();
});

test('Enter retries the failed query and returns focus to the input for keyboard selection', async () => {
  const user = userEvent.setup();
  const project = createProject(owner, { name: 'Atlas', description: 'Kyoto' });
  vi.mocked(searchWorkspace).mockImplementation(query => query === 'kyoto'
    ? Promise.reject(new Error('503'))
    : Promise.resolve(searchData(owner, query)));

  const input = openSearch();
  await user.type(input, 'kyoto');
  const retry = await screen.findByRole('button', { name: 'Retry' });
  await user.tab();
  expect(retry).toHaveFocus();

  vi.mocked(searchWorkspace).mockResolvedValueOnce(searchData(owner, 'kyoto'));
  await user.keyboard('{Enter}');
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();
  expect(vi.mocked(searchWorkspace).mock.calls.filter(([query]) => query === 'kyoto')).toHaveLength(2);
  expect(input).toHaveFocus();
  expect(push).not.toHaveBeenCalled();

  await user.keyboard('{Enter}');
  expect(push).toHaveBeenCalledWith(`/projects/${project.id}`);
});

test('ignores a failed obsolete query after a newer query succeeds', async () => {
  createProject(owner, { name: 'Atlas' });
  let rejectOld!: (reason: Error) => void;
  vi.mocked(searchWorkspace).mockImplementation(query => query === 'old'
    ? new Promise((_resolve, reject) => { rejectOld = reject; })
    : Promise.resolve(searchData(owner, query)));

  const input = openSearch();
  fireEvent.change(input, { target: { value: 'old' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('old', expect.any(AbortSignal)));
  fireEvent.change(input, { target: { value: 'Atlas' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('Atlas', expect.any(AbortSignal)));
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();
  await act(async () => { rejectOld(new Error('stale lookup failure')); });
  expect(screen.getByRole('option', { name: /Atlas/ })).toBeVisible();
  expect(screen.queryByText('Workspace search is unavailable. Try again.')).not.toBeInTheDocument();
});

test('keyboard selection distinguishes search results with identical titles', async () => {
  const older = createProject(owner, { name: 'Travel' });
  createProject(owner, { name: 'Travel' });
  const input = openSearch();
  fireEvent.change(input, { target: { value: 'Travel' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('Travel', expect.any(AbortSignal)));
  const rows = await screen.findAllByRole('option', { name: /Travel/ });
  expect(rows).toHaveLength(2);
  fireEvent.keyDown(input, { key: 'Home' });
  fireEvent.keyDown(input, { key: 'ArrowDown' });
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).toHaveBeenCalledWith(`/projects/${older.id}`);
});
