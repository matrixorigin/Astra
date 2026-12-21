import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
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
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('Kyoto'));
  expect(await screen.findByRole('option', { name: /Atlas/ })).toBeVisible();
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
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('elsewhere'));
  expect(screen.queryByRole('option')).not.toBeInTheDocument();
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).not.toHaveBeenCalled();
  await act(async () => { finish(searchData(owner, 'elsewhere')); });
  expect(screen.getByText('No results for "elsewhere"')).toBeVisible();
});

test('keyboard selection distinguishes search results with identical titles', async () => {
  const older = createProject(owner, { name: 'Travel' });
  createProject(owner, { name: 'Travel' });
  const input = openSearch();
  fireEvent.change(input, { target: { value: 'Travel' } });
  await waitFor(() => expect(searchWorkspace).toHaveBeenCalledWith('Travel'));
  const rows = await screen.findAllByRole('option', { name: /Travel/ });
  expect(rows).toHaveLength(2);
  fireEvent.keyDown(input, { key: 'Home' });
  fireEvent.keyDown(input, { key: 'ArrowDown' });
  fireEvent.keyDown(input, { key: 'Enter' });
  expect(push).toHaveBeenCalledWith(`/projects/${older.id}`);
});
