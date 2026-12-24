import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { SearchModal } from '@/components/app/search-modal';
import { searchWorkspace } from '@/lib/api/search';
import type { SearchResponse } from '@/lib/api/types';

const push = vi.hoisted(() => vi.fn());
vi.mock('next/navigation', () => ({ useRouter: () => ({ push }) }));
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

test.each(['', 'Atlas'])('reopening workspace search with unchanged query %j refreshes before selection', async query => {
  push.mockClear();
  vi.mocked(searchWorkspace).mockReset().mockResolvedValue(results('old-id', 'Old Atlas'));
  const onOpenChange = vi.fn();
  const { rerender } = render(<SearchModal open onOpenChange={onOpenChange} />);
  expect(await screen.findByRole('option', { name: /Old Atlas/ })).toBeVisible();
  if (query) {
    fireEvent.change(screen.getByRole('combobox'), { target: { value: query } });
    await waitFor(() => expect(searchWorkspace).toHaveBeenLastCalledWith(query));
    expect(await screen.findByRole('option', { name: /Old Atlas/ })).toBeVisible();
  }

  vi.mocked(searchWorkspace).mockClear();
  rerender(<SearchModal open={false} onOpenChange={onOpenChange} />);
  expect(searchWorkspace).not.toHaveBeenCalled();
  let finish!: (value: SearchResponse) => void;
  vi.mocked(searchWorkspace).mockImplementation(() => new Promise(resolve => { finish = resolve; }));
  vi.mocked(searchWorkspace).mockClear();
  rerender(<SearchModal open onOpenChange={onOpenChange} />);

  expect(searchWorkspace).toHaveBeenCalledWith(query);
  expect(screen.getByRole('combobox')).toHaveValue(query);
  expect(screen.queryByRole('option', { name: /Old Atlas/ })).not.toBeInTheDocument();
  expect(screen.getByText('Searching...')).toBeVisible();
  fireEvent.keyDown(screen.getByRole('combobox'), { key: 'Enter' });
  expect(push).not.toHaveBeenCalled();

  await act(async () => { finish(results('new-id', 'New Atlas')); });
  fireEvent.click(await screen.findByRole('option', { name: /New Atlas/ }));
  expect(push).toHaveBeenCalledWith('/projects/new-id');
});
