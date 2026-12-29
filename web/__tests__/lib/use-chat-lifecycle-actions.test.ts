import { act, renderHook } from '@testing-library/react';
import { useChatLifecycleActions } from '@/hooks/use-chat-lifecycle-actions';
import { archiveChat, clearArchivedChats, deleteChat } from '@/lib/api/chats';
import { subscribeChatLifecycleChange } from '@/lib/chat-lifecycle-events';

const router = { push: vi.fn(), replace: vi.fn(), refresh: vi.fn() };
vi.mock('next/navigation', () => ({ useRouter: () => router }));
vi.mock('@/lib/api/chats', () => ({
  archiveChat: vi.fn(),
  deleteChat: vi.fn(),
  clearArchivedChats: vi.fn(),
}));

const timestamp = '2026-01-01T00:00:00Z';
const archived = {
  chat: {
    id: 'a', title: 'A', projectId: 'p', archivedAt: timestamp,
    createdAt: timestamp, updatedAt: timestamp,
  },
  messages: [],
};
const redirect = { redirectHref: '/projects/p', replace: true };

beforeEach(() => {
  vi.clearAllMocks();
  history.replaceState(null, '', '/projects/p/chats/a');
  vi.mocked(archiveChat).mockResolvedValue(archived);
  vi.mocked(deleteChat).mockResolvedValue({ deleted: true });
  vi.mocked(clearArchivedChats).mockResolvedValue({ deleted: 1 });
});

afterEach(() => history.replaceState(null, '', '/'));

describe.each(['archive', 'delete', 'clearArchived'] as const)('%s', (action) => {
  function submit(actions: ReturnType<typeof useChatLifecycleActions>) {
    if (action === 'archive') return actions.archive('a', redirect);
    if (action === 'delete') return actions.permanentlyDelete('a', redirect);
    return actions.clearArchived();
  }

  it('still notifies listeners without redirecting a different chat', async () => {
    const { result } = renderHook(() => useChatLifecycleActions());
    const changed = vi.fn();
    const unsubscribe = subscribeChatLifecycleChange(changed);
    try {
      await act(async () => {
        const request = submit(result.current);
        // The sidebar stays mounted while navigation changes the active chat.
        history.replaceState(null, '', '/projects/p/chats/b');
        await request;
      });
      expect(changed).toHaveBeenCalledTimes(1);
      expect(changed).toHaveBeenCalledWith(expect.objectContaining({ action }));
      expect(router.replace).not.toHaveBeenCalled();
      expect(router.push).not.toHaveBeenCalled();
    } finally {
      unsubscribe();
    }
  });

  it('only redirects for a mutation naming the open chat', async () => {
    const { result } = renderHook(() => useChatLifecycleActions());
    await act(async () => { await submit(result.current); });
    expect(router.push).not.toHaveBeenCalled();
    if (action === 'clearArchived') expect(router.replace).not.toHaveBeenCalled();
    else expect(router.replace).toHaveBeenCalledWith('/projects/p');
  });
});

it('refreshes the list for a background archive without a redirect', async () => {
  history.replaceState(null, '', '/chats');
  const { result } = renderHook(() => useChatLifecycleActions());
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  await act(async () => { await result.current.archive('a'); });
  unsubscribe();
  expect(changed).toHaveBeenCalledExactlyOnceWith({ action: 'archive', chatId: 'a', archivedAt: timestamp });
  expect(router.refresh).toHaveBeenCalledTimes(1);
  expect(router.push).not.toHaveBeenCalled();
  expect(router.replace).not.toHaveBeenCalled();
});

it('keeps a later visit to the same path independent of an old archive response', async () => {
  const request = Promise.withResolvers<Awaited<ReturnType<typeof archiveChat>>>();
  vi.mocked(archiveChat).mockReturnValueOnce(request.promise);
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  const { result, rerender } = renderHook(
    (pageKey: string) => useChatLifecycleActions({ pageKey }),
    { initialProps: 'a' },
  );
  act(() => { void result.current.archive('a', redirect); });
  rerender('b');
  rerender('a');
  await act(async () => request.resolve(archived));
  unsubscribe();
  expect(changed).toHaveBeenCalledExactlyOnceWith({ action: 'archive', chatId: 'a' });
  expect(router.replace).not.toHaveBeenCalled();
});
