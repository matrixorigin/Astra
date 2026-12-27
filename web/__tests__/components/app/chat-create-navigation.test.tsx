import { Activity, StrictMode } from 'react';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { ProjectDetail } from '@/components/app/project-detail';
import { createChat } from '@/lib/api/chats';
import { subscribeChatLifecycleChange } from '@/lib/chat-lifecycle-events';
import { getProject } from '@/lib/api/projects';
import type { CreateChatResponse, ProjectDetail as ProjectData } from '@/lib/api/types';

const router = vi.hoisted(() => ({ push: vi.fn() }));
vi.mock('next/navigation', () => ({ useRouter: () => router }));
vi.mock('@/lib/api/chats', async (importOriginal) => ({
  ...await importOriginal<typeof import('@/lib/api/chats')>(),
  createChat: vi.fn(),
  getEdgeStatus: async () => ({ edges: [] }),
  getRuntimeCapabilities: async () => ({ tools: [] }),
}));
vi.mock('@/lib/api/projects', () => ({ getProject: vi.fn() }));
vi.mock('@/lib/api/models', () => ({
  listModels: async () => ({
    items: [{ id: 'model', name: 'Test model' }],
    defaultOfferingId: 'model',
    accesses: [],
  }),
}));

const initial: ProjectData = {
  project: {
    id: 'p1', name: 'Test project', description: null, instructions: null, memory: null,
    createdAt: '2026-12-19T00:00:00Z', updatedAt: '2026-12-19T00:00:00Z',
    starred: false, visibility: 'private',
  },
  chats: [], files: [],
};

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getProject).mockResolvedValue(initial);
});

function project(mode: 'hidden' | 'visible' = 'visible') {
  return (
    <StrictMode>
      <Activity mode={mode}><ProjectDetail initial={initial} /></Activity>
    </StrictMode>
  );
}

async function submit() {
  const request = Promise.withResolvers<CreateChatResponse>();
  vi.mocked(createChat).mockReturnValueOnce(request.promise);
  const view = render(project());
  await screen.findByText('Test model');
  const editor = screen.getByRole('textbox');
  editor.textContent = 'Start here';
  fireEvent.input(editor);
  fireEvent.click(screen.getByRole('button', { name: 'Send message' }));
  expect(createChat).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
    message: 'Start here', projectId: 'p1',
  }));
  return { view, editor, request };
}

afterEach(() => vi.unstubAllGlobals());

it.each(['current', 'unmounted', 'revisited'])('submits the first turn once without taking over another visit (%s)', async visit => {
  const cancel = vi.fn();
  const fetchStream = vi.fn(() => Promise.resolve(new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('data: {"type":"session_info","session_id":"s1","run_id":"r1"}\n\n'));
    },
    cancel,
  }))));
  vi.stubGlobal('fetch', fetchStream);
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  const { view, request } = await submit();
  if (visit === 'unmounted') view.unmount();
  if (visit === 'revisited') {
    view.rerender(project('hidden'));
    view.rerender(project('visible'));
  }
  await act(async () => request.resolve({ chatId: 'c1', messageId: 'm1' }));
  unsubscribe();
  if (visit === 'current') {
    expect(fetchStream).not.toHaveBeenCalled();
    expect(changed).not.toHaveBeenCalled();
    expect(router.push).toHaveBeenCalledExactlyOnceWith('/projects/p1/chats/c1');
  } else {
    expect(router.push).not.toHaveBeenCalled();
    expect(fetchStream).toHaveBeenCalledExactlyOnceWith('/api/chats/c1/stream', expect.objectContaining({ method: 'POST' }));
    expect(vi.mocked(fetch).mock.calls[0][1]?.body).toBeUndefined();
    expect(cancel).toHaveBeenCalledOnce();
    expect(changed).toHaveBeenCalledExactlyOnceWith({
      action: 'create', chatId: 'c1', background: { href: '/projects/p1/chats/c1', started: true },
    });
  }
});

it('does not mistake a session binding for a run or retry a lost response', async () => {
  const fetchStream = vi.fn().mockResolvedValueOnce(new Response(
    'data: {"type":"session_bound","session_id":"s1"}\n\n',
  ));
  vi.stubGlobal('fetch', fetchStream);
  const { view, request } = await submit();
  view.unmount();
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  await act(async () => request.resolve({ chatId: 'c1', messageId: 'm1' }));
  unsubscribe();
  expect(fetchStream).toHaveBeenCalledOnce();
  expect(changed).toHaveBeenCalledExactlyOnceWith({
    action: 'create', chatId: 'c1', background: { href: '/projects/p1/chats/c1', started: false },
  });
});

it('restores the project chat draft after a failed request', async () => {
  const { request, editor } = await submit();
  await act(async () => request.reject(new Error('Offline')));
  expect(router.push).not.toHaveBeenCalled();
  expect(editor).toHaveTextContent('Start here');
  expect(screen.getByRole('button', { name: 'Send message' })).toBeEnabled();
});
