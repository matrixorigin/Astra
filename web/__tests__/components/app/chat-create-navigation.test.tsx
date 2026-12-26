import { StrictMode } from 'react';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { HomeScreen } from '@/components/app/home-screen';
import { ProjectDetail } from '@/components/app/project-detail';
import { createChat } from '@/lib/api/chats';
import { getProject } from '@/lib/api/projects';
import type { CreateChatResponse, ProjectDetail as ProjectData } from '@/lib/api/types';

const router = vi.hoisted(() => ({ push: vi.fn(), replace: vi.fn(), back: vi.fn() }));
vi.mock('next/navigation', () => ({ useRouter: () => router }));
vi.mock('@/lib/api/chats', () => ({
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

it.each([
  ['home', 'replace', '/chats/c1'],
  ['project', 'push', '/projects/p1/chats/c1'],
  ['home login', 'push', '/login?next=/'],
] as const)('only redirects from the submitting page after %s chat creation', async (page, method, route) => {
  async function submit() {
    const pending = Promise.withResolvers<CreateChatResponse>();
    vi.mocked(createChat).mockReturnValueOnce(pending.promise);
    const view = render(
      <StrictMode>{page === 'project' ? <ProjectDetail initial={initial} /> : <HomeScreen />}</StrictMode>,
    );
    await screen.findByText('Test model');
    const editor = screen.getByRole('textbox');
    editor.textContent = 'Open a new chat';
    fireEvent.input(editor);
    fireEvent.click(screen.getByRole('button', { name: 'Send message' }));
    return {
      unmount: view.unmount,
      finish: () => act(async () => {
        if (page === 'home login') pending.reject(new Error('AUTH_REQUIRED'));
        else pending.resolve({ chatId: 'c1', messageId: 'm1' });
      }),
    };
  }

  const previous = await submit();
  expect(createChat).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
    message: 'Open a new chat', projectId: page === 'project' ? 'p1' : null,
  }));
  previous.unmount();
  const current = await submit();
  expect(createChat).toHaveBeenCalledTimes(2);
  await previous.finish();
  expect(router.replace).not.toHaveBeenCalled();
  expect(router.push).not.toHaveBeenCalled();
  await current.finish();
  expect(router[method]).toHaveBeenCalledExactlyOnceWith(route);
});
