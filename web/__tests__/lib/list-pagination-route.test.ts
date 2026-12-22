// @vitest-environment node

import { NextRequest } from 'next/server';
import { GET as getChats } from '@/app/api/chats/route';
import { POST as star, DELETE as unstar } from '@/app/api/projects/[projectId]/star/route';
import { GET as getProjects } from '@/app/api/projects/route';
import { createChatWithMessage, createProject, listChats, listProjects } from '@/lib/api/web-store';

vi.mock('@/lib/api/web-store', { spy: true });
vi.mock('@/lib/api/auth-guard', () => ({
  requireRuntimeUser: async () => ({
    user: { user_id: 'pagination' },
    response: null,
    client: { sdk: {
      listRuntimeSessions: async () => ({ sessions: [] }),
      listRuns: async () => ({ runs: [] }),
    } },
  }),
}));

describe.each([
  { route: 'chats', get: getChats, list: listChats, size: 50 },
  { route: 'projects', get: getProjects, list: listProjects, size: 24 },
])('GET /api/$route pagination', ({ route, get, list, size }) => {
  beforeEach(() => {
    globalThis.__astraWebStores = undefined;
    vi.clearAllMocks();
  });

  function request(query: string) {
    return get(new NextRequest(`http://web.test/api/${route}?q=Atlas&${query}`));
  }

  it.each([
    'limit=0', 'limit=-1', 'limit=', 'limit=1.5', 'limit=Infinity', 'limit=9007199254740992',
    'cursor=-1', 'cursor=', 'cursor=1.5', 'cursor=abc', 'cursor=9007199254740992',
  ])('rejects %s before reading the store', async (query) => {
    const response = await request(query);
    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: expect.stringContaining(query.split('=')[0]) });
    expect(list).not.toHaveBeenCalled();
  });

  it('keeps the default page size and advances from cursor zero to the last item', async () => {
    for (let i = 0; i <= size; i++) {
      if (route === 'projects') {
        createProject('pagination', { name: `Atlas ${i}` });
      } else {
        await createChatWithMessage('pagination', {
          message: `Atlas ${i}`, model: 'test', options: { webSearch: false, thinking: false },
        });
      }
    }

    const first = await (await request('')).json();
    expect(first.items).toHaveLength(size);
    expect(first.nextCursor).toBe(String(size));
    const one = await (await request('cursor=0&limit=1')).json();
    expect(one).toEqual({ items: [first.items[0]], nextCursor: '1' });
    const last = await (await request(`cursor=${first.nextCursor}&limit=1`)).json();
    expect(last.items).toHaveLength(1);
    expect(first.items).not.toContainEqual(last.items[0]);
    expect(last.nextCursor).toBeNull();
  });
});

it('returns the same star and timestamp in write receipts and subsequent list pages', async () => {
  globalThis.__astraWebStores = undefined;
  const project = createProject('pagination', { name: 'Atlas' });
  const context = { params: Promise.resolve({ projectId: project.id }) };
  for (const action of [star, unstar]) {
    const response = await action(new Request('http://web.test/api/projects/' + project.id + '/star', {
      method: action === star ? 'POST' : 'DELETE',
    }), context);
    const page = await getProjects(new NextRequest('http://web.test/api/projects?cursor=0'));
    const { items } = await page.json();
    expect(items[0].starred).toBe(action === star);
    expect(await response.json()).toEqual({ starred: items[0].starred, updatedAt: items[0].updatedAt });
  }
});
