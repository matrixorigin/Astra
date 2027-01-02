import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ProjectDetail } from '@/components/app/project-detail';
import { getEdgeStatus } from '@/lib/api/chats';
import type { EdgeStatusResponse, ProjectDetail as ProjectDetailData } from '@/lib/api/types';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';

vi.mock('next/navigation', () => ({ useRouter: () => ({ back: vi.fn(), push: vi.fn() }) }));
vi.mock('@/components/app/composer', () => ({
  Composer: (props: {
    edgeWorkspaces?: EdgeStatusResponse['edges'];
    edgeWorkspacesError?: string | null;
    edgeWorkspacesLoading?: boolean;
    onRefreshEdgeWorkspaces?: () => void;
  }) => (
    <div>
      <div data-testid="project-edge-count">{props.edgeWorkspaces?.length ?? 0}</div>
      <div data-testid="project-edge-error">{props.edgeWorkspacesError ?? ''}</div>
      <div data-testid="project-edge-loading">{String(props.edgeWorkspacesLoading)}</div>
      <button type="button" onClick={() => props.onRefreshEdgeWorkspaces?.()}>
        Refresh project environments
      </button>
    </div>
  ),
}));
vi.mock('@/components/app/chat-row', () => ({ ChatRow: () => null }));
vi.mock('@/components/app/knowledge-item', () => ({ KnowledgeItem: () => null }));
vi.mock('@/lib/api/chats', () => ({
  createChat: vi.fn(),
  getEdgeStatus: vi.fn().mockResolvedValue({ edges: [] }),
}));
afterEach(() => { vi.unstubAllGlobals(); });

function detail(instructions: string): ProjectDetailData {
  return {
    project: {
      id: 'project-1', name: 'Test project', description: null, instructions, memory: null,
      createdAt: '2026-12-19T00:00:00Z', updatedAt: '2026-12-19T00:00:00Z',
      starred: false, visibility: 'private',
    },
    chats: [],
    files: [],
  };
}

function response(instructions: string): Response {
  return Response.json(detail(instructions));
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

function setup({ holdSave = false } = {}) {
  const pending = [deferred<Response>(), deferred<Response>()] as const;
  const saveResponse = deferred<Response>();
  const put = vi.fn();
  let reads = 0;
  vi.stubGlobal('fetch', vi.fn(async (path: string, init?: RequestInit) => {
    expect(path).toBe('/api/projects/project-1');
    if (init?.method === 'PUT') {
      const { instructions } = JSON.parse(String(init.body));
      put(instructions);
      return holdSave ? saveResponse.promise : response(instructions);
    }
    const nextRead = pending[reads++];
    if (!nextRead) throw new Error('Unexpected project refresh');
    return nextRead.promise;
  }));
  render(<ProjectDetail initial={detail('Original text')} />);
  expect(reads).toBe(1);
  return {
    put, readCount: () => reads,
    async resolveSave(instructions: string) {
      await act(async () => { saveResponse.resolve(response(instructions)); await saveResponse.promise; });
    },
    async resolveRead(index: 0 | 1, instructions: string, name = 'Test project') {
      const next = detail(instructions);
      next.project.name = name;
      await act(async () => { pending[index].resolve(Response.json(next)); });
    },
    async failRead() {
      await act(async () => { pending[0].resolve(new Response(null, { status: 503 })); });
    },
  };
}

function edit(value: string) {
  fireEvent.click(screen.getByRole('button', { name: 'Edit instructions' }));
  fireEvent.change(screen.getByRole('textbox'), { target: { value } });
}

async function save() {
  fireEvent.click(screen.getByRole('button', { name: 'Save' }));
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
}

it('links All projects to the project list regardless of browser history', async () => {
  const f = setup();
  await f.resolveRead(0, 'Original text');
  expect(screen.getByRole('link', { name: /All projects/ })).toHaveAttribute('href', '/projects');
});

describe('ProjectDetail instruction refresh ordering', () => {
  it('applies a completed refresh and a subsequent save in order', async () => {
    const f = setup();
    await f.resolveRead(0, 'Current text');
    expect(screen.getByText('Current text')).toBeInTheDocument();
    edit('Saved text');
    await save();
    expect(f.put).toHaveBeenCalledExactlyOnceWith('Saved text');
    expect(screen.getByText('Saved text')).toBeInTheDocument();
  });
  it('does not replace saved instructions with an older GET result', async () => {
    const f = setup();
    edit('Saved text');
    await save();
    expect(f.put).toHaveBeenCalledWith('Saved text');
    expect(screen.getByText('Saved text')).toBeInTheDocument();
    await f.resolveRead(0, 'Original text');
    expect(screen.getByText('Saved text')).toBeInTheDocument();
    expect(screen.queryByText('Original text')).not.toBeInTheDocument();
  });
  it.each(['read', 'save'])('keeps independent changes when %s completes first', async first => {
    const f = setup({ holdSave: true });
    await f.resolveRead(0, 'Original text');
    edit('Saved text');
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    act(() => { emitChatLifecycleChange({ action: 'create', chatId: 'new-chat' }); });
    const read = () => f.resolveRead(1, 'Original text', 'Renamed project');
    if (first === 'read') await read();
    await f.resolveSave('Saved text');
    if (first === 'save') await read();
    expect(screen.getByText('Renamed project')).toBeVisible();
    expect(screen.getByText('Saved text')).toBeVisible();
  });

  it('retains the last detail on refresh failure and retries explicitly', async () => {
    const f = setup();
    await f.failRead();
    expect(screen.getByRole('alert')).toHaveTextContent('Could not refresh');
    expect(screen.getByText('Original text')).toBeVisible();
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    await f.resolveRead(1, 'Recovered');
    expect(screen.getByText('Recovered')).toBeVisible();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('preserves a second unsaved draft when GET from before saving returns', async () => {
    const f = setup();
    edit('Saved text');
    await save();
    edit('Second unsaved edit');
    await f.resolveRead(0, 'Original text');
    expect(screen.getByRole('textbox')).toHaveValue('Second unsaved edit');
    expect(f.put).toHaveBeenCalledTimes(1);
  });
  it('shows a valid refresh on the card without resetting an open draft', async () => {
    const f = setup();
    await f.resolveRead(0, 'Fresh text');
    expect(screen.getByText('Fresh text')).toBeInTheDocument();
    edit('My unsaved draft');
    act(() => { emitChatLifecycleChange({ action: 'create', chatId: 'new-chat' }); });
    expect(f.readCount()).toBe(2);
    await f.resolveRead(1, 'Latest server instructions');
    expect(screen.getByRole('textbox')).toHaveValue('My unsaved draft');
    expect(screen.getByText('Latest server instructions')).toBeInTheDocument();
    expect(f.put).not.toHaveBeenCalled();
  });
});

it('opens the confirmed instructions if the editor was reopened during a save', async () => {
  const f = setup({ holdSave: true });
  await f.resolveRead(0, 'Original text');
  edit('Saved text');
  fireEvent.click(screen.getByRole('button', { name: 'Save' }));
  const confirm = vi.spyOn(window, 'confirm').mockReturnValue(true);
  try {
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    fireEvent.click(screen.getByRole('button', { name: 'Edit instructions' }));
    expect(screen.getByRole('textbox')).toHaveAttribute('readonly');
    await f.resolveSave('Saved text');
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled();
    expect(screen.getByRole('textbox')).toHaveValue('Saved text');
  } finally {
    confirm.mockRestore();
  }
});

it('describes the current character count on the project instructions field', async () => {
  const f = setup();
  await f.resolveRead(0, 'Draft');
  fireEvent.click(screen.getByRole('button', { name: 'Edit instructions' }));
  const field = screen.getByRole('textbox', { name: 'Project instructions' });
  expect(field).toHaveAccessibleDescription('5/8000');
  fireEvent.change(field, { target: { value: 'x'.repeat(8000) } });
  expect(field).toHaveAccessibleDescription('8000/8000');
  fireEvent.change(field, { target: { value: '' } });
  expect(field).toHaveAccessibleDescription('0/8000');
});

describe('ProjectDetail edge workspace refresh ordering', () => {
  it('does not let an older response replace newer edge workspaces', async () => {
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    vi.mocked(getEdgeStatus)
      .mockReset()
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const f = setup();
    await f.resolveRead(0, 'Original text');
    fireEvent.click(screen.getByRole('button', { name: 'Refresh project environments' }));

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: 'new', hostname: 'New', workspace_dir: '/new', connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(screen.getByTestId('project-edge-count')).toHaveTextContent('1');

    await act(async () => {
      first.resolve({
        edges: [
          { edge_agent_id: 'old-1', hostname: 'Old 1', workspace_dir: '/old-1', connected_secs: 1 },
          { edge_agent_id: 'old-2', hostname: 'Old 2', workspace_dir: '/old-2', connected_secs: 1 },
        ],
      });
      await first.promise;
    });
    expect(screen.getByTestId('project-edge-count')).toHaveTextContent('1');
  });

  it('ignores an older failure and keeps the newer refresh pending', async () => {
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    vi.mocked(getEdgeStatus)
      .mockReset()
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const f = setup();
    await f.resolveRead(0, 'Original text');
    fireEvent.click(screen.getByRole('button', { name: 'Refresh project environments' }));

    await act(async () => {
      first.reject(new Error('stale failure'));
      await Promise.resolve();
    });
    expect(screen.getByTestId('project-edge-error')).toBeEmptyDOMElement();
    expect(screen.getByTestId('project-edge-loading')).toHaveTextContent('true');

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: 'new', hostname: 'New', workspace_dir: '/new', connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(screen.getByTestId('project-edge-count')).toHaveTextContent('1');
    expect(screen.getByTestId('project-edge-loading')).toHaveTextContent('false');
  });
});
