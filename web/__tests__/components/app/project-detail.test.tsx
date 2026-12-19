import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ProjectDetail } from '@/components/app/project-detail';
import type { ProjectDetail as ProjectDetailData } from '@/lib/api/types';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';

vi.mock('next/navigation', () => ({ useRouter: () => ({ back: vi.fn(), push: vi.fn() }) }));
vi.mock('@/components/app/composer', () => ({ Composer: () => null }));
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
    async resolveRead(index: 0 | 1, instructions: string) {
      await act(async () => { pending[index].resolve(response(instructions)); await pending[index].promise; });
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
  it('retires a GET started during the save when PUT succeeds', async () => {
    const f = setup({ holdSave: true });
    await f.resolveRead(0, 'Original text');
    edit('Saved text');
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(f.put).toHaveBeenCalledWith('Saved text');
    act(() => { emitChatLifecycleChange({ action: 'create' }); });
    expect(f.readCount()).toBe(2);
    await f.resolveSave('Saved text');
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    await f.resolveRead(1, 'Original text');
    expect(screen.getByText('Saved text')).toBeInTheDocument();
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
    act(() => { emitChatLifecycleChange({ action: 'create' }); });
    expect(f.readCount()).toBe(2);
    await f.resolveRead(1, 'Latest server instructions');
    expect(screen.getByRole('textbox')).toHaveValue('My unsaved draft');
    expect(screen.getByText('Latest server instructions')).toBeInTheDocument();
    expect(f.put).not.toHaveBeenCalled();
  });
});
