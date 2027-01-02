import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { emitChatLifecycleChange } from '@/lib/chat-lifecycle-events';
import { ProjectDetail } from '@/components/app/project-detail';

vi.mock('next/navigation', () => ({ useRouter: () => ({ back: vi.fn(), push: vi.fn() }) }));
vi.mock('@/components/app/composer', () => ({ Composer: () => null }));
vi.mock('@/lib/api/chats', () => ({
  createChat: vi.fn(),
  getEdgeStatus: vi.fn().mockResolvedValue({ edges: [] }),
}));

const createdAt = '2026-01-01T00:00:00Z';
const initial = {
  project: {
    id: 'p1', name: 'Atlas', description: null, instructions: null, memory: null,
    createdAt, updatedAt: createdAt, starred: false, visibility: 'private' as const,
  },
  chats: [],
  files: [],
};
const record = {
  id: 'f1', filename: 'brief.txt', mimeType: 'text/plain', sizeBytes: 1,
  sourceType: 'upload', indexStatus: 'indexed', indexedAt: null, createdAt,
};

function setup() {
  const request = vi.fn().mockResolvedValueOnce(Response.json(initial));
  vi.stubGlobal('fetch', request);
  const user = userEvent.setup();
  const file = new File(['x'], record.filename, { type: record.mimeType });
  const { container } = render(<ProjectDetail initial={initial} />);
  const input = container.querySelector<HTMLInputElement>('input[type=file]')!;
  const methods = () => request.mock.calls.map(([, init]) => init?.method ?? 'GET');
  return { request, user, file, input, methods };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

it('identifies the file for each Indexed indicator after the project refreshes', async () => {
  const files = [record, { ...record, id: 'f2', filename: 'notes.txt' }];
  vi.stubGlobal('fetch', vi.fn().mockResolvedValueOnce(Response.json({ ...initial, files })));
  render(<ProjectDetail initial={initial} />);

  const indicators = await screen.findAllByRole('img', { name: 'Indexed' });
  expect(indicators).toHaveLength(2);
  expect(indicators[0]).toHaveAccessibleDescription('brief.txt');
  expect(indicators[1]).toHaveAccessibleDescription('notes.txt');
});

it('allows choosing the same file again after a failed upload', async () => {
  const { request, user, file, input, methods } = setup();
  request
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ file: record }, { status: 201 }))
    .mockResolvedValueOnce(Response.json({ ...initial, files: [record] }));

  await user.upload(input, file);
  const error = screen.queryByRole('alert')?.textContent;
  await user.upload(input, file);

  expect(methods()).toEqual(['GET', 'POST', 'POST', 'GET']);
  expect(request.mock.calls[2]![0]).toBe('/api/projects/p1/files');
  expect(request.mock.calls[2]![1].body.get('file')).toBe(file);
  expect(error).toMatch(/upload/i);
  expect(await screen.findByText(record.filename)).toBeVisible();
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
});

it('retries just the file list after a confirmed upload', async () => {
  const { request, user, file, input, methods } = setup();
  request
    .mockResolvedValueOnce(Response.json({ file: record }, { status: 201 }))
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ ...initial, files: [record] }));

  await user.upload(input, file);
  expect(screen.getByRole('alert')).toHaveTextContent(/file uploaded/i);
  await user.click(screen.getByRole('button', { name: 'Refresh files' }));

  expect(await screen.findByText(record.filename)).toBeVisible();
  expect(methods()).toEqual(['GET', 'POST', 'GET', 'GET']);
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
});

it('lets users check an unreadable upload response without submitting the file again', async () => {
  const { request, user, file, input, methods } = setup();
  request
    .mockResolvedValueOnce(new Response('{"file":', { status: 201 }))
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ ...initial, files: [record] }));

  await user.upload(input, file);
  expect(screen.getByRole('alert')).toHaveTextContent(/could not confirm/i);
  await user.click(screen.getByRole('button', { name: 'Refresh files' }));
  expect(screen.getByRole('alert')).toHaveTextContent(/could not confirm/i);
  await user.click(screen.getByRole('button', { name: 'Refresh files' }));

  expect(await screen.findByText(record.filename)).toBeVisible();
  expect(methods()).toEqual(['GET', 'POST', 'GET', 'GET']);
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
});

it('prevents overlapping uploads until the file list refresh completes', async () => {
  const { request, user, file, input, methods } = setup();
  let finish!: (response: Response) => void;
  const pending = new Promise<Response>((resolve) => { finish = resolve; });
  request
    .mockResolvedValueOnce(Response.json({ file: record }, { status: 201 }))
    .mockReturnValueOnce(pending);

  await user.upload(input, file);
  const upload = screen.getByRole('button', { name: 'Upload file' });
  expect(upload).toBeDisabled();
  expect(input).toBeDisabled();
  finish(Response.json({ ...initial, files: [record] }));
  expect(await screen.findByText(record.filename)).toBeVisible();
  expect(upload).toBeEnabled();
  expect(input).toBeEnabled();
  expect(methods()).toEqual(['GET', 'POST', 'GET']);
});

it.each(['earlier', 'later'])('only the current file list settles the upload when the %s read returns first', async first => {
  const { request, user, file, input, methods } = setup();
  const earlier = Promise.withResolvers<Response>();
  const later = Promise.withResolvers<Response>();
  request.mockResolvedValueOnce(Response.json({ file: record }, { status: 201 }))
    .mockReturnValueOnce(earlier.promise).mockReturnValueOnce(later.promise);
  await user.upload(input, file);
  act(() => emitChatLifecycleChange({ action: 'delete', chatId: 'other' }));
  const settleEarlier = () => act(async () => earlier.resolve(new Response(null, { status: 503 })));
  if (first === 'earlier') {
    await settleEarlier();
    expect(input).toBeDisabled();
  }
  await act(async () => later.resolve(Response.json({ ...initial, files: [record] })));
  expect(await screen.findByText(record.filename)).toBeVisible();
  expect(input).toBeEnabled();
  if (first === 'later') await settleEarlier();
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  expect(methods()).toEqual(['GET', 'POST', 'GET', 'GET']);
});

it('keeps a pending upload locked across an unrelated refresh and a failed replacement read', async () => {
  const { request, user, file, input, methods } = setup();
  const upload = Promise.withResolvers<Response>();
  const stale = Promise.withResolvers<Response>();
  request.mockReturnValueOnce(upload.promise)
    .mockResolvedValueOnce(Response.json(initial))
    .mockReturnValueOnce(stale.promise)
    .mockResolvedValueOnce(new Response(null, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ ...initial, files: [record] }));
  await user.upload(input, file);
  const refresh = () => act(async () => emitChatLifecycleChange({ action: 'delete', chatId: 'other' }));
  await refresh();
  expect(input).toBeDisabled();
  await act(async () => upload.resolve(Response.json({ file: record }, { status: 201 })));
  await refresh();
  expect(screen.getByRole('alert')).toHaveTextContent(/file uploaded/i);
  await user.click(screen.getByRole('button', { name: 'Refresh files' }));
  await act(async () => stale.resolve(Response.json(initial)));
  expect(screen.getByText(record.filename)).toBeVisible();
  expect(input).toBeEnabled();
  expect(methods().filter(method => method === 'POST')).toHaveLength(1);
});
