import { Activity, StrictMode } from 'react';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { Composer } from '@/components/app/composer';

vi.mock('@/lib/api/chats', () => ({ getRuntimeCapabilities: async () => ({ tools: [] }) }));
vi.mock('@/lib/api/models', () => ({
  listModels: async () => ({
    items: [{ id: 'model', name: 'Test model' }], defaultOfferingId: 'model', accesses: [],
  }),
}));
vi.mock('@/lib/api/skills', () => ({
  listSkills: async () => ({ items: [{ name: 'review' }], nextCursor: null }),
}));

async function hideDuringSubmit() {
  const user = userEvent.setup();
  const pending = Promise.withResolvers<void>();
  const onSubmit = vi.fn().mockReturnValueOnce(pending.promise).mockResolvedValue(undefined);
  const composer = (mode: 'visible' | 'hidden') => (
    <StrictMode>
      <Activity mode={mode}><Composer onSubmit={onSubmit} /></Activity>
    </StrictMode>
  );
  const { rerender } = render(composer('visible'));
  const editor = screen.getByRole('textbox');
  await user.type(editor, '/rev');
  await user.click(await screen.findByRole('button', { name: /review/i }));
  await user.keyboard('Draft note');
  const send = screen.getByRole('button', { name: 'Send message' });
  await waitFor(() => expect(send).toBeEnabled());
  await user.click(send);
  expect(onSubmit).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
    text: '/review Draft note', options: expect.objectContaining({ activeSkills: ['review'] }),
  }));
  expect(editor).toBeEmptyDOMElement();
  rerender(composer('hidden'));
  expect(editor).not.toBeVisible();
  return { user, pending, onSubmit, editor, send, show: () => rerender(composer('visible')) };
}

it('restores a draft and selected skill after a hidden failure until manual retry', async () => {
  const { user, pending, onSubmit, editor, send, show } = await hideDuringSubmit();
  await act(async () => pending.reject(new Error('Submission failed')));
  show();
  await waitFor(() => expect(send).toBeEnabled());
  expect(editor).toBeVisible();
  expect(onSubmit).toHaveBeenCalledOnce();
  expect(editor.textContent).toBe('/review Draft note');
  expect(screen.getByText('/review')).toBeVisible();
  await user.click(send);
  expect(onSubmit).toHaveBeenCalledTimes(2);
  expect(onSubmit.mock.calls[1]).toEqual(onSubmit.mock.calls[0]);
  expect(editor).toBeEmptyDOMElement();
});

it('keeps a successful submission cleared after showing the composer', async () => {
  const { pending, onSubmit, editor, send, show } = await hideDuringSubmit();
  await act(async () => pending.resolve());
  show();
  await screen.findByText('Test model');
  expect(editor).toBeVisible();
  expect(editor).toHaveAttribute('contenteditable', 'true');
  expect(editor).toBeEmptyDOMElement();
  expect(send).toBeDisabled();
  expect(onSubmit).toHaveBeenCalledOnce();
});

it.each(['ArrowDown', 'ArrowUp', 'Escape'])('leaves %s to the IME while the slash menu is open', async (key) => {
  const user = userEvent.setup();
  const onSubmit = vi.fn();
  render(<Composer onSubmit={onSubmit} />);
  const editor = screen.getByRole('textbox');
  await user.type(editor, '/rev');
  const command = await screen.findByRole('button', { name: /review/i });

  expect(fireEvent.keyDown(editor, { key, isComposing: true })).toBe(true);
  expect(fireEvent.keyDown(editor, { key, keyCode: 229 })).toBe(true);
  expect(command).toBeVisible();
  expect(editor.textContent).toBe('/rev');

  expect(fireEvent.keyDown(editor, { key })).toBe(false);
  if (key === 'Escape') expect(command).not.toBeInTheDocument();
  else expect(command).toBeVisible();
  expect(onSubmit).not.toHaveBeenCalled();
});
