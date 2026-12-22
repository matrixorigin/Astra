import { act, fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { InstructionsModal } from '@/components/app/instructions-modal';

function startSave() {
  let finish!: () => void;
  let fail!: (error: Error) => void;
  const pending = new Promise<void>((resolve, reject) => { finish = resolve; fail = reject; });
  const onSave = vi.fn().mockReturnValueOnce(pending).mockResolvedValue(undefined);
  const onOpenChange = vi.fn();
  const modal = (open: boolean) => (
    <InstructionsModal open={open} initialValue="Original" onOpenChange={onOpenChange} onSave={onSave} />
  );
  const { rerender } = render(modal(true));
  fireEvent.change(screen.getByRole('textbox'), { target: { value: 'First draft' } });
  fireEvent.click(screen.getByRole('button', { name: 'Save' }));
  expect(onSave).toHaveBeenCalledWith('First draft');
  return { onSave, onOpenChange, finish, fail, reopen() { rerender(modal(false)); rerender(modal(true)); } };
}

test('prevents unsaved typing while the submitted instructions are being saved', async () => {
  const { onSave, onOpenChange, finish } = startSave();
  const field = screen.getByRole('textbox');
  await userEvent.setup().type(field, ' more');
  expect(field).toHaveValue('First draft');
  expect(screen.getByRole('button', { name: 'Saving...' })).toBeDisabled();
  expect(onOpenChange).not.toHaveBeenCalled();
  await act(async () => finish());
  expect(onSave).toHaveBeenCalledTimes(1);
  expect(onOpenChange).toHaveBeenCalledWith(false);
});

test('retains the draft and permits a corrected retry after a failed save', async () => {
  const { onSave, onOpenChange, fail } = startSave();
  await act(async () => fail(new Error('offline')));
  expect(screen.getByRole('alert')).toBeVisible();
  expect(onOpenChange).not.toHaveBeenCalled();
  const field = screen.getByRole('textbox');
  expect(field).toHaveValue('First draft');
  await userEvent.setup().type(field, ' corrected');
  await userEvent.setup().click(screen.getByRole('button', { name: 'Save' }));
  expect(onSave).toHaveBeenLastCalledWith('First draft corrected');
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  expect(onOpenChange).toHaveBeenCalledWith(false);
});

test('a dismissed save cannot close a reopened editor when it finishes', async () => {
  const { onOpenChange, finish, reopen } = startSave();
  const confirm = vi.spyOn(window, 'confirm').mockReturnValue(true);
  try {
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    reopen();
    await act(async () => finish());
    expect(onOpenChange).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled();
  } finally {
    confirm.mockRestore();
  }
});
