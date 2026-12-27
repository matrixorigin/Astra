import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { SlashCommandPanel } from '@/components/app/slash-command-panel';
import type { SlashCommandItem } from '@/lib/composer/slash-commands';

const command: SlashCommandItem = {
  id: 'skill:reports',
  kind: 'skill',
  value: 'reports',
  label: 'Reports',
};

function renderPanel() {
  const onSelect = vi.fn();
  render(
    <SlashCommandPanel items={[command]} loading={false} error={null} activeIndex={0} onSelect={onSelect} />,
  );
  return { onSelect, button: screen.getByRole('button', { name: /Reports/ }) };
}

it('keeps the active command visible in both directions without taking editor focus', () => {
  const items = ['Reports', 'Notes', 'Charts'].map((label) => ({ ...command, id: label, label }));
  const onSelect = vi.fn();
  const panel = (activeIndex: number) => (
    <>
      <input aria-label="Editor" />
      <SlashCommandPanel items={items} loading={false} error={null} activeIndex={activeIndex} onSelect={onSelect} />
    </>
  );
  const { rerender } = render(panel(0));
  const editor = screen.getByRole('textbox');
  editor.focus();
  const buttons = screen.getAllByRole('button');
  const list = buttons[0].parentElement!;
  // Two rows fit. Model the changing row positions as the list scrolls.
  list.getBoundingClientRect = () => new DOMRect(0, 100, 200, 80);
  buttons.forEach((row, index) => {
    row.getBoundingClientRect = () => new DOMRect(0, 100 + index * 40 - list.scrollTop, 200, 40);
  });

  rerender(panel(2));
  expect(list.scrollTop).toBe(40);
  rerender(panel(1));
  expect(list.scrollTop).toBe(40);
  rerender(panel(0));
  expect(list.scrollTop).toBe(0);
  expect(editor).toHaveFocus();
  expect(onSelect).not.toHaveBeenCalled();
});

it('selects exactly once on primary activation, preserving caret on press', async () => {
  const { onSelect, button } = renderPanel();
  const pressed = fireEvent.mouseDown(button, { button: 0 });
  expect(pressed).toBe(false);
  expect(onSelect).not.toHaveBeenCalled();
  await userEvent.setup().click(button);
  expect(onSelect).toHaveBeenCalledTimes(1);
  expect(onSelect).toHaveBeenCalledWith(command);
});

it.each([1, 2])('does not select on a non-primary mouse button (%s)', (buttonNumber) => {
  const { onSelect, button } = renderPanel();
  fireEvent.mouseDown(button, { button: buttonNumber });
  expect(onSelect).not.toHaveBeenCalled();
});

it.each(['{Enter}', ' '])('supports focused-button keyboard activation (%s)', async (key) => {
  const user = userEvent.setup();
  const { onSelect, button } = renderPanel();
  button.focus();
  await user.keyboard(key);
  expect(onSelect).toHaveBeenCalledTimes(1);
  expect(onSelect).toHaveBeenCalledWith(command);
});
