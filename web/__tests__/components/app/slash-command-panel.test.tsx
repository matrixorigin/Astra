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
