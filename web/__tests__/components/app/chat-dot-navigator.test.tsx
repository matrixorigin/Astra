import type { RefObject } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { ChatDotNavigator } from '@/components/app/chat-dot-navigator';
import type { ChatMessage } from '@/lib/api/types';

function message(role: ChatMessage['role'], content: string): Pick<ChatMessage, 'role' | 'content'> {
  return { role, content };
}

function userMessage(index: number): Pick<ChatMessage, 'role' | 'content'> {
  return message('user', `User input ${index}`);
}

function renderNavigator(
  messages: Pick<ChatMessage, 'role' | 'content'>[],
  container = document.createElement('div'),
) {
  const scrollContainerRef = { current: container } as RefObject<HTMLDivElement | null>;

  render(<ChatDotNavigator messages={messages} scrollContainerRef={scrollContainerRef} />);
}

function makeScrollableContainer() {
  const container = document.createElement('div');
  const scrollTo = vi.fn();

  Object.defineProperties(container, {
    clientHeight: { configurable: true, value: 400 },
    scrollHeight: { configurable: true, value: 1200 },
    scrollTop: { configurable: true, writable: true, value: 100 },
    scrollTo: { configurable: true, value: scrollTo },
  });
  container.getBoundingClientRect = vi.fn(() => ({ top: 20 }) as DOMRect);

  return { container, scrollTo };
}

function appendMessageAnchor(container: HTMLElement, index: number, top: number) {
  const element = document.createElement('div');
  element.dataset.chatMessageIndex = String(index);
  element.getBoundingClientRect = vi.fn(() => ({ top }) as DOMRect);
  container.appendChild(element);
  return element;
}

function longConversation(): Pick<ChatMessage, 'role' | 'content'>[] {
  return [
    userMessage(1),
    message('assistant', 'Assistant response 1'),
    userMessage(2),
    message('assistant', 'Assistant response 2'),
    userMessage(3),
    message('assistant', 'Assistant response 3'),
    userMessage(4),
  ];
}

describe('ChatDotNavigator', () => {
  it('stays hidden until the first message exists', () => {
    renderNavigator([]);
    expect(screen.queryByRole('navigation', { name: 'Message navigation' })).not.toBeInTheDocument();
  });

  it('stays hidden for short conversations', () => {
    renderNavigator([message('user', 'Build a dashboard')]);
    expect(screen.queryByRole('navigation', { name: 'Message navigation' })).not.toBeInTheDocument();
  });

  it('appears only once conversation navigation is useful', () => {
    renderNavigator(longConversation());

    expect(screen.getByRole('navigation', { name: 'Message navigation' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Jump to Msg 1: User input 1' })).toBeInTheDocument();
    expect(screen.getAllByRole('button')).toHaveLength(4);
  });

  it('labels assistant anchors with the preceding user input', () => {
    renderNavigator([
      message('user', 'Explain retries'),
      message('assistant', 'Use backoff'),
      message('assistant', 'Add jitter'),
      userMessage(2),
      userMessage(3),
      message('assistant', 'Third response'),
      userMessage(4),
    ]);

    expect(screen.getByRole('button', { name: 'Jump to Msg 3: Explain retries' })).toBeInTheDocument();
  });

  it('distinguishes nearby four-digit anchors that share a user preview', () => {
    renderNavigator([
      ...Array.from({ length: 1000 }, (_, index) => userMessage(index + 1)),
      message('user', 'Explain retries'),
      message('assistant', 'Use backoff'),
    ]);

    const [question, answer] = screen.getAllByRole('button').slice(-2);
    expect([question.textContent, answer.textContent]).toEqual([
      'Msg 1001: Explain retries',
      'Msg 1002: Explain retries',
    ]);
    expect(question).toHaveAccessibleName('Jump to Msg 1001: Explain retries');
    expect(answer).toHaveAccessibleName('Jump to Msg 1002: Explain retries');
  });

  it('compacts long user inputs in labels', () => {
    renderNavigator([
      message(
        'user',
        'Summarize this long request with multiple\n\nspaces and enough extra words to require a compact preview in the navigator tooltip.',
      ),
      message('assistant', 'First response'),
      userMessage(2),
      message('assistant', 'Second response'),
      userMessage(3),
      message('assistant', 'Third response'),
      userMessage(4),
    ]);

    expect(screen.getByText('Msg 1: Summarize this long request with multiple spaces and enough extra words to...')).toBeInTheDocument();
  });

  it.each([
    ['surrogate pair', '中'.repeat(76), '😀'],
    ['combining mark', '中'.repeat(76), 'e\u0301'],
    ['emoji ZWJ sequence', '中'.repeat(75), '👩🏽‍💻'],
  ])('does not split a %s when compacting its preview', (_kind, prefix, grapheme) => {
    renderNavigator([
      message('user', prefix + grapheme + '文'.repeat(8)),
      ...longConversation().slice(1),
    ]);

    expect(screen.getByRole('button', { name: `Jump to Msg 1: ${prefix}...` })).toBeInTheDocument();
  });

  it('preserves a complete emoji at the preview boundary', () => {
    const prefix = '中'.repeat(75) + '😀';
    renderNavigator([
      message('user', prefix + '文'.repeat(8)),
      ...longConversation().slice(1),
    ]);

    expect(screen.getByRole('button', { name: `Jump to Msg 1: ${prefix}...` })).toBeInTheDocument();
  });

  it.each([
    ['empty', '  \n  ', 'Jump to Msg 1'],
    ['ASCII at limit', 'a'.repeat(80), `Jump to Msg 1: ${'a'.repeat(80)}`],
    ['ASCII beyond limit', 'a'.repeat(81), `Jump to Msg 1: ${'a'.repeat(77)}...`],
    ['Chinese at limit', '中'.repeat(80), `Jump to Msg 1: ${'中'.repeat(80)}`],
    ['Chinese beyond limit', '中'.repeat(81), `Jump to Msg 1: ${'中'.repeat(77)}...`],
    ['emoji at limit', '中'.repeat(78) + '😀', `Jump to Msg 1: ${'中'.repeat(78)}😀`],
  ])('retains existing %s preview behavior', (_kind, input, label) => {
    renderNavigator([
      message('user', input),
      ...longConversation().slice(1),
    ]);
    expect(screen.getByRole('button', { name: label })).toBeInTheDocument();
  });

  it.each([800, 799.5])('activates the final dot at scroll position %s even when its message is below the tracking line', (scrollTop) => {
    const { container } = makeScrollableContainer();
    container.scrollTop = scrollTop;
    appendMessageAnchor(container, 4, 100);
    appendMessageAnchor(container, 5, 150);
    appendMessageAnchor(container, 6, 300);

    renderNavigator(longConversation(), container);

    expect(screen.getByRole('button', { name: 'Jump to Msg 7: User input 4' })).toHaveClass('active');
  });

  it('keeps the tracked dot active when the user has not reached the bottom', () => {
    const { container } = makeScrollableContainer();
    container.scrollTop = 700;
    appendMessageAnchor(container, 4, 100);
    appendMessageAnchor(container, 5, 150);
    appendMessageAnchor(container, 6, 300);

    renderNavigator(longConversation(), container);

    expect(screen.getByRole('button', { name: 'Jump to Msg 5: User input 3' })).toHaveClass('active');
    expect(screen.getByRole('button', { name: 'Jump to Msg 7: User input 4' })).not.toHaveClass('active');
  });

  it('exposes exactly one current location as the conversation scrolls', () => {
    const { container } = makeScrollableContainer();
    appendMessageAnchor(container, 4, 100);
    appendMessageAnchor(container, 5, 150);
    renderNavigator(longConversation(), container);

    const current = () => screen.getByRole('button', { current: 'location' });
    expect(current()).toHaveAccessibleName('Jump to Msg 5: User input 3');

    container.scrollTop = 800;
    fireEvent.scroll(container);
    expect(current()).toHaveAccessibleName('Jump to Msg 7: User input 4');

    container.scrollTop = 100;
    fireEvent.scroll(container);
    expect(current()).toHaveAccessibleName('Jump to Msg 5: User input 3');
  });

  it('scrolls the chat container to an anchored message', async () => {
    const user = userEvent.setup();
    const { container, scrollTo } = makeScrollableContainer();
    appendMessageAnchor(container, 0, 220);

    renderNavigator(longConversation(), container);

    await user.click(screen.getByRole('button', { name: 'Jump to Msg 1: User input 1' }));

    expect(scrollTo).toHaveBeenCalledWith({ top: 300, behavior: 'smooth' });
  });

  it('scrolls to the bottom for the last message anchor', async () => {
    const user = userEvent.setup();
    const { container, scrollTo } = makeScrollableContainer();
    appendMessageAnchor(container, 6, 700);

    renderNavigator(longConversation(), container);

    await user.click(screen.getByRole('button', { name: 'Jump to Msg 7: User input 4' }));

    expect(scrollTo).toHaveBeenCalledWith({ top: 800, behavior: 'smooth' });
  });
});
