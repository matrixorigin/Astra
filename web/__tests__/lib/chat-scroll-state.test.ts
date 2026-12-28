import { isChatScrolledToBottom, shouldAutoScrollChat } from '@/lib/chat-scroll-state';

describe('chat scroll state', () => {
  it('treats the viewport as pinned when it is near the bottom', () => {
    expect(isChatScrolledToBottom({
      scrollHeight: 1000,
      scrollTop: 430,
      clientHeight: 500,
    })).toBe(true);
  });

  it('treats manual scrollback as unpinned before deferred messages arrive', () => {
    expect(isChatScrolledToBottom({
      scrollHeight: 1000,
      scrollTop: 200,
      clientHeight: 500,
    })).toBe(false);
  });

  it.each([
    { gap: 23, chatPinned: true, reasoningPinned: true },
    { gap: 24, chatPinned: true, reasoningPinned: false },
    { gap: 25, chatPinned: true, reasoningPinned: false },
    { gap: 79, chatPinned: true, reasoningPinned: false },
    { gap: 80, chatPinned: false, reasoningPinned: false },
    { gap: 81, chatPinned: false, reasoningPinned: false },
  ])('applies strict chat and reasoning thresholds at $gap px from the bottom', ({
    gap, chatPinned, reasoningPinned,
  }) => {
    const metrics = { scrollHeight: 1000, scrollTop: 500 - gap, clientHeight: 500 };
    expect(isChatScrolledToBottom(metrics)).toBe(chatPinned);
    expect(isChatScrolledToBottom(metrics, 24)).toBe(reasoningPinned);
  });

  it('only auto-scrolls when the user is pinned to the bottom', () => {
    expect(shouldAutoScrollChat({ pinnedToBottom: true })).toBe(true);
    expect(shouldAutoScrollChat({ pinnedToBottom: false })).toBe(false);
  });
});
