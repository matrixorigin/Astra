export async function openAppNavigation(evaluate, waitFor, label) {
  await waitFor(`(() => {
    const button = [...document.querySelectorAll('[aria-label="打开应用功能"]')]
      .find((candidate) => candidate.getBoundingClientRect().width > 0);
    if (button) {
      button.click();
      return true;
    }
    const mobileTrigger = [...document.querySelectorAll('.mobile-menu')]
      .find((candidate) => candidate.getBoundingClientRect().width > 0);
    mobileTrigger?.click();
    return false;
  })()`)
  const item = `(() => [...document.querySelectorAll('.app-navigation-menu:not(.ant-dropdown-hidden) .ant-dropdown-menu-item')]
    .find((candidate) => candidate.textContent.trim() === ${JSON.stringify(label)} && candidate.getBoundingClientRect().width > 0) || null)()`
  await waitFor(`(() => {
    const menuItem = ${item};
    if (!menuItem) return false;
    menuItem.click();
    return true;
  })()`)
}

// Scripted callers take the same explicit destination as the composer.
export async function sendSelectedMessage(evaluate, text, files = []) {
  const result = await evaluate(`window.astraDesktop.getSnapshot().then(({ settings }) =>
    window.astraDesktop.sendMessage({
      workspaceId: settings.activeWorkspaceId, conversationId: settings.activeConversationId ?? null,
    }, ${JSON.stringify(text)}, ${JSON.stringify(files)}))`)
  if (!result.ok) throw new Error(result.error)
}
