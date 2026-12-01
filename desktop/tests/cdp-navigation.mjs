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
