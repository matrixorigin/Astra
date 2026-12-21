import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { ChatView } from "@/components/app/chat-view";
import { ToastProvider } from "@/components/ui/toast";
import { getChat, updateChatProject } from "@/lib/api/chats";
import { listProjects } from "@/lib/api/projects";
import { createChatWithMessage, createProject, getChat as readChat, listProjects as readProjects, moveChat } from "@/lib/api/web-store";
import { subscribeChatLifecycleChange } from "@/lib/chat-lifecycle-events";
import type { ChatDetail } from "@/lib/api/types";

vi.mock("next/navigation", () => ({ useRouter: () => ({}) }));
vi.mock("@/lib/api/projects", () => ({ listProjects: vi.fn() }));
vi.mock("@/lib/api/chats", () => ({
  getChat: vi.fn(),
  updateChatProject: vi.fn(),
  getEdgeStatus: async () => ({ edges: [] }),
  getChatWorkSurface: () => new Promise(() => {}),
}));
vi.mock("@/components/app/chat-actions-menu", () => ({
  ChatActionsMenu: ({ onMove }: { onMove: () => void }) => <button onClick={onMove}>Move chat</button>,
}));
vi.mock("@/components/app/composer", () => ({ Composer: () => <textarea aria-label="Draft" /> }));
vi.mock("@/components/app/work-surface-panel", () => ({ WorkSurfacePanel: () => null }));
vi.mock("@/components/app/chat-dot-navigator", () => ({ ChatDotNavigator: () => null }));
vi.mock("@/components/app/message-bubble", () => ({
  MessageBubble: ({ message }: { message: { content: string } }) => <p>{message.content}</p>,
}));

async function openMove() {
  const owner = crypto.randomUUID();
  const source = createProject(owner, { name: "Source" });
  const target = createProject(owner, { name: "Target" });
  const { chatId } = await createChatWithMessage(owner, {
    message: "Original", model: "test", projectId: source.id,
    options: { webSearch: false, thinking: false, activeSkills: [] },
  });
  const initial = readChat(owner, chatId)!;
  initial.pendingTurn = undefined;
  initial.messages = [...initial.messages, {
    id: "live", role: "assistant", content: "Live reply", status: "streaming", createdAt: initial.chat.createdAt,
  }];
  vi.mocked(listProjects).mockResolvedValue(readProjects(owner, {}));
  vi.mocked(getChat).mockResolvedValue(initial);
  vi.mocked(updateChatProject).mockReset().mockImplementation(async (id, projectId) => (await moveChat(owner, id, projectId))!);
  const path = `/projects/${source.id}/chats/${chatId}`;
  history.replaceState(null, "", path);
  HTMLElement.prototype.scrollTo = vi.fn();
  const view = render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
  fireEvent.change(screen.getByLabelText("Draft"), { target: { value: "Keep this" } });
  fireEvent.click(screen.getByText("Move chat"));
  const button = await screen.findByText("Target");
  return { view, owner, chatId, path, target, button };
}

afterEach(() => history.replaceState(null, "", "/"));

it.each([false, true])("replaces the old link and keeps live messages and drafts (remove: %s)", async remove => {
  const { owner, chatId, target, button } = await openMove();
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  const entries = history.length;
  try {
    fireEvent.click(remove ? screen.getByText("Remove from current project") : button);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const parent = remove ? "/chats" : `/projects/${target.id}`;
    expect(readChat(owner, chatId)?.chat.projectId).toBe(remove ? null : target.id);
    expect(location.pathname).toBe(remove ? `/chats/${chatId}` : `${parent}/chats/${chatId}`);
    expect(history.length).toBe(entries);
    expect(screen.getByRole("link", { name: remove ? /Chats/ : /Target/ })).toHaveAttribute("href", parent);
    expect(screen.getByLabelText("Draft")).toHaveValue("Keep this");
    expect(screen.getByText("Live reply")).toBeInTheDocument();
    expect(changed).toHaveBeenCalledWith(expect.objectContaining({ action: "move", chatId }));
  } finally {
    unsubscribe();
  }
});

it.each([false, true])("blocks repeated moves and preserves later navigation (unmounted: %s)", async unmount => {
  const { view, owner, chatId, target, button } = await openMove();
  const request = Promise.withResolvers<ChatDetail>();
  vi.mocked(updateChatProject).mockReturnValueOnce(request.promise);
  const changed = vi.fn();
  const unsubscribe = subscribeChatLifecycleChange(changed);
  try {
    act(() => {
      fireEvent.click(button);
      fireEvent.click(screen.getByText("Remove from current project"));
    });
    if (unmount) view.unmount();
    history.replaceState(null, "", "/projects");
    await act(async () => request.resolve((await moveChat(owner, chatId, target.id))!));
    expect(updateChatProject).toHaveBeenCalledTimes(1);
    expect(location.pathname).toBe("/projects");
    expect(changed).toHaveBeenCalledWith(expect.objectContaining({ action: "move", chatId }));
  } finally {
    unsubscribe();
  }
});

it("retains the original URL on failure and permits retry", async () => {
  const { path, chatId, target, button } = await openMove();
  vi.mocked(updateChatProject).mockRejectedValueOnce(new Error("unavailable"));
  fireEvent.click(button);
  expect(await screen.findByRole("alert")).toHaveTextContent(/move/i);
  expect(location.pathname).toBe(path);
  fireEvent.click(screen.getByLabelText("Close modal"));
  fireEvent.click(screen.getByText("Move chat"));
  expect(screen.queryByRole("alert")).toBeNull();
  fireEvent.click(await screen.findByText("Target"));
  await waitFor(() => expect(location.pathname).toBe(`/projects/${target.id}/chats/${chatId}`));
});
