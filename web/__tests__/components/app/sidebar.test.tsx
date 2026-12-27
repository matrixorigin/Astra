import { act, fireEvent, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { Sidebar } from "@/components/app/sidebar";
import { ToastProvider } from "@/components/ui/toast";
import { clearArchivedChats, getChat } from "@/lib/api/chats";
import { getSidebarData } from "@/lib/api/sidebar";
import type { ChatDetail, SidebarData } from "@/lib/api/types";
import { emitChatLifecycleChange } from "@/lib/chat-lifecycle-events";

vi.mock("next/link", () => ({
  default: ({ href, children, prefetch: _prefetch, ...props }: { href: string; children: ReactNode; prefetch?: boolean }) => (
    <a href={href} {...props}>
      {children}
    </a>
  ),
}));

vi.mock("next/navigation", () => ({
  usePathname: () => "/chats",
  useRouter: () => ({ refresh: vi.fn(), push: vi.fn() }),
}));

vi.mock("@/components/app/chat-actions-menu", () => ({
  ChatActionsMenu: () => null,
}));

vi.mock("@/components/app/user-badge", () => ({
  UserBadge: () => null,
}));

vi.mock("@/components/ui/modal", () => ({
  Modal: ({ children }: { children: ReactNode }) => children,
}));

vi.mock("@/components/ui/sidebar-section", () => ({
  SidebarSection: ({ children }: { children: ReactNode }) => children,
}));

vi.mock("@/lib/api/sidebar", () => ({
  getSidebarData: vi.fn().mockResolvedValue({
    recentProjectGroups: [],
    recentOtherChats: [],
    untitled: [],
    archivedChats: [],
    user: { id: "u", name: "User", plan: "free" },
  }),
}));

vi.mock("@/lib/api/chats", () => ({
  getChat: vi.fn(),
  clearArchivedChats: vi.fn(),
}));

test("keeps desktop actions and navigation accessible when the sidebar collapses", async () => {
  const onSearch = vi.fn();
  render(<Sidebar onSearch={onSearch} />);
  await screen.findByText("No recent chats");

  function checkLinks() {
    expect(screen.getByRole("link", { name: "New Work" })).toHaveAttribute("href", "/works");
    expect(screen.getByRole("link", { name: "New chat" })).toHaveAttribute("href", "/");
    expect(screen.getByRole("link", { name: "Now" })).toHaveAttribute("href", "/now");
    expect(screen.getByRole("link", { name: "Work" })).toHaveAttribute("href", "/works");
    expect(screen.getByRole("link", { name: "Chats" })).toHaveAttribute("href", "/chats");
    expect(screen.getByRole("link", { name: "Projects" })).toHaveAttribute("href", "/projects");
  }

  try {
    checkLinks();
    fireEvent.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    expect(screen.getByRole("button", { name: "Expand sidebar" })).toBeInTheDocument();
    checkLinks();
    fireEvent.click(screen.getByRole("button", { name: "Search" }));
    expect(onSearch).toHaveBeenCalledTimes(1);
  } finally {
    window.localStorage.removeItem("astra.sidebar.collapsed");
  }
});

test("keeps the sidebar usable when the browser blocks preference storage", async () => {
  const storage = vi.spyOn(window, "localStorage", "get").mockImplementation(() => {
    throw new DOMException("Storage blocked", "SecurityError");
  });
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    await screen.findByText("No recent chats");
    fireEvent.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    expect(screen.getByRole("button", { name: "Expand sidebar" })).toBeEnabled();
    expect(screen.getByRole("link", { name: "Chats" })).toHaveAttribute("href", "/chats");
  } finally {
    storage.mockRestore();
  }
});

test("keeps toggling the sidebar when preference storage is full", async () => {
  const write = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
    throw new DOMException("Storage full", "QuotaExceededError");
  });
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    await screen.findByText("No recent chats");
    fireEvent.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    expect(write).toHaveBeenCalledWith("astra.sidebar.collapsed", "true");
    fireEvent.click(screen.getByRole("button", { name: "Expand sidebar" }));
    expect(screen.getByRole("button", { name: "Collapse sidebar" })).toBeEnabled();
    expect(screen.getByText("No recent chats")).toBeVisible();
  } finally {
    write.mockRestore();
  }
});

test("restores and updates the sidebar preference when storage is available", async () => {
  const key = "astra.sidebar.collapsed";
  window.localStorage.setItem(key, "true");
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    fireEvent.click(await screen.findByRole("button", { name: "Expand sidebar" }));
    expect(window.localStorage.getItem(key)).toBe("false");
    fireEvent.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    expect(window.localStorage.getItem(key)).toBe("true");
  } finally {
    window.localStorage.removeItem(key);
  }
});

test("applies both sidebar clicks when React batches the updates", async () => {
  const key = "astra.sidebar.collapsed";
  window.localStorage.setItem(key, "true");
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    const expand = await screen.findByRole("button", { name: "Expand sidebar" });
    act(() => {
      fireEvent.click(expand);
      fireEvent.click(expand);
    });
    expect(screen.getByRole("button", { name: "Expand sidebar" })).toBeEnabled();
    expect(window.localStorage.getItem(key)).toBe("true");
  } finally {
    window.localStorage.removeItem(key);
  }
});

test.each([true, false])("offers a direct link after leaving a new chat (run confirmed %s)", async (started) => {
  render(<ToastProvider><Sidebar onSearch={vi.fn()} /></ToastProvider>);
  await screen.findByText("No recent chats");
  const href = "/projects/p1/chats/c1";
  await act(async () => {
    emitChatLifecycleChange({ action: "create", chatId: "c1", background: { href, started } });
  });
  expect(screen.getByText(started ? /request started in another chat/i : /could not confirm/i)).toBeVisible();
  expect(screen.getByRole("link", { name: "Open chat" })).toHaveAttribute("href", href);
});

test("idle sidebars do not poll and visible invalidations share one refresh", async () => {
  vi.useFakeTimers();
  const read = vi.mocked(getSidebarData);
  read.mockClear();
  const sidebar = {
    recentProjectGroups: [],
    recentOtherChats: [],
    untitled: [],
    archivedChats: [],
    user: { id: "u", name: "User", plan: "free" as const },
  };
  const visibility = vi.spyOn(document, "visibilityState", "get");
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    await act(async () => { await vi.advanceTimersByTimeAsync(5 * 60_000); });
    expect(read).toHaveBeenCalledTimes(1);

    visibility.mockReturnValue("hidden");
    await act(async () => {
      document.dispatchEvent(new Event("visibilitychange"));
      emitChatLifecycleChange({ action: "create", chatId: "chat-1" });
    });
    expect(read).toHaveBeenCalledTimes(1);

    let finish!: () => void;
    read.mockImplementationOnce(() => new Promise(resolve => { finish = () => resolve(sidebar); }));
    visibility.mockReturnValue("visible");
    await act(async () => {
      document.dispatchEvent(new Event("visibilitychange"));
      emitChatLifecycleChange({ action: "archive", chatId: "chat-1" });
      emitChatLifecycleChange({ action: "delete", chatId: "chat-2" });
    });
    expect(read).toHaveBeenCalledTimes(2);
    await act(async () => { finish(); });
    expect(read).toHaveBeenCalledTimes(3);
  } finally {
    visibility.mockRestore();
    vi.useRealTimers();
  }
});

test("offers a manual retry after the first sidebar read fails", async () => {
  const read = vi.mocked(getSidebarData);
  read.mockClear();
  read.mockRejectedValueOnce(new Error("temporarily unavailable"));
  render(<Sidebar onSearch={vi.fn()} />);

  expect(await screen.findByRole("status")).toHaveTextContent("Recent chats unavailable");
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(await screen.findByText("No recent chats")).toBeVisible();
  expect(read).toHaveBeenCalledTimes(2);
});


test.each(["older response", "older failure", "early failure", "slow network"])("bounds session lookup and preserves runtime details under %s", async (completion) => {
  vi.useFakeTimers();
  const chat = vi.mocked(getChat);
  chat.mockReset();
  const time = "2026-12-19T00:00:00Z";
  vi.mocked(getSidebarData).mockResolvedValueOnce({
    recentProjectGroups: [],
    recentOtherChats: [{
      kind: "chat", id: "chat-session", title: "Session chat",
      href: "/chats/chat-session", updatedAt: time,
    }],
    untitled: [],
    archivedChats: [],
    user: { id: "u", name: "User", plan: "free" },
  });

  const detail = (backendSessionId: string | null): ChatDetail => ({
    chat: {
      id: "chat-session", title: "Session chat", projectId: null, createdAt: time, updatedAt: time,
    },
    session: { chatId: "chat-session", backendSessionId, persisted: true, messageCount: 0 },
    messages: [],
  });

  let resolveOld!: (value: ChatDetail) => void;
  let rejectOld!: (reason: Error) => void;
  let resolveReady!: (value: ChatDetail) => void;
  chat.mockImplementationOnce(() => new Promise((resolve, reject) => {
    resolveOld = resolve;
    rejectOld = reject;
  })).mockImplementationOnce(() => new Promise((resolve) => { resolveReady = resolve; }));

  const rendered = render(<Sidebar onSearch={vi.fn()} />);
  try {
    await act(async () => { await vi.advanceTimersByTimeAsync(0); });
    fireEvent.click(screen.getByRole("button", { name: "Show session info for Session chat" }));
    expect(chat).toHaveBeenCalledOnce();
    await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
    expect(chat).toHaveBeenCalledTimes(2);
    if (completion === "slow network") {
      chat.mockImplementation(() => new Promise(() => {}));
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(chat).toHaveBeenCalledTimes(10);
    }
    if (completion === "early failure") {
      await act(async () => { rejectOld(new Error("stale session error")); });
    }
    await act(async () => { resolveReady(detail("runtime-ready")); });
    expect(screen.getByText("runtime-ready")).toBeVisible();

    await act(async () => {
      if (completion === "older failure") rejectOld(new Error("stale session error"));
      else if (completion === "older response") resolveOld(detail(null));
    });
    expect(screen.getByText("runtime-ready")).toBeVisible();
    expect(screen.queryByText("Not created yet")).not.toBeInTheDocument();
    expect(screen.queryByText("stale session error")).not.toBeInTheDocument();
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(chat).toHaveBeenCalledTimes(completion === "slow network" ? 10 : 2);
  } finally {
    rendered.unmount();
    chat.mockReset();
    vi.useRealTimers();
  }
});

test("a failed cleanup refreshes archived rows without repeating a delete", async () => {
  const sidebar = (ids: string[]): SidebarData => ({
    recentProjectGroups: [], recentOtherChats: [], untitled: [],
    archivedChats: ids.map(id => ({
      kind: "chat", id, title: id, href: `/chats/${id}`, updatedAt: "2026-12-19T00:00:00Z",
    })),
    user: { id: "u", name: "User", plan: "free" },
  });
  const read = vi.mocked(getSidebarData);
  read.mockResolvedValueOnce(sidebar(["removed", "remaining"])).mockResolvedValueOnce(sidebar(["remaining"]));
  vi.mocked(clearArchivedChats).mockRejectedValueOnce(new Error("offline"));
  const alert = vi.spyOn(window, "alert").mockImplementation(() => {});
  try {
    render(<Sidebar onSearch={vi.fn()} />);
    fireEvent.click(await screen.findByText("Clear archived"));
    expect(screen.getByText("removed")).toBeVisible();
    await act(async () => { fireEvent.click(screen.getByText("Clear")); });
    expect(screen.queryByText("removed")).not.toBeInTheDocument();
    expect(screen.getByText("remaining")).toBeVisible();
    expect(alert).toHaveBeenCalledWith(expect.stringMatching(/some.*deleted/i));
    expect(clearArchivedChats).toHaveBeenCalledOnce();
  } finally {
    alert.mockRestore();
  }
});
