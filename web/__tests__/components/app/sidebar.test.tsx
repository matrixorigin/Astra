import { act, fireEvent, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { Sidebar } from "@/components/app/sidebar";
import { getSidebarData } from "@/lib/api/sidebar";
import { emitChatLifecycleChange } from "@/lib/chat-lifecycle-events";

vi.mock("next/link", () => ({
  default: ({ href, children, ...props }: { href: string; children: ReactNode }) => (
    <a href={href} {...props}>
      {children}
    </a>
  ),
}));

vi.mock("next/navigation", () => ({
  usePathname: () => "/chats",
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

vi.mock("@/hooks/use-chat-lifecycle-actions", () => ({
  useChatLifecycleActions: () => ({
    clearingArchived: false,
    clearArchived: vi.fn(),
  }),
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
