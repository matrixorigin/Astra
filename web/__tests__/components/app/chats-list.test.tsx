import { act, fireEvent, render, screen } from "@testing-library/react";
import ChatsPage from "@/app/(workspace)/chats/page";
import { ChatsList } from "@/components/app/chats-list";
import { listChats } from "@/lib/api/chats";
import type { ChatListResponse } from "@/lib/api/types";
import { emitChatLifecycleChange } from "@/lib/chat-lifecycle-events";

vi.mock("@/lib/api/chats", () => ({ listChats: vi.fn() }));
vi.mock("@/components/app/chat-row", () => ({
  ChatRow: ({ title }: { title: string }) => <div>{title}</div>,
}));

const list = vi.mocked(listChats);
function page(title: string, nextCursor: string | null = null): ChatListResponse {
  return {
    items: [{ title, id: title, projectId: null, lastMessageAt: "2026-01-01T00:00:00Z" }],
    nextCursor,
  };
}

beforeEach(() => {
  list.mockReset();
});

it("announces a failed chat search and clears the alert when the same query succeeds", async () => {
  list.mockResolvedValueOnce(page("recent"))
    .mockRejectedValueOnce(new Error("Search unavailable"))
    .mockResolvedValueOnce(page("Kyoto notes"));
  render(<ChatsList />);
  await screen.findByText("recent");
  const input = screen.getByRole("textbox");
  input.focus();
  fireEvent.change(input, { target: { value: "Kyoto" } });
  expect(await screen.findByRole("alert")).toHaveTextContent("Search unavailable");
  expect(input).toHaveFocus();

  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  await screen.findByText("Kyoto notes");
  expect(list).toHaveBeenLastCalledWith(expect.objectContaining({ q: "Kyoto" }));
  expect(screen.queryByRole("alert")).toBeNull();
});

it("restores the empty chat list when a search is replaced with spaces", async () => {
  list.mockResolvedValue({ items: [], nextCursor: null });
  render(<ChatsPage />);
  await screen.findByRole("heading", { name: "No chats yet" });
  const input = screen.getByRole("textbox", { name: "Search chats" });
  fireEvent.change(input, { target: { value: "Kyoto" } });
  await screen.findByRole("heading", { name: 'No results for "Kyoto"' });

  fireEvent.change(input, { target: { value: "   " } });
  await screen.findByRole("heading", { name: "No chats yet" });
  expect(screen.getByText("Start a new conversation to see it here.")).toBeInTheDocument();
  expect(input).toHaveValue("   ");
});

it("keeps loaded chat pages when only surrounding search whitespace changes", async () => {
  list.mockResolvedValueOnce(page("recent"))
    .mockResolvedValueOnce(page("notes", "50"))
    .mockResolvedValueOnce(page("plans"))
    .mockResolvedValue(page("notes", "50"));
  render(<ChatsPage />);
  await screen.findByText("recent");
  const input = screen.getByRole("textbox", { name: "Search chats" });
  fireEvent.change(input, { target: { value: "Lake  Bay" } });
  fireEvent.click(await screen.findByRole("button", { name: "Load more" }));
  await screen.findByText("plans");
  expect(list).toHaveBeenLastCalledWith(expect.objectContaining({ q: "Lake  Bay", cursor: "50" }));

  vi.useFakeTimers();
  try {
    fireEvent.change(input, { target: { value: " Lake  Bay " } });
    expect(screen.getByText("plans")).toBeVisible();
    await act(async () => { await vi.advanceTimersByTimeAsync(250); });
    expect(input).toHaveValue(" Lake  Bay ");
    expect(list).toHaveBeenCalledTimes(3);
    expect(screen.getByText("notes")).toBeVisible();
    expect(screen.getByText("plans")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  } finally {
    vi.useRealTimers();
  }
});

it("keeps one row per chat when new activity shifts the next page", async () => {
  const boundary = page("previous title").items[0];
  list.mockResolvedValueOnce({
    items: [...page("first").items, boundary],
    nextCursor: "50",
  }).mockResolvedValueOnce({
    items: [{ ...boundary, title: "updated title" }, ...page("older").items],
    nextCursor: null,
  });

  render(<ChatsList />);
  const more = await screen.findByRole("button", { name: "Load more" });
  expect(screen.getByText("previous title")).toBeInTheDocument();
  fireEvent.click(more);
  await screen.findByText("older");

  expect(screen.queryByText("previous title")).toBeNull();
  expect(screen.getByText("updated title")).toBeInTheDocument();
  expect(screen.getByText("first")).toBeInTheDocument();
  expect(screen.queryByText("Load more")).toBeNull();
});

it("does not restore a deleted chat when the initial list settles after a refresh", async () => {
  const initial = Promise.withResolvers<ChatListResponse>();
  list.mockReturnValueOnce(initial.promise).mockResolvedValueOnce(page("fresh"));
  render(<ChatsList />);
  act(() => emitChatLifecycleChange({ action: "delete", chatId: "removed" }));
  await screen.findByText("fresh");

  await act(async () => initial.resolve(page("removed", "50")));
  expect(screen.queryByText("removed")).toBeNull();
  expect(screen.getByText("fresh")).toBeInTheDocument();
  expect(screen.queryByText("Load more")).toBeNull();
});

it("ignores an earlier lifecycle error while the latest reload is pending", async () => {
  const older = Promise.withResolvers<ChatListResponse>();
  const latest = Promise.withResolvers<ChatListResponse>();
  list.mockResolvedValueOnce(page("initial", "50"))
    .mockReturnValueOnce(older.promise).mockReturnValueOnce(latest.promise);
  render(<ChatsList />);
  await screen.findByText("initial");
  act(() => emitChatLifecycleChange({ action: "archive", chatId: "initial" }));
  act(() => emitChatLifecycleChange({ action: "delete", chatId: "other" }));

  await act(async () => older.reject(new Error("stale error")));
  expect(screen.queryByText("stale error")).toBeNull();
  expect(screen.queryByText("initial")).toBeNull();
  expect(screen.queryByText("Load more")).toBeNull();

  await act(async () => latest.resolve(page("fresh")));
  expect(screen.getByText("fresh")).toBeInTheDocument();
});

it("does not append old rows or restore an old cursor after a new search", async () => {
  const older = Promise.withResolvers<ChatListResponse>();
  list.mockResolvedValueOnce(page("original", "50"))
    .mockReturnValueOnce(older.promise).mockResolvedValueOnce(page("fresh"));
  render(<ChatsPage />);
  fireEvent.click(await screen.findByText("Load more"));
  fireEvent.change(screen.getByPlaceholderText("Search chats..."), { target: { value: "fresh" } });
  await screen.findByText("fresh");
  expect(screen.getByRole("textbox", { name: "Search chats" })).toHaveValue("fresh");

  await act(async () => older.resolve(page("stale", "100")));
  expect(screen.queryByText("stale")).toBeNull();
  expect(screen.getByText("fresh")).toBeInTheDocument();
  expect(screen.queryByText("Load more")).toBeNull();
});

it("locks pagination while pending and lets the user retry the same cursor on failure", async () => {
  const more = Promise.withResolvers<ChatListResponse>();
  list.mockResolvedValueOnce(page("first", "50"))
    .mockReturnValueOnce(more.promise).mockResolvedValueOnce(page("second"));
  render(<ChatsList />);
  const button = await screen.findByRole("button", { name: "Load more" });
  fireEvent.click(button);
  expect(button).toBeDisabled();
  fireEvent.click(button);
  expect(list).toHaveBeenCalledTimes(2);

  await act(async () => more.reject(new Error("page unavailable")));
  expect(screen.getByRole("alert")).toHaveTextContent("page unavailable");
  expect(button).toBeEnabled();
  fireEvent.click(button);
  await screen.findByText("second");
  expect(list).toHaveBeenLastCalledWith(expect.objectContaining({ cursor: "50" }));
  expect(screen.getByText("first")).toBeInTheDocument();
  expect(screen.queryByText("page unavailable")).toBeNull();
  expect(screen.queryByText("Load more")).toBeNull();
});

it.each(["pending", "resolved"])(
  "ignores a click on the previous cursor before React commits a %s reload",
  async (state) => {
    const refresh = Promise.withResolvers<ChatListResponse>();
    list.mockResolvedValueOnce(page("first", "50"))
      .mockReturnValueOnce(refresh.promise).mockResolvedValueOnce(page("stale"));
    render(<ChatsList />);
    const button = await screen.findByRole("button", { name: "Load more" });

    await act(async () => {
      emitChatLifecycleChange({ action: "delete", chatId: "first" });
      if (state === "resolved") {
        refresh.resolve(page("fresh", "50"));
        await refresh.promise;
      }
      fireEvent.click(button);
      if (state === "pending") refresh.resolve(page("fresh", "50"));
    });

    expect(list).toHaveBeenCalledTimes(2);
    expect(screen.getByText("fresh")).toBeInTheDocument();
    expect(screen.queryByText("stale")).toBeNull();
  },
);

it("rejects a nonadvancing continuation and retries the same page without exposing partial rows", async () => {
  list.mockResolvedValueOnce(page("first", "50"))
    .mockResolvedValueOnce(page("partial", "50"))
    .mockResolvedValueOnce(page("second", null));
  render(<ChatsList />);
  const more = await screen.findByRole("button", { name: "Load more" });
  fireEvent.click(more);
  expect(await screen.findByText("Pagination did not advance. Try again.")).toBeInTheDocument();
  expect(screen.getByText("first")).toBeInTheDocument();
  expect(screen.queryByText("partial")).toBeNull();

  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  expect(await screen.findByText("second")).toBeInTheDocument();
  expect(list).toHaveBeenLastCalledWith(expect.objectContaining({ cursor: "50" }));
  expect(screen.queryByText("Pagination did not advance. Try again.")).toBeNull();
  expect(screen.queryByText("Load more")).toBeNull();
});
