import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { MoveChatModal } from "@/components/app/move-chat-modal";
import { listProjects } from "@/lib/api/projects";
import { updateChatProject } from "@/lib/api/chats";

vi.mock("@/lib/api/projects", () => ({ listProjects: vi.fn() }));
vi.mock("@/lib/api/chats", () => ({ updateChatProject: vi.fn() }));

beforeEach(() => {
  vi.mocked(listProjects).mockReset();
  vi.mocked(updateChatProject).mockReset();
});

type Projects = Awaited<ReturnType<typeof listProjects>>;

function deferred() {
  let resolve!: (value: Projects) => void;
  let reject!: (reason: Error) => void;
  const promise = new Promise<Projects>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function projects(id: string, name: string): Projects {
  return {
    items: [
      {
        id,
        name,
        description: null,
        updatedAt: "2026-01-01T00:00:00Z",
        starred: false,
        visibility: "private",
      },
    ],
    nextCursor: null,
  };
}

it.each(["resolve", "reject"] as const)(
  "ignores an older project search that %s after the current query",
  async (settlement) => {
    const older = deferred();
    const current = deferred();
    vi.mocked(listProjects).mockImplementation(({ q }) =>
      q === "current" ? current.promise : older.promise,
    );

    render(
      <MoveChatModal
        open
        chatId="chat-1"
        currentProjectId={null}
        onOpenChange={() => {}}
        onMoved={() => {}}
      />,
    );

    fireEvent.change(screen.getByPlaceholderText("Search projects..."), {
      target: { value: "current" },
    });
    await waitFor(() =>
      expect(listProjects).toHaveBeenCalledWith({ q: "current", limit: 20 }),
    );

    await act(async () =>
      current.resolve(projects("current", "Current Project")),
    );
    expect(screen.getByText("Current Project")).toBeVisible();

    await act(async () => {
      if (settlement === "resolve")
        older.resolve(projects("older", "Older Project"));
      else older.reject(new Error("stale failure"));
    });
    expect(screen.getByText("Current Project")).toBeVisible();
    expect(screen.queryByText("Older Project")).not.toBeInTheDocument();
  },
);

it("retains visible destinations and retries the failed page without duplicating rows", async () => {
  const first = projects("first", "First project");
  vi.mocked(listProjects)
    .mockResolvedValueOnce({ ...first, nextCursor: "20" })
    .mockRejectedValueOnce(new Error("offline"))
    .mockResolvedValueOnce(projects("second", "Second project"));
  render(<MoveChatModal open chatId="chat" currentProjectId={null} onOpenChange={vi.fn()} onMoved={vi.fn()} />);
  fireEvent.click(await screen.findByRole("button", { name: "Load more" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Could not load projects");
  expect(screen.getByText("First project")).toBeVisible();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(await screen.findByText("Second project")).toBeVisible();
  expect(listProjects).toHaveBeenLastCalledWith({ q: "", limit: 20, cursor: "20" });
  expect(screen.getAllByText("First project")).toHaveLength(1);
});

it("retains loaded projects when only search whitespace changes", async () => {
  vi.mocked(listProjects).mockResolvedValue(projects("first", "First project"));
  render(
    <MoveChatModal
      open
      chatId="chat-1"
      currentProjectId={null}
      onOpenChange={() => {}}
      onMoved={() => {}}
    />,
  );
  const input = screen.getByPlaceholderText("Search projects...");
  expect(await screen.findByText("First project")).toBeVisible();
  expect(listProjects).toHaveBeenCalledTimes(1);

  fireEvent.change(input, { target: { value: "   " } });
  expect(input).toHaveValue("   ");
  expect(screen.getByText("First project")).toBeVisible();
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 300));
  });

  expect(listProjects).toHaveBeenCalledTimes(1);
  expect(screen.getByText("First project")).toBeVisible();

  fireEvent.change(input, { target: { value: "project" } });
  await waitFor(() =>
    expect(listProjects).toHaveBeenLastCalledWith({ q: "project", limit: 20 }),
  );
  expect(listProjects).toHaveBeenCalledTimes(2);

  fireEvent.change(input, { target: { value: "  project  " } });
  expect(input).toHaveValue("  project  ");
  expect(screen.getByText("First project")).toBeVisible();
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 300));
  });

  expect(listProjects).toHaveBeenCalledTimes(2);
  expect(screen.getByText("First project")).toBeVisible();
});

it("identifies only the chat's currently associated project as its current item", async () => {
  vi.mocked(listProjects).mockResolvedValue({
    items: [
      ...projects("alpha", "Alpha project").items,
      ...projects("beta", "Beta project").items,
    ],
    nextCursor: null,
  });
  const props = {
    open: true,
    chatId: "chat-1",
    onOpenChange: vi.fn(),
    onMoved: vi.fn(),
  };
  const { rerender } = render(<MoveChatModal {...props} currentProjectId="alpha" />);
  const alpha = await screen.findByRole("button", { name: /Alpha project/ });
  const beta = screen.getByRole("button", { name: /Beta project/ });

  expect(alpha).toHaveClass("bg-accent-soft");
  expect(screen.getByRole("button", { name: /Alpha project/, current: true })).toBe(alpha);
  expect(beta).not.toHaveAttribute("aria-current");

  rerender(<MoveChatModal {...props} currentProjectId="beta" />);
  expect(screen.getByRole("button", { name: /Alpha project/ })).not.toHaveAttribute("aria-current");
  expect(screen.getByRole("button", { name: /Beta project/, current: true })).toHaveClass("bg-accent-soft");

  rerender(<MoveChatModal {...props} currentProjectId={null} />);
  expect(screen.getByRole("button", { name: /Alpha project/ })).not.toHaveAttribute("aria-current");
  expect(screen.getByRole("button", { name: /Beta project/ })).not.toHaveAttribute("aria-current");
  expect(updateChatProject).not.toHaveBeenCalled();
  expect(props.onMoved).not.toHaveBeenCalled();
});
