import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { EdgeStatusResponse, WorkspaceSelection } from "@/lib/api/types";

const routerMock = vi.hoisted(() => ({
  push: vi.fn(),
  replace: vi.fn(),
}));

const apiMock = vi.hoisted(() => ({
  createChat: vi.fn(),
  startPendingChat: vi.fn().mockResolvedValue(true),
  getEdgeStatus: vi.fn(),
}));

vi.mock("next/navigation", () => ({
  useRouter: () => routerMock,
}));

vi.mock("@/lib/api/chats", () => apiMock);

vi.mock("lucide-react", () => {
  const Icon = ({ className }: { className?: string }) => (
    <span data-testid="icon" className={className} />
  );
  return {
    __esModule: true,
    ArrowRight: Icon,
    Bot: Icon,
    GitBranch: Icon,
    ListTodo: Icon,
    Network: Icon,
    RefreshCw: Icon,
    ScanSearch: Icon,
    Sparkles: Icon,
    Workflow: Icon,
  };
});

vi.mock("@/components/app/composer", () => ({
  Composer: (props: {
    edgeWorkspaces?: Array<{
      edge_agent_id?: string;
      hostname?: string;
      workspace_dir?: string;
    }>;
    edgeWorkspacesError?: string | null;
    edgeWorkspacesLoading?: boolean;
    workspaceSelection?: WorkspaceSelection | null;
    onRefreshEdgeWorkspaces?: () => void;
    onWorkspaceSelectionChange?: (selection: WorkspaceSelection | null) => void;
    onSubmit: (input: {
      text: string;
      options: {
        model: string;
        webSearch: boolean;
        thinking: boolean;
        activeSkills: string[];
      };
    }) => Promise<void>;
  }) => {
    const firstEdge = props.edgeWorkspaces?.[0];
    const firstEdgeSelection: WorkspaceSelection | null =
      firstEdge?.edge_agent_id && firstEdge.workspace_dir
        ? {
            kind: "edge_workspace",
            edgeAgentId: firstEdge.edge_agent_id,
            displayName: firstEdge.hostname ?? firstEdge.edge_agent_id,
            cwd: firstEdge.workspace_dir,
          }
        : null;
    return (
      <div>
        <div data-testid="edge-count">{props.edgeWorkspaces?.length ?? 0}</div>
        <div data-testid="edge-error">{props.edgeWorkspacesError ?? ""}</div>
        <div data-testid="edge-loading">{String(props.edgeWorkspacesLoading)}</div>
        <button type="button" onClick={() => props.onRefreshEdgeWorkspaces?.()}>
          Refresh composer environments
        </button>
        <div data-testid="workspace-kind">
          {props.workspaceSelection?.kind ?? "none"}
        </div>
        <button
          type="button"
          onClick={() =>
            props.onWorkspaceSelectionChange?.(firstEdgeSelection)
          }
        >
          Select edge
        </button>
        <button
          type="button"
          onClick={() =>
            props.onSubmit({
              text: "list project files",
              options: {
                model: "sonnet-4.6-adaptive",
                webSearch: false,
                thinking: true,
                activeSkills: [],
              },
            }).catch(() => {})
          }
        >
          Submit
        </button>
      </div>
    );
  },
}));

describe("HomeScreen environment selection", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    apiMock.getEdgeStatus.mockResolvedValue({
      edges: [
        {
          edge_agent_id: "edge-1",
          hostname: "MacBook Pro",
          workspace_dir: "/Users/test/astra",
          connected_secs: 7,
        },
      ],
    });
    apiMock.createChat.mockResolvedValue({
      chatId: "chat-1",
      messageId: "message-1",
    });
  });

  it.each(["success", "sign-in"])("ignores late %s navigation after leaving Home", async (outcome) => {
    const { HomeScreen } = await import("@/components/app/home-screen");
    const request = Promise.withResolvers<{ chatId: string; messageId: string }>();
    apiMock.createChat.mockReturnValueOnce(request.promise);
    const view = render(<HomeScreen />);
    await userEvent.setup().click(screen.getByRole("button", { name: "Submit" }));
    expect(apiMock.createChat).toHaveBeenCalledOnce();
    view.unmount();
    await act(async () => {
      if (outcome === "success") request.resolve({ chatId: "other", messageId: "m" });
      else request.reject(new Error("AUTH_REQUIRED"));
    });
    expect(routerMock.replace).not.toHaveBeenCalled();
    expect(routerMock.push).not.toHaveBeenCalled();
    if (outcome === "success") {
      expect(apiMock.startPendingChat).toHaveBeenCalledExactlyOnceWith("other");
    } else {
      expect(apiMock.startPendingChat).not.toHaveBeenCalled();
    }
  });

  it("loads edge workspaces before the first message and carries the selected workspace into chat creation", async () => {
    const { HomeScreen } = await import("@/components/app/home-screen");
    const user = userEvent.setup();

    render(<HomeScreen />);

    await waitFor(() =>
      expect(screen.getByTestId("edge-count")).toHaveTextContent("1"),
    );

    await user.click(screen.getByRole("button", { name: "Select edge" }));
    expect(screen.getByTestId("workspace-kind")).toHaveTextContent(
      "edge_workspace",
    );

    await user.click(screen.getByRole("button", { name: "Submit" }));

    expect(apiMock.createChat).toHaveBeenCalledWith(
      expect.objectContaining({
        workspaceSelection: {
          kind: "edge_workspace",
          edgeAgentId: "edge-1",
          displayName: "MacBook Pro",
          cwd: "/Users/test/astra",
        },
      }),
    );
    expect(routerMock.replace).toHaveBeenCalledWith("/chats/chat-1");
    expect(apiMock.startPendingChat).not.toHaveBeenCalled();
  });

  it("does not let an older response replace newer edge workspaces", async () => {
    const { HomeScreen } = await import("@/components/app/home-screen");
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    apiMock.getEdgeStatus
      .mockReset()
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    render(<HomeScreen />);
    await waitFor(() => expect(apiMock.getEdgeStatus).toHaveBeenCalledOnce());
    await userEvent.setup().click(
      screen.getByRole("button", { name: "Refresh composer environments" }),
    );

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: "new", hostname: "New", workspace_dir: "/new", connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(screen.getByTestId("edge-count")).toHaveTextContent("1");

    await act(async () => {
      first.resolve({
        edges: [
          { edge_agent_id: "old-1", hostname: "Old 1", workspace_dir: "/old-1", connected_secs: 1 },
          { edge_agent_id: "old-2", hostname: "Old 2", workspace_dir: "/old-2", connected_secs: 1 },
        ],
      });
      await first.promise;
    });
    expect(screen.getByTestId("edge-count")).toHaveTextContent("1");
  });

  it("ignores an older failure and keeps the newer refresh pending", async () => {
    const { HomeScreen } = await import("@/components/app/home-screen");
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    apiMock.getEdgeStatus
      .mockReset()
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    render(<HomeScreen />);
    await waitFor(() => expect(apiMock.getEdgeStatus).toHaveBeenCalledOnce());
    await userEvent.setup().click(
      screen.getByRole("button", { name: "Refresh composer environments" }),
    );

    await act(async () => {
      first.reject(new Error("stale failure"));
      await Promise.resolve();
    });
    expect(screen.getByTestId("edge-error")).toBeEmptyDOMElement();
    expect(screen.getByTestId("edge-loading")).toHaveTextContent("true");

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: "new", hostname: "New", workspace_dir: "/new", connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(screen.getByTestId("edge-count")).toHaveTextContent("1");
    expect(screen.getByTestId("edge-loading")).toHaveTextContent("false");
  });
});
