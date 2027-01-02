import { act, renderHook, waitFor } from "@testing-library/react";
import { useChatPreferences } from "@/hooks/use-chat-preferences";
import type { ChatDetail, EdgeStatusResponse } from "@/lib/api/types";

const apiMock = vi.hoisted(() => ({
  getEdgeStatus: vi.fn(),
  updateChatModel: vi.fn(),
  updateChatWorkspaceSelection: vi.fn(),
}));

vi.mock("@/lib/api/chats", () => apiMock);
vi.mock("@/hooks/use-page-visit", () => ({
  usePageVisit: () => () => true,
}));
vi.mock("@/components/ui/toast", () => ({
  useToast: () => ({ addToast: vi.fn() }),
}));

const detail = {
  chat: {
    id: "chat-1",
    title: null,
    projectId: null,
    createdAt: "2027-01-02T00:00:00Z",
    updatedAt: "2027-01-02T00:00:00Z",
    model: "model",
  },
  messages: [],
  workspaceSelectionExplicit: false,
} as ChatDetail;
const setDetail = vi.fn();

function setup() {
  return renderHook(() => useChatPreferences("owner", detail, setDetail));
}

describe("useChatPreferences edge workspace refresh ordering", () => {
  beforeEach(() => {
    apiMock.getEdgeStatus.mockReset();
  });

  it("does not let an older response replace newer edge workspaces", async () => {
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    apiMock.getEdgeStatus
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const { result } = setup();
    await waitFor(() => expect(apiMock.getEdgeStatus).toHaveBeenCalledOnce());
    act(() => { void result.current.refreshEdgeWorkspaces(); });

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: "new", hostname: "New", workspace_dir: "/new", connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(result.current.edgeWorkspaces.map(edge => edge.edge_agent_id)).toEqual(["new"]);

    await act(async () => {
      first.resolve({
        edges: [
          { edge_agent_id: "old-1", hostname: "Old 1", workspace_dir: "/old-1", connected_secs: 1 },
          { edge_agent_id: "old-2", hostname: "Old 2", workspace_dir: "/old-2", connected_secs: 1 },
        ],
      });
      await first.promise;
    });
    expect(result.current.edgeWorkspaces.map(edge => edge.edge_agent_id)).toEqual(["new"]);
  });

  it("ignores an older failure and keeps the newer refresh pending", async () => {
    const first = Promise.withResolvers<EdgeStatusResponse>();
    const second = Promise.withResolvers<EdgeStatusResponse>();
    apiMock.getEdgeStatus
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const { result } = setup();
    await waitFor(() => expect(apiMock.getEdgeStatus).toHaveBeenCalledOnce());
    act(() => { void result.current.refreshEdgeWorkspaces(); });

    await act(async () => {
      first.reject(new Error("stale failure"));
      await Promise.resolve();
    });
    expect(result.current.edgeWorkspacesError).toBeNull();
    expect(result.current.edgeWorkspacesLoading).toBe(true);

    await act(async () => {
      second.resolve({
        edges: [{ edge_agent_id: "new", hostname: "New", workspace_dir: "/new", connected_secs: 1 }],
      });
      await second.promise;
    });
    expect(result.current.edgeWorkspaces.map(edge => edge.edge_agent_id)).toEqual(["new"]);
    expect(result.current.edgeWorkspacesLoading).toBe(false);
  });
});
