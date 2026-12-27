import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Activity, StrictMode, type ReactNode } from "react";
import type { WorkTaskGraphPageV2 } from "@astra/sdk";
import { emitChatLifecycleChange, subscribeChatLifecycleChange } from "@/lib/chat-lifecycle-events";
import { listModels } from "@/lib/api/models";
import { ChatView } from "@/components/app/chat-view";
import { ToastProvider } from "@/components/ui/toast";
import { WEB_CHAT_NOT_FOUND, WebApiError } from "@/lib/api/errors";
import type { ChatDetail, ComposerOptions, WorkspaceSelection } from "@/lib/api/types";
import {
  archiveChat,
  getEdgeStatus,
  getChat,
  getChatInsights,
  getChatWorkSurface,
  getChatWorkSurfaceRun,
  queueChatRunInput,
  respondChatRunApproval,
  resumeChatRun,
  stopChatRun,
  streamChatMessage,
  streamExistingChatRun,
  updateChatModel,
  updateChatWorkspaceSelection,
} from "@/lib/api/chats";

let composerSubmissionError: unknown;
let useActualComposer = false;
const pushMock = vi.fn();
const replaceMock = vi.fn();
const refreshMock = vi.fn();

function canonicalTaskGraph(): WorkTaskGraphPageV2 {
  return {
    schema_version: 2,
    scope: "declared_work",
    basis: {
      work_id: "work-1", work_revision: 1, goal_revision: 1, goal: "Review branch",
      branch_id: "branch-1", branch_revision: 1, branch_goal_revision: 1, branch_basis_graph_revision: 1,
      graph_revision: 1, graph_item_count: 1, graph_edge_count: 0,
      graph_manifest_hash: `sha256:${"b".repeat(64)}`,
    },
    cursor: { graph_revision: 1, item_offset: 0, dependency_offset: 0 },
    next_cursor: null,
    items: {
      offset: 0, limit: 8, total: 1,
      entries: [{
        item_id: "root", revision: 1, kind: "milestone",
        objective: "Review branch", expected_result: "A reviewable branch",
        declaration_state: "active",
        execution: { status: "not_started", terminal: false, run: null },
        delivery: { status: "unreported", summary: null, blocker_kind: null, unavailable_capabilities: [] },
      }],
    },
    dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
  };
}

let composerUsesInitialModel = false;
let composerPayload: {
  text: string;
  options: ComposerOptions;
} = {
  text: "queue this follow-up",
  options: {
    webSearch: false,
    thinking: true,
    model: "sonnet-4.6-adaptive",
    activeSkills: [],
  },
};

const router = { push: pushMock, replace: replaceMock, refresh: refreshMock };
vi.mock("next/navigation", () => ({ useRouter: () => router }));

vi.mock("next/link", () => ({
  __esModule: true,
  default: ({ children, href }: { children: ReactNode; href: string }) => (
    <a href={href}>{children}</a>
  ),
}));

vi.mock("lucide-react", async (importOriginal) => {
  const actual = await importOriginal<typeof import("lucide-react")>();
  const Icon = () => null;
  return {
    ...actual,
    __esModule: true,
    Activity: Icon,
    AlertTriangle: Icon,
    Bot: Icon,
    ChevronRight: Icon,
    CheckCircle2: Icon,
    Circle: Icon,
    ClipboardList: Icon,
    HardDrive: Icon,
    Loader2: Icon,
    MessageSquare: Icon,
    MoreVertical: Icon,
    Monitor: Icon,
    Pause: Icon,
    RefreshCw: Icon,
    RotateCw: Icon,
    Sparkles: Icon,
    Terminal: Icon,
    Wrench: Icon,
    X: Icon,
  };
});

vi.mock("@/components/app/chat-dot-navigator", () => ({
  ChatDotNavigator: () => null,
}));

vi.mock("@/components/app/move-chat-modal", () => ({
  MoveChatModal: () => null,
}));

vi.mock("@/components/app/message-bubble", () => ({
  MessageBubble: ({ message }: { message: { content: string; reasoning?: string } }) => (
    <div data-reasoning={message.reasoning ?? ""}>{message.content}</div>
  ),
}));

vi.mock("@/components/ui/icon-button", async (importOriginal) => {
  const { IconButton } = await importOriginal<typeof import("@/components/ui/icon-button")>();
  return { IconButton: (props: React.ComponentProps<typeof IconButton>) =>
    useActualComposer ? <IconButton {...props} /> : null };
});

vi.mock("@/components/app/composer-plus-menu", () => ({
  ComposerPlusMenu: () => null,
  ComposerEnvironmentChip: ({ onWorkspaceSelectionChange, workspaceSelection }: {
    onWorkspaceSelectionChange?: (value: WorkspaceSelection | null) => void;
    workspaceSelection?: WorkspaceSelection | null;
  }) => <>
    <span data-testid="displayed-workspace">
      {workspaceSelection?.kind === "edge_workspace" ? workspaceSelection.displayName : workspaceSelection ? "Server sandbox" : "Web"}
    </span>
    <button type="button" onClick={() => onWorkspaceSelectionChange?.(null)}>Choose Web</button>
    <button type="button" onClick={() => onWorkspaceSelectionChange?.({ kind: "server_sandbox" })}>
      Test workspace
    </button>
    {["A", "B"].map(name => (
      <button key={name} type="button" onClick={() => onWorkspaceSelectionChange?.({
        kind: "edge_workspace", edgeAgentId: `edge-${name}`, displayName: `Edge ${name}`, cwd: `/fixture/${name}`,
      })}>Select Edge {name}</button>
    ))}
  </>,
}));

vi.mock("@/hooks/use-skill-catalog", () => ({
  useSkillCatalog: () => ({ items: [], loading: false, error: null, loadedAll: true, loadAll: vi.fn() }),
}));

vi.mock("@/lib/api/models", () => ({ listModels: vi.fn() }));

// Simulate a concurrent snapshot from the stream owner, independently of
// which user action is awaiting a response. Archive events carry no transcript.
let replaceSnapshot: (detail: ChatDetail) => void;
vi.mock("@/hooks/use-stream-lifecycle", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/hooks/use-stream-lifecycle")>();
  return {
    ...actual,
    useStreamLifecycle(params: import("@/hooks/use-stream-lifecycle").UseStreamLifecycleParams) {
      replaceSnapshot = params.setDetail;
      return actual.useStreamLifecycle(params);
    },
  };
});

vi.mock("@/components/app/composer", async (importOriginal) => {
  const { Composer } = await importOriginal<typeof import("@/components/app/composer")>();
  const MockComposer = ({
    disabled,
    initialModel,
    onModelChange,
    onSubmit,
    showStop,
    stopDisabled,
    onStop,
  }: {
    initialModel?: string;
    onModelChange?: (model: string) => void;
    disabled?: boolean;
    showStop?: boolean;
    stopDisabled?: boolean;
    onStop?: () => void;
    onSubmit: (payload: {
      text: string;
      attachments: [];
      options: ComposerOptions;
    }) => Promise<void>;
  }) => (
    <>
      <button type="button" onClick={() => onModelChange?.("model-b")}>Model B</button>
      <button type="button" onClick={() => onModelChange?.("model-c")}>Model C</button>
      <button
        type="button"
        disabled={disabled}
        onClick={() =>
          void onSubmit({
            text: composerPayload.text,
            attachments: [],
            options: composerUsesInitialModel
              ? { ...composerPayload.options, model: initialModel ?? composerPayload.options.model }
              : composerPayload.options,
          }).catch(error => { composerSubmissionError = error; })
        }
      >
        Submit composer
      </button>
      {showStop ? (
        <button type="button" disabled={stopDisabled} onClick={onStop}>
          Stop run
        </button>
      ) : null}
    </>
  );
  return { Composer: (props: React.ComponentProps<typeof Composer>) =>
    useActualComposer ? <Composer {...props} /> : <MockComposer {...props} /> };
});

vi.mock("@/lib/api/chats", () => ({
  archiveChat: vi.fn(),
  getEdgeStatus: vi.fn(),
  getRuntimeCapabilities: vi.fn(async () => ({ tools: [] })),
  getChat: vi.fn(),
  getChatInsights: vi.fn(),
  getChatWorkSurface: vi.fn(),
  getChatWorkSurfaceRun: vi.fn(),
  queueChatRunInput: vi.fn(),
  respondChatRunApproval: vi.fn(),
  resumeChatRun: vi.fn(),
  stopChatRun: vi.fn(),
  streamChatMessage: vi.fn(),
  streamExistingChatRun: vi.fn(),
  updateChatModel: vi.fn(),
  updateChatWorkspaceSelection: vi.fn(),
}));

const mockGetEdgeStatus = vi.mocked(getEdgeStatus);
const mockGetChat = vi.mocked(getChat);
const mockGetChatInsights = vi.mocked(getChatInsights);
const mockGetChatWorkSurface = vi.mocked(getChatWorkSurface);
const mockGetChatWorkSurfaceRun = vi.mocked(getChatWorkSurfaceRun);
const mockQueueChatRunInput = vi.mocked(queueChatRunInput);
const mockRespondChatRunApproval = vi.mocked(respondChatRunApproval);
const mockResumeChatRun = vi.mocked(resumeChatRun);
const mockStopChatRun = vi.mocked(stopChatRun);
const mockStreamChatMessage = vi.mocked(streamChatMessage);
const mockStreamExistingChatRun = vi.mocked(streamExistingChatRun);
const mockUpdateChatModel = vi.mocked(updateChatModel);
const mockUpdateChatWorkspaceSelection = vi.mocked(updateChatWorkspaceSelection);

const defaultActiveRun: NonNullable<ChatDetail["activeRun"]> = {
  runId: "run-123",
  status: "running",
  waitingFor: null,
  assistantMessageId: "assistant-live",
  nextEventIndex: 0,
};

function makeDetail(
  activeRun: ChatDetail["activeRun"] | null = defaultActiveRun,
): ChatDetail {
  return {
    chat: {
      id: "chat-123",
      title: "Test chat",
      projectId: null,
      createdAt: "2026-06-07T00:00:00.000Z",
      updatedAt: "2026-06-07T00:00:00.000Z",
      archivedAt: null,
      model: "sonnet-4.6-adaptive",
    },
    session: {
      chatId: "chat-123",
      backendSessionId: "chat-123",
      persisted: true,
      messageCount: 0,
    },
    messages: activeRun?.assistantMessageId ? [{
      id: activeRun.assistantMessageId, role: "assistant", content: "",
      createdAt: "2026-06-07T00:00:00.000Z", status: "streaming",
    }] : [],
    activeRun: activeRun ? { nextEventIndex: 0, ...activeRun } : undefined,
  };
}

function mockAnimationFrameQueue() {
  const callbacks = new Map<number, FrameRequestCallback>();
  let nextId = 1;
  const originalRequestAnimationFrame = globalThis.requestAnimationFrame;
  const originalCancelAnimationFrame = globalThis.cancelAnimationFrame;
  globalThis.requestAnimationFrame = vi.fn((callback) => {
    const id = nextId;
    nextId += 1;
    callbacks.set(id, callback);
    return id;
  });
  globalThis.cancelAnimationFrame = vi.fn((id) => {
    callbacks.delete(id);
  });
  return {
    flushNext() {
      const [id, callback] = [...callbacks.entries()][0] ?? [];
      if (id === undefined || callback === undefined) {
        throw new Error("No animation frame is queued.");
      }
      callbacks.delete(id);
      callback(0);
    },
    flushAll() {
      for (const [id, callback] of [...callbacks]) {
        callbacks.delete(id);
        callback(0);
      }
    },
    restore() {
      globalThis.requestAnimationFrame = originalRequestAnimationFrame;
      globalThis.cancelAnimationFrame = originalCancelAnimationFrame;
    },
  };
}

describe("ChatView deferred-input unhappy paths", () => {
  beforeEach(() => {
    composerUsesInitialModel = false;
    useActualComposer = false;
    composerPayload = {
      text: "queue this follow-up",
      options: {
        webSearch: false,
        thinking: true,
        model: "sonnet-4.6-adaptive",
        activeSkills: [],
      },
    };
    composerSubmissionError = undefined;
    pushMock.mockReset();
    replaceMock.mockReset();
    refreshMock.mockReset();
    mockGetEdgeStatus.mockReset();
    mockGetEdgeStatus.mockResolvedValue({ edges: [] });
    mockGetChat.mockReset();
    mockGetChat.mockResolvedValue(makeDetail(null));
    mockGetChatWorkSurface.mockReset();
    mockGetChatWorkSurface.mockImplementation(() => new Promise(() => {}));
    mockGetChatWorkSurfaceRun.mockReset();
    mockGetChatWorkSurfaceRun.mockResolvedValue({
      runId: "child-run",
      sessionId: "chat-123",
      status: "running",
      events: [],
      generatedAt: "2026-06-07T00:00:00.000Z",
    });
    mockQueueChatRunInput.mockReset();
    mockRespondChatRunApproval.mockReset();
    mockRespondChatRunApproval.mockResolvedValue({ status: "resolved" });
    mockResumeChatRun.mockReset();
    mockStopChatRun.mockReset();
    mockStreamChatMessage.mockReset();
    mockStreamExistingChatRun.mockReset();
    mockStreamExistingChatRun.mockResolvedValue("");
    mockUpdateChatModel.mockReset();
    mockUpdateChatWorkspaceSelection.mockReset();
    mockUpdateChatWorkspaceSelection.mockImplementation(
      async (_chatId, workspaceSelection) => ({
        ...makeDetail(null),
        workspaceSelection: workspaceSelection ?? undefined,
        workspaceSelectionExplicit: Boolean(workspaceSelection),
      }),
    );
    window.localStorage.clear();
    window.alert = vi.fn();
    HTMLElement.prototype.scrollTo = vi.fn();
  });

  async function archiveFromMenu() {
    useActualComposer = true;
    vi.mocked(listModels).mockResolvedValue({
      items: [], accesses: [], defaultOfferingId: null, catalogRevision: "sha256:catalog",
      observedAt: "2026-06-07T00:00:00Z", source: "astra",
    });
    const user = userEvent.setup();
    const request = Promise.withResolvers<ChatDetail>();
    const initial = makeDetail(null);
    const archived = makeDetail(null);
    archived.chat.archivedAt = "2026-06-07T01:00:00Z";
    vi.mocked(archiveChat).mockReturnValueOnce(request.promise);
    const tree = (mode: "visible" | "hidden") => <Activity mode={mode}><ChatView initial={initial} /></Activity>;
    const page = render(tree("visible"));
    await user.click(screen.getByRole("button", { name: "Chat menu" }));
    await user.click(await screen.findByRole("menuitem", { name: "Archive" }));
    expect(archiveChat).toHaveBeenCalledWith("chat-123", true);

    return { user, request, initial, archived, page, tree };
  }

  it("preserves newer messages and an unsent draft when an earlier visit finishes archiving", async () => {
    const { page, initial, request, archived } = await archiveFromMenu();
    page.unmount();
    const fresh = makeDetail(null);
    fresh.messages.push({
      id: "fresh", role: "assistant", content: "Fresh transcript", status: "complete",
      createdAt: "2026-06-07T02:00:00Z",
    });
    render(<ChatView initial={fresh} />);
    // The refreshed archive metadata is correct even if the history lags.
    mockGetChat.mockResolvedValue(initial);
    const editor = screen.getByRole("textbox");
    editor.textContent = "Unsent draft";
    fireEvent.input(editor);
    await act(async () => request.resolve(archived));

    expect(replaceMock).not.toHaveBeenCalled();
    expect(mockGetChat).toHaveBeenCalledTimes(1);
    expect(screen.getByText("Fresh transcript")).toBeVisible();
    expect(screen.getByRole("textbox")).toHaveTextContent("Unsent draft");
  });

  it.each(["hidden", "visible"] as const)("restores the archive menu when the reply arrives while %s", async (mode) => {
    const { user, request, initial, archived, page, tree } = await archiveFromMenu();
    const editor = screen.getByRole("textbox");
    editor.textContent = "Unsent while archiving";
    fireEvent.input(editor);
    page.rerender(tree("hidden"));
    if (mode === "visible") page.rerender(tree("visible"));
    expect(mockGetChat).not.toHaveBeenCalled();
    mockGetChat.mockResolvedValue(archived);
    await act(async () => request.resolve(archived));
    if (mode === "hidden") {
      expect(mockGetChat).not.toHaveBeenCalled();
      page.rerender(tree("visible"));
    }
    expect(await screen.findByText("This chat is archived.")).toBeVisible();
    expect(screen.queryByRole("textbox")).toBeNull();
    expect(replaceMock).not.toHaveBeenCalled();

    vi.mocked(archiveChat).mockResolvedValueOnce(initial);
    await user.click(screen.getByRole("button", { name: "Chat menu" }));
    await user.click(await screen.findByRole("menuitem", { name: "Unarchive" }));
    expect(archiveChat).toHaveBeenLastCalledWith("chat-123", false);
    expect(mockGetChat).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("textbox")).toHaveTextContent("Unsent while archiving");
  });

  it.each([
    { result: "no deletions", deleted: 0, status: 200 },
    { result: "another chat deleted", deleted: 1, status: 200 },
    { result: "unrelated 404", deleted: 1, status: 404 },
    { result: "partial failure", deleted: null, status: 200 },
    { result: "confirmed missing chat", deleted: 1, status: 404, code: WEB_CHAT_NOT_FOUND },
  ])("checks the open chat before leaving after cleanup ($result)", async ({ deleted, status, code }) => {
    const current = makeDetail(null);
    current.chat.archivedAt = "2026-06-07T01:00:00Z";
    if (status === 200) mockGetChat.mockResolvedValueOnce(current);
    else mockGetChat.mockRejectedValueOnce(new WebApiError(status, "Unavailable", code));
    render(<ChatView initial={current} />);
    await act(async () => emitChatLifecycleChange({ action: "clearArchived", deleted }));
    expect(mockGetChat).toHaveBeenCalledTimes(deleted === 0 ? 0 : 1);
    if (code === WEB_CHAT_NOT_FOUND) expect(replaceMock).toHaveBeenCalledExactlyOnceWith("/chats");
    else expect(replaceMock).not.toHaveBeenCalled();
  });

  it("resumes an interrupted archive check and ignores the superseded reply", async () => {
    const stale = Promise.withResolvers<ChatDetail>();
    mockGetChat.mockReturnValueOnce(stale.promise);
    const current = makeDetail(null);
    const tree = (mode: "hidden" | "visible") => <Activity mode={mode}><ChatView initial={current} /></Activity>;
    const page = render(tree("visible"));
    act(() => emitChatLifecycleChange({ action: "archive", chatId: current.chat.id }));
    page.rerender(tree("hidden"));
    expect(mockGetChat.mock.calls[0][1]?.aborted).toBe(true);
    await act(async () => page.rerender(tree("visible")));
    expect(mockGetChat).toHaveBeenCalledTimes(2);
    await act(async () => stale.reject(new WebApiError(404, "Gone", WEB_CHAT_NOT_FOUND)));
    expect(replaceMock).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
  });

  it.each(["return", "retry"])("recovers a failed archive read on %s without resending a draft", async (trigger) => {
    const { page, tree, request, archived, user } = await archiveFromMenu();
    const editor = screen.getByRole("textbox");
    editor.textContent = "Keep this draft";
    fireEvent.input(editor);
    page.rerender(tree("hidden"));
    mockGetChat.mockRejectedValueOnce(new Error("Offline")).mockResolvedValue(archived);
    await act(async () => request.resolve(archived));
    await act(async () => page.rerender(tree("visible")));
    expect(mockGetChat).toHaveBeenCalledTimes(1);
    expect(editor).toHaveTextContent("Keep this draft");
    expect(editor).toHaveAttribute("contenteditable", "false");
    if (trigger === "return") {
      page.rerender(tree("hidden"));
      page.rerender(tree("visible"));
    } else {
      await user.click(screen.getByRole("button", { name: "Retry archive check" }));
    }
    expect(await screen.findByText("This chat is archived.")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Retry archive check" })).toBeNull();
    page.rerender(tree("hidden"));
    page.rerender(tree("visible"));
    expect(mockGetChat).toHaveBeenCalledTimes(2);
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
  });

  it("ignores an older archive read even if it resolves after cancellation", async () => {
    const read = Promise.withResolvers<ChatDetail>();
    mockGetChat.mockReturnValueOnce(read.promise);
    const stale = makeDetail(null);
    stale.chat.archivedAt = "2026-06-07T01:00:00Z";
    render(<ChatView initial={makeDetail(null)} />);
    act(() => emitChatLifecycleChange({ action: "archive", chatId: "chat-123" }));
    act(() => emitChatLifecycleChange({ action: "unarchive", chatId: "chat-123", archivedAt: null }));
    expect(mockGetChat).toHaveBeenCalledOnce();
    expect(mockGetChat.mock.calls[0][1]?.aborted).toBe(true);
    await act(async () => read.resolve(stale));
    expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
  });

  it("recovers a finished turn without undoing a newer archive confirmation", async () => {
    const stale = Promise.withResolvers<ChatDetail>();
    const archived = makeDetail(null);
    archived.chat.archivedAt = "2026-06-07T01:00:00Z";
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockQueueChatRunInput.mockRejectedValueOnce(new WebApiError(409, "No active run"));
    mockGetChat.mockReturnValueOnce(stale.promise).mockResolvedValueOnce(archived);
    render(<ChatView initial={makeDetail()} />);
    await userEvent.setup().click(screen.getByRole("button", { name: "Submit composer" }));
    expect(mockGetChat).toHaveBeenCalledOnce();
    await act(async () => emitChatLifecycleChange({ action: "archive", chatId: archived.chat.id }));
    expect(screen.getByText("This chat is archived.")).toBeVisible();

    const finished = makeDetail(null);
    finished.messages.push({
      id: "assistant-live", role: "assistant", content: "Finished work", status: "complete",
      createdAt: "2026-06-07T00:59:00Z",
    });
    await act(async () => stale.resolve(finished));
    expect(screen.getByText("Finished work")).toBeVisible();
    expect(screen.getByText("This chat is archived.")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Submit composer" })).toBeNull();
    expect(mockGetChat).toHaveBeenCalledTimes(2);
  });

  it.each([false, true])("applies the settled archive state unless superseded (unarchived: %s)", async (unarchived) => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ChatView initial={makeDetail()} />);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
    const settled = makeDetail(null);
    settled.chat.archivedAt = "2026-06-07T01:00:00Z";
    const chatId = settled.chat.id;
    act(() => {
      if (unarchived) {
        emitChatLifecycleChange({ action: "archive", chatId, archivedAt: settled.chat.archivedAt });
        emitChatLifecycleChange({ action: "unarchive", chatId, archivedAt: null });
      }
      expect(mockStreamExistingChatRun.mock.calls[0][2].onChatSettled?.(settled)).toBe(true);
    });
    if (unarchived) expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
    else expect(screen.getByText("This chat is archived.")).toBeVisible();
    expect(mockGetChat).not.toHaveBeenCalled();
  });

  function modelReceipt(model: string) {
    const detail = makeDetail(null);
    detail.chat.model = model;
    return detail;
  }

  it("accepts an archived transcript even when a local model save finishes during the read", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockUpdateChatModel.mockResolvedValue(modelReceipt("model-b"));
    render(<ChatView initial={makeDetail()} />);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Model B" })); });
    expect(mockUpdateChatModel).toHaveBeenCalledWith("chat-123", "model-b");

    const settled = makeDetail(null);
    settled.chat.archivedAt = "2026-06-07T01:00:00Z";
    settled.messages.push({
      id: "done", role: "assistant", content: "Final result", status: "complete", createdAt: "2026-06-07T00:59:00Z",
    });
    act(() => { expect(mockStreamExistingChatRun.mock.calls[0][2].onChatSettled?.(settled)).toBe(true); });
    expect(screen.getByText("Final result")).toBeVisible();
    expect(screen.getByText("This chat is archived.")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Submit composer" })).toBeNull();
  });

  it("keeps a newer model on the next turn when an older model save fails", async () => {
    const user = userEvent.setup();
    composerUsesInitialModel = true;
    let rejectOlder: (reason: Error) => void = () => undefined;
    mockUpdateChatModel
      .mockImplementationOnce(() => new Promise((_resolve, reject) => { rejectOlder = reject; }))
      .mockResolvedValueOnce(modelReceipt("model-c"));
    mockStreamChatMessage.mockResolvedValue("streamed answer");
    render(<ChatView initial={makeDetail(null)} />);

    await user.click(screen.getByRole("button", { name: "Model B" }));
    await user.click(screen.getByRole("button", { name: "Model C" }));
    await act(async () => rejectOlder(new Error("older save failed")));
    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledOnce();
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({ options: expect.objectContaining({ model: "model-c" }) }),
        expect.any(Object),
      );
    });
  });

  it("rolls back the latest model selection when its own save fails", async () => {
    const user = userEvent.setup();
    composerUsesInitialModel = true;
    mockUpdateChatModel.mockRejectedValueOnce(new Error("latest save failed"));
    mockStreamChatMessage.mockResolvedValue("streamed answer");
    render(<ChatView initial={makeDetail(null)} />);

    await user.click(screen.getByRole("button", { name: "Model B" }));
    expect(mockUpdateChatModel).toHaveBeenCalledWith("chat-123", "model-b");
    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => expect(mockStreamChatMessage).toHaveBeenCalledWith(
      "chat-123",
      expect.objectContaining({ options: expect.objectContaining({ model: "sonnet-4.6-adaptive" }) }),
      expect.any(Object),
    ));
  });

  it("restores the last confirmed model if both newer choices fail", async () => {
    const user = userEvent.setup();
    composerUsesInitialModel = true;
    let rejectFirst: (reason: Error) => void = () => undefined;
    mockUpdateChatModel
      .mockImplementationOnce(() => new Promise((_resolve, reject) => { rejectFirst = reject; }))
      .mockRejectedValueOnce(new Error("second save failed"));
    mockStreamChatMessage.mockResolvedValue("streamed answer");
    render(<ChatView initial={makeDetail(null)} />);

    await user.click(screen.getByRole("button", { name: "Model B" }));
    await user.click(screen.getByRole("button", { name: "Model C" }));
    expect(mockUpdateChatModel.mock.calls).toEqual([["chat-123", "model-b"]]);
    await act(async () => rejectFirst(new Error("first save failed")));
    expect(mockUpdateChatModel.mock.calls).toEqual([["chat-123", "model-b"], ["chat-123", "model-c"]]);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => expect(mockStreamChatMessage).toHaveBeenCalledWith(
      "chat-123",
      expect.objectContaining({ options: expect.objectContaining({ model: "sonnet-4.6-adaptive" }) }),
      expect.any(Object),
    ));
  });

  function deferredChatSave() {
    let resolve!: (detail: ChatDetail) => void;
    let reject!: (reason: Error) => void;
    const promise = new Promise<ChatDetail>((done, fail) => { resolve = done; reject = fail; });
    return { promise, resolve, reject };
  }

  function setupModelCatalog() {
    useActualComposer = true;
    vi.mocked(listModels).mockResolvedValue({
      items: ["A", "B", "C"].map((name) => ({
        id: `model-${name.toLowerCase()}`, name: `Model ${name}`, subtitle: "Test catalog",
        tier: "included" as const, accessLabel: "Server", executionPlacement: "server" as const,
      })),
      accesses: [], defaultOfferingId: "model-a", catalogRevision: "sha256:catalog",
      observedAt: "2026-07-20T00:00:00Z", source: "astra",
    });
    mockStreamChatMessage.mockResolvedValue("streamed answer");
  }

  function renderRealModelChat(
    model: string | null,
    workspaceSelection?: WorkspaceSelection,
    { strict = false, initial = makeDetail(null) }: { strict?: boolean; initial?: ChatDetail } = {},
  ) {
    setupModelCatalog();
    const view = <ChatView initial={{ ...initial, chat: { ...initial.chat, model }, workspaceSelection,
      workspaceSelectionExplicit: Boolean(workspaceSelection) }} />;
    return render(strict ? <StrictMode>{view}</StrictMode> : view);
  }

  async function selectRealModel(from: string, to: string) {
    fireEvent.click(await screen.findByRole("button", { name: `Model ${from}` }));
    fireEvent.click(await screen.findByRole("button", { name: new RegExp(`Model ${to}`) }));
    const trigger = screen.getByRole("button", { name: `Model ${to}` });
    if (trigger.getAttribute("aria-expanded") === "true") fireEvent.click(trigger);
  }

  async function expectRealModelSend(name: string, workspace?: Record<string, unknown> | null) {
    const displayed = screen.getByRole("button", { name: /^Model [ABC]$/ });
    const editor = screen.getByRole("textbox");
    editor.textContent = "check selected model";
    fireEvent.input(editor);
    fireEvent.click(screen.getByRole("button", { name: "Send message" }));
    await waitFor(() => expect(mockStreamChatMessage).toHaveBeenCalledWith(
      "chat-123",
      expect.objectContaining({
        options: expect.objectContaining({ model: `model-${name.toLowerCase()}` }),
        ...(workspace === undefined ? {} : { workspace: workspace && expect.objectContaining(workspace) }),
      }),
      expect.any(Object),
    ));
    expect(displayed).toHaveTextContent(`Model ${name}`);
  }

  it("sends Web explicitly while clearing Edge, even before the save completes", async () => {
    const save = deferredChatSave();
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(save.promise);
    renderRealModelChat("model-a", { kind: "edge_workspace", edgeAgentId: "edge-A", cwd: "/fixture/A" });
    await screen.findByRole("button", { name: "Model A" });
    fireEvent.click(screen.getByRole("button", { name: "Choose Web" }));
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Web");
    expect(mockUpdateChatWorkspaceSelection).toHaveBeenCalledWith("chat-123", null);
    await expectRealModelSend("A", null);
    await act(async () => save.resolve({ ...makeDetail(null), workspaceSelectionExplicit: false }));
    expect(window.localStorage.getItem("astra.web.workspaceSelection.chat-123")).toBeNull();
  });

  it("applies a clear confirmed while the same chat is hidden", async () => {
    setupModelCatalog();
    const save = deferredChatSave();
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(save.promise);
    const edge = { kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A", cwd: "/fixture/A" } as const;
    const initial = makeDetail(null);
    const tree = (mode: "visible" | "hidden") => <Activity mode={mode}>
      <ChatView initial={{ ...initial, chat: { ...initial.chat, model: "model-a" },
        workspaceSelection: edge, workspaceSelectionExplicit: true }} />
    </Activity>;
    const page = render(tree("visible"));
    await screen.findByRole("button", { name: "Model A" });
    fireEvent.click(screen.getByRole("button", { name: "Choose Web" }));
    page.rerender(tree("hidden"));
    await act(async () => save.resolve({ ...initial, workspaceSelectionExplicit: false }));
    page.rerender(tree("visible"));
    await screen.findByRole("button", { name: "Model A" });
    await expectRealModelSend("A", null);
    expect(window.localStorage.getItem("astra.web.workspaceSelection.chat-123")).toBeNull();
  });

  it.each(["one save", "overlap", "late acknowledgment"])("keeps a confirmed workspace across stale run settlement (%s)", async order => {
    const overlap = order !== "one save";
    const initial = makeDetail();
    const edge = { kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A", cwd: "/fixture/A" } as const;
    const sandbox = { kind: "server_sandbox" } as const;
    const first = deferredChatSave();
    const second = deferredChatSave();
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    renderRealModelChat("model-a", edge, { initial });
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
    fireEvent.click(screen.getByRole("button", { name: "Test workspace" }));
    if (overlap) fireEvent.click(screen.getByRole("button", { name: "Select Edge B" }));
    const confirmFirst = () => act(async () => first.resolve({
      ...initial, workspaceSelection: sandbox, workspaceSelectionExplicit: true,
    }));
    if (order !== "late acknowledgment") await confirmFirst();
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent(overlap ? "Edge B" : "Server sandbox");

    const stale = {
      ...makeDetail(null), chat: { ...initial.chat, model: "model-a" },
      workspaceSelection: { ...edge }, workspaceSelectionExplicit: true,
    };
    act(() => { expect(mockStreamExistingChatRun.mock.calls[0][2].onChatSettled?.(stale)).toBe(true); });
    if (order === "late acknowledgment") await confirmFirst();
    if (overlap) await act(async () => second.reject(new Error("Second save failed")));
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Server sandbox");
    expect(window.localStorage.getItem("astra.web.workspaceSelection.chat-123")).toBe(JSON.stringify(sandbox));
    await expectRealModelSend("A", sandbox);
  });

  it("restores the catalog default in the real Composer without saving it again after both saves fail", async () => {
    const automatic = deferredChatSave();
    const manual = deferredChatSave();
    mockUpdateChatModel.mockReturnValueOnce(automatic.promise).mockReturnValueOnce(manual.promise);
    renderRealModelChat(null);
    await waitFor(() => expect(mockUpdateChatModel).toHaveBeenCalledWith("chat-123", "model-a"));
    await selectRealModel("A", "B");
    await act(async () => {
      automatic.reject(new Error("default save failed"));
      manual.reject(new Error("choice save failed"));
    });
    await expectRealModelSend("A");
    expect(mockUpdateChatModel).toHaveBeenCalledTimes(2);
  });

  it.each([false, true])("keeps workspace and model updates independent (newest model succeeds: %s)", async newestSucceeds => {
    const workspace = deferredChatSave();
    const modelB = deferredChatSave();
    const modelC = deferredChatSave();
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(workspace.promise);
    mockUpdateChatModel.mockReturnValueOnce(modelB.promise).mockReturnValueOnce(modelC.promise);
    renderRealModelChat("model-a");
    fireEvent.click(screen.getByRole("button", { name: "Test workspace" }));
    await selectRealModel("A", "B");
    await selectRealModel("B", "C");
    const prior = makeDetail(null);
    const savedWorkspace = { kind: "server_sandbox" as const };
    const oldResponse = { ...prior, chat: { ...prior.chat, model: "model-a" }, workspaceSelection: savedWorkspace, workspaceSelectionExplicit: true };
    await act(async () => {
      if (newestSucceeds) modelC.resolve(modelReceipt("model-c"));
      else modelB.resolve(modelReceipt("model-b"));
    });
    await act(async () => workspace.resolve(oldResponse));
    await act(async () => {
      if (newestSucceeds) modelB.reject(new Error("obsolete save failed"));
      else modelC.reject(new Error("latest save failed"));
    });
    await expectRealModelSend(newestSucceeds ? "C" : "B", { kind: "server_sandbox" });
  });

  it.each(["getItem", "removeItem", "setItem"] as const)("opens the chat when the workspace cache blocks %s", (method) => {
    const blocked = vi.spyOn(Storage.prototype, method).mockImplementation(() => {
      if (method === "setItem") throw new DOMException("Storage full", "QuotaExceededError");
      throw new DOMException("Storage disabled", "SecurityError");
    });
    try {
      const initial = makeDetail(null);
      if (method === "setItem") {
        initial.workspaceSelection = { kind: "server_sandbox" };
        initial.workspaceSelectionExplicit = true;
      }
      render(<ChatView initial={initial} />);
      expect(blocked.mock.calls[0]?.[0]).toBe("astra.web.workspaceSelection.chat-123");
      expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
      expect(mockUpdateChatWorkspaceSelection).not.toHaveBeenCalled();
    } finally {
      blocked.mockRestore();
    }
  });

  it("uses the confirmed environment on the next turn when the workspace cache is full", async () => {
    const key = "astra.web.workspaceSelection.chat-123";
    const confirmed = {
      kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A (confirmed)", cwd: "/canonical/A",
    } as const;
    mockUpdateChatWorkspaceSelection.mockResolvedValueOnce({
      ...makeDetail(null), workspaceSelection: confirmed, workspaceSelectionExplicit: true,
    });
    renderRealModelChat("model-a", { kind: "server_sandbox" });
    await screen.findByRole("button", { name: "Model A" });
    expect(window.localStorage.getItem(key)).toContain("server_sandbox");
    const write = vi.spyOn(Storage.prototype, "setItem").mockImplementationOnce(() => {
      throw new DOMException("Storage full", "QuotaExceededError");
    });
    try {
      fireEvent.click(screen.getByRole("button", { name: "Select Edge A" }));
      await screen.findByText("Edge A (confirmed)");
      expect(write).toHaveBeenCalledWith(key, JSON.stringify(confirmed));
      expect(write).toHaveBeenCalledOnce();
      expect(window.localStorage.getItem(key)).toBeNull();
      expect(mockUpdateChatWorkspaceSelection).toHaveBeenCalledOnce();
      await expectRealModelSend("A", confirmed);
    } finally {
      write.mockRestore();
    }
  });

  it.each(["both fail", "first succeeds", "both succeed"] as const)(
    "persists workspace choices in click order and falls back to the last success (%s)",
    async (order) => {
      const saveA = deferredChatSave();
      const saveB = deferredChatSave();
      const sandbox = { kind: "server_sandbox" } as const;
      const edgeA = { kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A (confirmed)", cwd: "/canonical/A" } as const;
      const stored = "astra.web.workspaceSelection.chat-123";
      mockUpdateChatWorkspaceSelection.mockReturnValueOnce(saveA.promise).mockReturnValueOnce(saveB.promise);
      renderRealModelChat("model-a", sandbox);
      fireEvent.click(screen.getByRole("button", { name: "Select Edge A" }));
      fireEvent.click(screen.getByRole("button", { name: "Select Edge B" }));
      expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Edge B");
      const acknowledged = { ...makeDetail(null), workspaceSelection: edgeA, workspaceSelectionExplicit: true };
      expect(mockUpdateChatWorkspaceSelection).toHaveBeenCalledOnce();
      await act(async () => {
        if (order === "both fail") saveA.reject(new Error("A failed"));
        else saveA.resolve(acknowledged);
      });
      expect(mockUpdateChatWorkspaceSelection).toHaveBeenCalledTimes(2);
      expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Edge B");
      expect(JSON.parse(window.localStorage.getItem(stored) ?? "null"))
        .toEqual(order === "both fail" ? sandbox : edgeA);
      const edgeB = { ...edgeA, edgeAgentId: "edge-B", displayName: "Edge B (confirmed)", cwd: "/canonical/B" };
      await act(async () => {
        if (order === "both succeed") saveB.resolve({ ...acknowledged, workspaceSelection: edgeB });
        else saveB.reject(new Error("B failed"));
      });
      const expected = order === "both fail" ? sandbox : order === "first succeeds" ? edgeA : edgeB;
      const label = expected.kind === "server_sandbox" ? "Server sandbox" : expected.displayName;
      await expectRealModelSend("A", expected);
      expect(screen.getByTestId("displayed-workspace")).toHaveTextContent(label);
      expect(JSON.parse(window.localStorage.getItem(stored) ?? "null")).toEqual(expected);
    },
  );

  it("keeps a refreshed workspace as the next-turn fallback when its pending replacement fails", async () => {
    const saveB = deferredChatSave();
    const sandbox = { kind: "server_sandbox" } as const;
    const initial = makeDetail(null);
    const refreshed = {
      ...initial, chat: { ...initial.chat, model: "model-a" },
      workspaceSelection: sandbox, workspaceSelectionExplicit: true,
    };
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(saveB.promise);
    renderRealModelChat("model-a", {
      kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A", cwd: "/fixture/A",
    });

    fireEvent.click(screen.getByRole("button", { name: "Select Edge B" }));
    act(() => replaceSnapshot(refreshed));
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Edge B");
    await act(async () => saveB.reject(new Error("B failed")));

    await expectRealModelSend("A", sandbox);
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Server sandbox");
    expect(JSON.parse(window.localStorage.getItem("astra.web.workspaceSelection.chat-123") ?? "null")).toEqual(sandbox);
  });

  it.each(["none", "failed", "succeeded"])("sends the last confirmed pick after remount with a %s follow-up save", async outcome => {
    const edge = { kind: "edge_workspace", edgeAgentId: "edge-A", cwd: "/fixture/A" } as const;
    const model = deferredChatSave();
    const clear = deferredChatSave();
    mockUpdateChatModel.mockReturnValueOnce(model.promise);
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(clear.promise);
    const previous = renderRealModelChat("model-a", edge);
    await selectRealModel("A", "B");
    fireEvent.click(screen.getByRole("button", { name: "Choose Web" }));
    previous.unmount();
    renderRealModelChat("model-a", edge);
    const saved = { ...makeDetail(null), workspaceSelectionExplicit: false };
    const sandbox = { kind: "server_sandbox" } as const;
    if (outcome !== "none") {
      if (outcome === "failed") {
        mockUpdateChatModel.mockRejectedValueOnce(new Error("model unavailable"));
        mockUpdateChatWorkspaceSelection.mockRejectedValueOnce(new Error("save failed"));
      } else {
        mockUpdateChatModel.mockResolvedValueOnce(modelReceipt("model-c"));
        mockUpdateChatWorkspaceSelection.mockResolvedValueOnce({ ...saved, workspaceSelection: sandbox, workspaceSelectionExplicit: true });
      }
      await selectRealModel("A", "C");
      fireEvent.click(screen.getByRole("button", { name: "Test workspace" }));
    }
    await act(async () => {
      model.resolve(modelReceipt("model-b"));
      clear.resolve(saved);
    });
    await expectRealModelSend(outcome === "succeeded" ? "C" : "B", outcome === "succeeded" ? sandbox : null);
  });

  it.each(["owner", "session"])("does not apply a late save to another %s with the same chat ID", async changed => {
    setupModelCatalog();
    const first = deferredChatSave();
    mockUpdateChatWorkspaceSelection.mockReturnValueOnce(first.promise);
    const initial = modelReceipt("model-a");
    const previous = render(<ChatView initial={initial} ownerId="original" />);
    fireEvent.click(screen.getByRole("button", { name: "Test workspace" }));
    previous.unmount();
    const next = modelReceipt("model-a");
    if (changed === "session") next.session!.backendSessionId = "other-session";
    next.workspaceSelectionExplicit = false;
    render(<ChatView initial={next} ownerId={changed === "owner" ? "other" : "original"} />);
    await act(async () => first.resolve({
      ...initial, workspaceSelection: { kind: "server_sandbox" }, workspaceSelectionExplicit: true,
    }));
    await screen.findByRole("button", { name: "Model A" });
    await expectRealModelSend("A", null);
  });

  it.each([false, true])("ignores an unmounted workspace save after remount (old save succeeds: %s)", async oldSucceeds => {
    const oldSave = deferredChatSave();
    const sandbox = { kind: "server_sandbox" } as const;
    const initial = makeDetail(null);
    const edgeB = { kind: "edge_workspace", edgeAgentId: "edge-B", displayName: "Edge B", cwd: "/fixture/B" } as const;
    const stored = "astra.web.workspaceSelection.chat-123";
    mockUpdateChatWorkspaceSelection
      .mockReturnValueOnce(oldSave.promise)
      .mockResolvedValueOnce({ ...initial, workspaceSelection: sandbox, workspaceSelectionExplicit: true });
    const previousView = renderRealModelChat("model-a", {
      kind: "edge_workspace", edgeAgentId: "edge-A", displayName: "Edge A", cwd: "/fixture/A",
    }, { strict: true });
    fireEvent.click(screen.getByRole("button", { name: "Select Edge B" }));
    previousView.unmount();

    renderRealModelChat("model-a", undefined, { strict: true });
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Test workspace" })));
    expect(mockUpdateChatWorkspaceSelection).toHaveBeenCalledOnce();
    await act(async () => {
      if (oldSucceeds) oldSave.resolve({ ...initial, workspaceSelection: edgeB, workspaceSelectionExplicit: true });
      else oldSave.reject(new Error("old B save failed"));
    });
    expect(JSON.parse(window.localStorage.getItem(stored) ?? "null")).toEqual(sandbox);
    expect(screen.getByTestId("displayed-workspace")).toHaveTextContent("Server sandbox");
    await expectRealModelSend("A", sandbox);
  });

  it("does not start a fresh stream when queueing fails for a non-conflict error", async () => {
    const user = userEvent.setup();
    mockQueueChatRunInput.mockRejectedValue(
      new WebApiError(500, "runtime temporarily unavailable"),
    );

    render(
      <ToastProvider>
        <ChatView initial={makeDetail()} />
      </ToastProvider>,
    );

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockQueueChatRunInput).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({
          sessionId: "chat-123", runId: "run-123",
          content: "queue this follow-up",
          options: composerPayload.options,
          pendingMessageId: expect.any(String),
        }),
      );
    });
    expect(mockGetChat).not.toHaveBeenCalled();
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(composerSubmissionError).toBeInstanceOf(WebApiError);
    expect(
      screen.getByText(/runtime temporarily unavailable/),
    ).toBeInTheDocument();
  });

  it("keeps environment controls hidden while an active run can still queue input", () => {
    mockGetChatWorkSurface.mockImplementation(() => new Promise(() => {}));
    mockGetEdgeStatus.mockImplementation(() => new Promise(() => {}));

    render(<ChatView initial={makeDetail()} />);

    expect(screen.queryByRole("button", { name: "Sandbox" })).not.toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Submit composer" }),
    ).not.toBeDisabled();
  });

  it("shows hook configuration warnings while preserving the streamed reply", async () => {
    const user = userEvent.setup();
    const message = "Hook configuration .astra/hooks.json at hooks[0].event: invalid event";
    let handlers: Parameters<typeof streamChatMessage>[2] | undefined;
    mockStreamChatMessage.mockImplementation((_chatId, _payload, nextHandlers) => {
      handlers = nextHandlers;
      return new Promise(() => {});
    });
    render(<ToastProvider><ChatView initial={makeDetail(null)} /></ToastProvider>);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    act(() => {
      handlers?.onWarning?.(message);
      handlers?.onText?.("answer after warning");
    });
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent(message));
    expect(await screen.findByText("answer after warning")).toBeInTheDocument();
    expect(mockStreamChatMessage).toHaveBeenCalledOnce();
  });

  it("keeps concurrent child approvals until their own runs are answered", async () => {
    const user = userEvent.setup();
    let handlers: Parameters<typeof streamChatMessage>[2] | undefined;
    mockStreamChatMessage.mockImplementation((_chatId, _payload, nextHandlers) => {
      handlers = nextHandlers;
      return new Promise(() => {});
    });
    render(<ToastProvider><ChatView initial={makeDetail(null)} /></ToastProvider>);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    act(() => {
      handlers?.onApprovalRequired?.({ runId: "child-a", requestId: "a", sessionId: "session", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "First child" });
      handlers?.onApprovalRequired?.({ runId: "child-b", requestId: "b", sessionId: "session", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "Second child" });
      handlers?.onInteractionResolved?.("unrelated-run", null);
    });
    expect(screen.getByText("First child")).toBeInTheDocument();
    expect(screen.queryByText("Second child")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Allow once" }));
    await waitFor(() => expect(screen.getByText("Second child")).toBeInTheDocument());
    expect(mockRespondChatRunApproval).toHaveBeenCalledWith("chat-123", expect.objectContaining({ runId: "child-a", requestId: "a" }), "allow");
    act(() => handlers?.onInteractionResolved?.("child-a", "a"));
    expect(screen.getByText("Second child")).toBeInTheDocument();
    act(() => handlers?.onInteractionResolved?.("child-b", "b"));
    expect(screen.queryByText("Second child")).not.toBeInTheDocument();
  });

  it("recovers a waiting child approval after opening the chat", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockGetChatWorkSurface.mockResolvedValue({
      sessionId: "chat-123", runId: "run-123", events: [],
      pendingApprovals: [{ runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "Recovered child" }],
    });
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    expect(await screen.findByText("Recovered child")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Allow once" }));
    expect(mockRespondChatRunApproval).toHaveBeenCalledWith("chat-123", expect.objectContaining({ runId: "child", requestId: "request" }), "allow");
  });

  it.each(["complete", "partial", "missing approvals"])("reconciles a recovered queue only when the snapshot is complete (%s)", async recovery => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockGetChatWorkSurface.mockResolvedValueOnce({
      sessionId: "chat-123", runId: "run-123", events: [],
      pendingApprovals: [{ runId: "child-a", requestId: "old", sessionId: "chat-123", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "Old child" }],
      pendingApprovalsComplete: true,
    }).mockResolvedValue({
      sessionId: "chat-123", runId: "run-123", events: [],
      pendingApprovals: recovery === "missing approvals" ? undefined : [{ runId: "child-b", requestId: "new", sessionId: "chat-123", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "Waiting child" }],
      pendingApprovalsComplete: recovery !== "partial",
    });
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    expect(await screen.findByText("Old child")).toBeInTheDocument();
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    act(() => mockStreamExistingChatRun.mock.calls[0][2].onWorkSurfaceEvent?.({
      type: "agent_live_gap", run_id: "child-a", agent_id: "worker", dropped_event_count: 1,
      repair: "refresh_run_snapshot",
    }));
    await waitFor(() => expect(mockGetChatWorkSurface.mock.calls.length).toBeGreaterThanOrEqual(2));
    if (recovery === "complete") {
      expect(await screen.findByText("Waiting child")).toBeInTheDocument();
      expect(screen.queryByText("Old child")).not.toBeInTheDocument();
    } else {
      expect(screen.getByText("Old child")).toBeInTheDocument();
      expect(screen.queryByText("Waiting child")).not.toBeInTheDocument();
    }
  });

  it("does not let a delayed resume clear a newer approval from the same child", async () => {
    const user = userEvent.setup();
    let handlers: Parameters<typeof streamChatMessage>[2] | undefined;
    mockStreamChatMessage.mockImplementation((_chatId, _payload, nextHandlers) => {
      handlers = nextHandlers;
      return new Promise(() => {});
    });
    render(<ToastProvider><ChatView initial={makeDetail(null)} /></ToastProvider>);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    act(() => handlers?.onApprovalRequired?.({ runId: "child", requestId: "old", sessionId: "session", tool: "bash", approvalKind: "standard", displayLabel: "Old approval" }));
    await user.click(screen.getByRole("button", { name: "Allow once" }));
    act(() => {
      handlers?.onApprovalRequired?.({ runId: "child", requestId: "new", sessionId: "session", tool: "bash", approvalKind: "standard", displayLabel: "New approval" });
      handlers?.onInteractionResolved?.("child", "old");
    });
    expect(screen.getByText("New approval")).toBeInTheDocument();
  });

  it("keeps a new stream approval when an older complete recovery returns empty", async () => {
    let deliver!: (value: Awaited<ReturnType<typeof getChatWorkSurface>>) => void;
    mockGetChatWorkSurface.mockImplementation(() => new Promise(resolve => { deliver = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    act(() => mockStreamExistingChatRun.mock.calls[0][2].onApprovalRequired?.({
      runId: "child", requestId: "new", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "New approval",
    }));
    await act(async () => deliver({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovals: [], pendingApprovalsComplete: true,
    }));
    expect(screen.getByText("New approval")).toBeInTheDocument();
  });

  it("repairs the approval queue after a stale response conflicts", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockGetChatWorkSurface.mockResolvedValueOnce({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true,
      pendingApprovals: [{ runId: "child-a", requestId: "old", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "Old approval" }],
    }).mockResolvedValue({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true,
      pendingApprovals: [{ runId: "child-b", requestId: "new", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "Waiting approval" }],
    });
    mockRespondChatRunApproval.mockRejectedValueOnce(new WebApiError(409, "Already answered"));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    expect(await screen.findByText("Old approval")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Allow once" }));
    expect(await screen.findByText("Waiting approval")).toBeInTheDocument();
    expect(screen.queryByText("Old approval")).not.toBeInTheDocument();
  });

  it("keeps a retryable approval when its response and recovery overlap", async () => {
    let rejectAnswer!: (error: Error) => void;
    let deliverRecovery!: (value: Awaited<ReturnType<typeof getChatWorkSurface>>) => void;
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    mockGetChatWorkSurface.mockResolvedValueOnce({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true,
      pendingApprovals: [{ runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "Pending approval" }],
    }).mockImplementation(() => new Promise(resolve => { deliverRecovery = resolve; }));
    mockRespondChatRunApproval.mockImplementationOnce(() => new Promise((_resolve, reject) => { rejectAnswer = reject; }));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    expect(await screen.findByText("Pending approval")).toBeInTheDocument();
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    fireEvent.click(screen.getByRole("button", { name: "Allow once" }));
    act(() => mockStreamExistingChatRun.mock.calls[0][2].onWorkSurfaceEvent?.({
      type: "agent_live_gap", run_id: "child", agent_id: "worker", dropped_event_count: 1, repair: "refresh_run_snapshot",
    }));
    await waitFor(() => expect(deliverRecovery).toBeDefined());
    await act(async () => rejectAnswer(new Error("connection lost")));
    await act(async () => deliverRecovery({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovals: [], pendingApprovalsComplete: true,
    }));
    expect(screen.getByText("Pending approval")).toBeInTheDocument();
  });

  it.each(["cancelled", "completed"] as const)("removes child approvals on root %s and ignores an older recovery", async status => {
    let deliver!: (value: Awaited<ReturnType<typeof getChatWorkSurface>>) => void;
    mockGetChatWorkSurface.mockImplementation(() => new Promise(resolve => { deliver = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    const handlers = mockStreamExistingChatRun.mock.calls[0][2];
    const approval = { runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Child approval" };
    act(() => handlers.onApprovalRequired?.(approval));
    expect(screen.getByText("Child approval")).toBeInTheDocument();
    act(() => handlers.onRunFinished?.({ runId: "run-123", status, cancellationOrigin: status === "cancelled" ? "user" : undefined }));
    await act(async () => deliver({
      sessionId: "chat-123", runId: "run-123", events: [], pendingApprovals: [approval], pendingApprovalsComplete: true,
    }));
    expect(screen.queryByText("Child approval")).not.toBeInTheDocument();
  });

  it("recovers and answers a child approval after runtime cancellation", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    const approval = {runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Child approval"};
    mockGetChatWorkSurface.mockResolvedValue({sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true, pendingApprovals: [approval]});
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    expect(await screen.findByText("Child approval")).toBeInTheDocument();
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    const handlers = mockStreamExistingChatRun.mock.calls[0][2];
    act(() => {
      handlers.onRunFinished?.({runId: "run-123", status: "cancelled", cancellationOrigin: "runtime"});
      handlers.onCancelled?.("Stopped.");
    });
    expect(await screen.findByText("Child approval")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", {name: "Allow once"}));
    await waitFor(() => expect(mockRespondChatRunApproval).toHaveBeenCalledWith("chat-123", approval, "allow"));
  });

  it("recovers a child approval on reconnect after the root settled", async () => {
    const approval = {runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Recovered approval"};
    mockGetChatWorkSurface.mockResolvedValue({sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true, pendingApprovals: [approval]});
    render(<ToastProvider><ChatView initial={makeDetail(null)} /></ToastProvider>);
    expect(await screen.findByText("Recovered approval")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", {name: "Allow once"}));
    await waitFor(() => expect(mockRespondChatRunApproval).toHaveBeenCalledWith("chat-123", approval, "allow"));
  });

  it("retries an incomplete settled-run snapshot until the approval is available", async () => {
    vi.useFakeTimers();
    try {
      const approval = {runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Recovered after retry"};
      mockGetChatWorkSurface
        .mockResolvedValueOnce({sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: false, pendingApprovals: []})
        .mockResolvedValue({sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true, pendingApprovals: [approval]});
      render(<ToastProvider><ChatView initial={makeDetail(null)} /></ToastProvider>);
      await act(async () => {});
      expect(screen.queryByText("Recovered after retry")).not.toBeInTheDocument();
      await act(async () => { await vi.advanceTimersByTimeAsync(3_000); });
      expect(screen.getByText("Recovered after retry")).toBeInTheDocument();
      expect(mockGetChatWorkSurface).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([false, true, "unavailable"] as const)("reconciles child approvals after root failure (%s)", async childWaiting => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    const approval = { runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Child approval" };
    mockGetChatWorkSurface.mockImplementation(async () => {
      if (childWaiting === "unavailable") throw new Error("recovery unavailable");
      return {
        sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true,
        pendingApprovals: childWaiting ? [approval] : [],
      };
    });
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    const handlers = mockStreamExistingChatRun.mock.calls[0][2];
    act(() => handlers.onApprovalRequired?.(approval));
    expect(screen.getByText("Child approval")).toBeInTheDocument();
    act(() => {
      handlers.onRunFinished?.({ runId: "run-123", status: "failed" });
      handlers.onRunUpdated?.({ runId: "run-123", status: "failed", waitingFor: null });
    });
    await waitFor(() => expect(mockGetChatWorkSurface.mock.calls.length).toBeGreaterThan(1));
    await waitFor(() => expect(Boolean(screen.queryByText("Child approval"))).toBe(childWaiting !== false));
  });

  it("retries recovery when a child approval arrives during failure recovery", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    const approval = { runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard" as const, displayLabel: "Child approval" };
    const empty = { sessionId: "chat-123", runId: "run-123", events: [], pendingApprovalsComplete: true, pendingApprovals: [] };
    mockGetChatWorkSurface.mockResolvedValueOnce(empty);
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    await waitFor(() => expect(mockGetChatWorkSurface).toHaveBeenCalledOnce());
    let deliver!: (value: typeof empty) => void;
    mockGetChatWorkSurface.mockImplementationOnce(() => new Promise(resolve => { deliver = resolve; }))
      .mockResolvedValueOnce({ ...empty, pendingApprovals: [approval] });
    const handlers = mockStreamExistingChatRun.mock.calls[0][2];
    act(() => handlers.onRunFinished?.({ runId: "run-123", status: "failed" }));
    await waitFor(() => expect(deliver).toBeDefined());
    act(() => handlers.onApprovalRequired?.(approval));
    await act(async () => deliver(empty));
    await waitFor(() => expect(mockGetChatWorkSurface).toHaveBeenCalledTimes(3));
    expect(screen.getByText("Child approval")).toBeInTheDocument();
  });

  it("keeps child approvals when a run is delegated", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    const handlers = mockStreamExistingChatRun.mock.calls[0][2];
    act(() => {
      handlers.onApprovalRequired?.({ runId: "child", requestId: "request", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "Child approval" });
      handlers.onRunFinished?.({ runId: "run-123", status: "delegated" });
    });
    expect(screen.getByText("Child approval")).toBeInTheDocument();
  });

  it.each([true, false])("a new run retires stale approvals (terminal event received: %s)", async terminalEvent => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    let newHandlers: Parameters<typeof streamChatMessage>[2] | undefined;
    mockStreamChatMessage.mockImplementation((_chatId, _payload, handlers) => {
      newHandlers = handlers;
      return new Promise(() => {});
    });
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    const oldHandlers = mockStreamExistingChatRun.mock.calls[0][2];
    act(() => oldHandlers.onApprovalRequired?.({ runId: "old-child", requestId: "old", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "Old approval" }));
    expect(screen.getByText("Old approval")).toBeInTheDocument();
    act(() => {
      if (terminalEvent) oldHandlers.onRunFinished?.({ runId: "run-123", status: "completed" });
      oldHandlers.onDone?.("Finished");
    });
    await userEvent.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => expect(newHandlers).toBeDefined());
    act(() => {
      newHandlers?.onRunStarted?.("new-root");
      newHandlers?.onApprovalRequired?.({ runId: "new-child", requestId: "new", sessionId: "chat-123", tool: "bash", approvalKind: "standard", displayLabel: "New approval" });
    });
    expect(screen.queryByText("Old approval")).not.toBeInTheDocument();
    expect(screen.getByText("New approval")).toBeInTheDocument();
  });

  it("does not restore a stale approval after a child resumes during recovery", async () => {
    let deliver!: (value: Awaited<ReturnType<typeof getChatWorkSurface>>) => void;
    mockGetChatWorkSurface.mockImplementation(() => new Promise(resolve => { deliver = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalled());
    act(() => mockStreamExistingChatRun.mock.calls[0][2].onInteractionResolved?.("child", "old"));
    await act(async () => deliver({
      sessionId: "chat-123", runId: "run-123", events: [],
      pendingApprovals: [{ runId: "child", requestId: "old", sessionId: "chat-123", tool: "bash", approvalKind: "protected_bash_write", displayLabel: "Stale child" }],
    }));
    expect(screen.queryByText("Stale child")).not.toBeInTheDocument();
  });

  it.each([
    { mode: "send", clear: "none" }, { mode: "attach", clear: "none" },
    { mode: "attach", clear: "stream" }, { mode: "attach", clear: "done" },
  ])("preserves pending answer patches on canonical failure ($mode, reasoning clear=$clear)", async ({ mode, clear }) => {
    const frames = mockAnimationFrameQueue();
    const reason = "Completion could not be saved. Reopen the session to check its recorded state before retrying.";
    const fail = async (handlers: Parameters<typeof streamChatMessage>[2]) => {
      handlers.onRunStarted?.("run-123");
      handlers.onText?.("Useful partial answer");
      handlers.onReasoning?.("Partial reasoning");
      if (clear === "stream") handlers.onReasoning?.("");
      if (clear === "done") handlers.onReasoningDone?.("");
      handlers.onRunUpdated?.({ runId: "run-123", status: "failed", waitingFor: null });
      throw new WebApiError(500, reason, "canonical_persistence_failed");
    };
    mockStreamChatMessage.mockImplementation((_id, _payload, handlers) => fail(handlers));
    mockStreamExistingChatRun.mockImplementation((_id, _run, handlers) => fail(handlers));
    try {
      render(<ChatView initial={makeDetail(mode === "attach" ? defaultActiveRun : null)} />);
      if (mode === "send") {
        const user = userEvent.setup();
        await user.click(screen.getByRole("button", { name: "Submit composer" }));
      }
      const expected = `Useful partial answer\n\n${reason}`;
      const message = await screen.findByText(expected, { normalizer: text => text });
      expect(message).toHaveAttribute("data-reasoning", clear === "none" ? "Partial reasoning" : "");
      expect(screen.queryByText(/could not reach the Astra runtime/)).not.toBeInTheDocument();
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(mode === "attach" ? 1 : 0);
      expect(mockGetChat).not.toHaveBeenCalled();
    } finally {
      frames.restore();
    }
  });

  it("preserves the answer and active run when continuation is unavailable", async () => {
    const reason = "The observer cannot resume this stream.";
    mockStreamExistingChatRun.mockRejectedValue(new WebApiError(409, reason, "stream_continuation_unavailable"));
    const initial = makeDetail({ ...defaultActiveRun, assistantMessageId: "assistant" });
    initial.messages = [{ id: "assistant", role: "assistant", content: "Saved partial answer",
      reasoning: "Saved reasoning", status: "streaming", createdAt: "2026-06-07T00:00:00Z" }];
    render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent(reason));
    expect(screen.getByText("Saved partial answer")).toBeInTheDocument();
    expect(screen.queryByText(/could not reach the Astra runtime/)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
    expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
  });

  it("shows workspace selection errors directly in the assistant message", async () => {
    const user = userEvent.setup();
    const message =
      "The referenced path is outside the selected file environment: /workspace/other. Choose the environment that contains it or use a path inside the current one.";
    composerPayload = {
      text: "review /workspace/other",
      options: composerPayload.options,
    };
    mockStreamChatMessage.mockRejectedValue(
      new WebApiError(409, message, "workspace_path_mismatch"),
    );

    render(<ChatView initial={makeDetail(null)} />);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(screen.getByText(message)).toBeInTheDocument();
    });
    expect(
      screen.queryByText(/could not reach the Astra runtime/i),
    ).not.toBeInTheDocument();
  });

  it("reconciles pending first-turn placeholders with persisted stream messages", async () => {
    mockStreamChatMessage.mockImplementation(
      async (_chatId, _payload, handlers) => {
        handlers.onLocalMessages?.({
          userMessage: {
            id: "pending-user-1",
            role: "user",
            content: "first message",
            createdAt: "2026-06-07T00:00:00.000Z",
            status: "complete",
          },
          assistantMessage: {
            id: "persisted-assistant-1",
            role: "assistant",
            content: "",
            createdAt: "2026-06-07T00:00:01.000Z",
            reasoning: "",
            reasoningStatus: "streaming",
            status: "streaming",
          },
        });
        handlers.onText?.("first streamed reply");
        handlers.onDone?.("first streamed reply");
        return "first streamed reply";
      },
    );

    render(
      <ChatView
        initial={{
          ...makeDetail(null),
          messages: [
            {
              id: "pending-user-1",
              role: "user",
              content: "first message",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "complete",
            },
          ],
          pendingTurn: {
            messageId: "pending-user-1",
            content: "first message",
            options: {
              webSearch: false,
              thinking: true,
              model: "sonnet-4.6-adaptive",
              activeSkills: [],
            },
          },
        }}
      />,
    );

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        {
          content: "first message",
          options: {
            webSearch: false,
            thinking: true,
            model: "sonnet-4.6-adaptive",
            activeSkills: [],
          },
          workspace: null,
          pendingMessageId: "pending-user-1",
        },
        expect.objectContaining({
          onLocalMessages: expect.any(Function),
          onText: expect.any(Function),
          onDone: expect.any(Function),
        }),
      );
    });
    await waitFor(() => {
      expect(screen.getByText("first streamed reply")).toBeInTheDocument();
    });
    expect(screen.getAllByText("first message")).toHaveLength(1);
  });

  it("does not start pending first-turn streams during an immediate effect cleanup", () => {
    vi.useFakeTimers();
    try {
      const { unmount } = render(
        <ChatView
          initial={{
            ...makeDetail(null),
            messages: [
              {
                id: "pending-user-1",
                role: "user",
                content: "first message",
                createdAt: "2026-06-07T00:00:00.000Z",
                status: "complete",
              },
            ],
            pendingTurn: {
              messageId: "pending-user-1",
              content: "first message",
              options: {
                webSearch: false,
                thinking: true,
                model: "sonnet-4.6-adaptive",
                activeSkills: [],
              },
            },
          }}
        />,
      );

      unmount();
      vi.runOnlyPendingTimers();

      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("starts a fresh stream after a run completes without a run_finished event", async () => {
    const user = userEvent.setup();
    mockStreamChatMessage
      .mockImplementationOnce(async (_chatId, _payload, handlers) => {
        handlers.onRunStarted?.("run-first");
        handlers.onText?.("first reply");
        handlers.onDone?.("first reply");
        return "first reply";
      })
      .mockImplementationOnce(async (_chatId, _payload, handlers) => {
        handlers.onRunStarted?.("run-second");
        handlers.onText?.("second reply");
        handlers.onDone?.("second reply");
        return "second reply";
      });

    render(<ChatView initial={makeDetail(null)} />);

    composerPayload = {
      text: "first turn",
      options: composerPayload.options,
    };
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => {
      expect(screen.getByText("first reply")).toBeInTheDocument();
    });

    composerPayload = {
      text: "second turn",
      options: composerPayload.options,
    };
    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledTimes(2);
    });
    expect(mockQueueChatRunInput).not.toHaveBeenCalled();
    expect(mockStreamChatMessage).toHaveBeenLastCalledWith(
      "chat-123",
      expect.objectContaining({
        content: "second turn",
      }),
      expect.any(Object),
    );
  });

  it("sends the chat-scoped selected edge workspace with new turns", async () => {
    const user = userEvent.setup();
    window.localStorage.setItem(
      "astra.web.workspaceSelection.chat-123",
      JSON.stringify({
        kind: "edge_workspace",
        edgeAgentId: "edge-1",
        displayName: "MacBook Pro",
        cwd: "/Users/test/astra",
      }),
    );
    mockGetEdgeStatus.mockResolvedValue({
      edges: [
        {
          edge_agent_id: "edge-1",
          hostname: "MacBook Pro",
          workspace_dir: "/Users/test/astra",
          connected_secs: 10,
        },
      ],
    });
    mockStreamChatMessage.mockResolvedValue("edge answer");

    render(<ChatView initial={makeDetail(null)} />);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({
          workspace: {
            kind: "edge_workspace",
            edgeAgentId: "edge-1",
            displayName: "MacBook Pro",
            cwd: "/Users/test/astra",
          },
        }),
        expect.any(Object),
      );
    });
  });

  it("does not auto-select the only connected edge workspace for new turns", async () => {
    const user = userEvent.setup();
    const edgeWorkspace = {
      kind: "edge_workspace" as const,
      edgeAgentId: "edge-1",
      displayName: "MacBook Pro",
      cwd: "/Users/test/astra",
    };
    mockGetEdgeStatus.mockResolvedValue({
      edges: [
        {
          edge_agent_id: "edge-1",
          hostname: "MacBook Pro",
          workspace_dir: "/Users/test/astra",
          connected_secs: 10,
        },
      ],
    });
    mockStreamChatMessage.mockResolvedValue("edge answer");

    render(<ChatView initial={makeDetail(null)} />);

    await waitFor(() => expect(mockGetEdgeStatus).toHaveBeenCalled());
    expect(mockUpdateChatWorkspaceSelection).not.toHaveBeenCalled();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        expect.not.objectContaining({ workspace: edgeWorkspace }),
        expect.any(Object),
      );
    });
  });

  it("does not expose environment controls in the main composer", async () => {
    const user = userEvent.setup();
    mockGetEdgeStatus.mockRejectedValue(new WebApiError(404, "Not Found"));
    mockStreamChatMessage.mockResolvedValue("default answer");

    render(<ChatView initial={makeDetail(null)} />);

    expect(screen.queryByText("Run in")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Sandbox" })).not.toBeInTheDocument();
    expect(screen.queryByText("404 Not Found")).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        expect.not.objectContaining({ workspace: expect.anything() }),
        expect.any(Object),
      );
    });
  });

  it("uses the persisted chat workspace selection for new turns", async () => {
    const user = userEvent.setup();
    const edgeWorkspace = {
      kind: "edge_workspace" as const,
      edgeAgentId: "edge-1",
      displayName: "MacBook Pro",
      cwd: "/Users/test/astra",
    };
    mockGetEdgeStatus.mockResolvedValue({
      edges: [
        {
          edge_agent_id: "edge-1",
          hostname: "MacBook Pro",
          workspace_dir: "/Users/test/astra",
          connected_secs: 10,
        },
      ],
    });
    mockStreamChatMessage.mockResolvedValue("edge answer");

    render(
      <ChatView
        initial={{
          ...makeDetail(null),
          workspaceSelection: edgeWorkspace,
        }}
      />,
    );

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({
          workspace: edgeWorkspace,
        }),
        expect.any(Object),
      );
    });
  });

  it("does not replace follow-up streaming text with stale hydrated transcript", async () => {
    vi.useFakeTimers();
    try {
      let streamSignal: AbortSignal | undefined;
      mockGetChat.mockResolvedValue({
        ...makeDetail(null),
        messages: [
          {
            id: "user-old",
            role: "user",
            content: "old turn",
            createdAt: "2026-06-07T00:00:00.000Z",
            status: "complete",
          },
          {
            id: "assistant-old",
            role: "assistant",
            content: "old reply",
            createdAt: "2026-06-07T00:00:01.000Z",
            status: "complete",
          },
        ],
      });
      mockStreamChatMessage.mockImplementation(
        async (_chatId, _payload, handlers) => {
          streamSignal = handlers.signal;
          handlers.onText?.("live second reply");
          return new Promise<string>(() => {});
        },
      );

      render(
        <ChatView
          initial={{
            ...makeDetail(null),
            messages: [
              {
                id: "user-old",
                role: "user",
                content: "old turn",
                createdAt: "2026-06-07T00:00:00.000Z",
                status: "complete",
              },
              {
                id: "assistant-old",
                role: "assistant",
                content: "old reply",
                createdAt: "2026-06-07T00:00:01.000Z",
                status: "complete",
              },
            ],
          }}
        />,
      );

      composerPayload = {
        text: "second turn",
        options: composerPayload.options,
      };
      await act(async () => {
        fireEvent.click(screen.getByRole("button", { name: "Submit composer" }));
        vi.advanceTimersByTime(16);
        await Promise.resolve();
      });
      expect(screen.getByText("live second reply")).toBeInTheDocument();
      await act(async () => {
        vi.advanceTimersByTime(3_100);
        await Promise.resolve();
      });

      expect(mockGetChat).not.toHaveBeenCalled();
      expect(streamSignal?.aborted).toBe(false);
      expect(screen.getByText("live second reply")).toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("refreshes a queue conflict and requires explicit submission for a fresh run", async () => {
    const user = userEvent.setup();
    mockQueueChatRunInput.mockRejectedValue(
      new WebApiError(409, "no active run is available for deferred input"),
    );
    mockGetChat.mockResolvedValue(makeDetail(null));
    mockStreamChatMessage.mockResolvedValue("streamed fallback answer");

    render(<ChatView initial={makeDetail()} />);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockGetChat).toHaveBeenCalledWith("chat-123");
    });
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(screen.queryByText("Message queued")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        {
          content: "queue this follow-up",
          options: composerPayload.options,
          workspace: null,
          clientMessageId: expect.any(String),
        },
        expect.any(Object),
      );
    });
    expect(window.alert).not.toHaveBeenCalled();
  });

  it.each(["committed", "batched", "session", "message"] as const)("ignores stale queue-conflict recovery (%s)", async scope => {
    const batched = scope === "batched";
    const user = userEvent.setup();
    let refresh!: (value: ChatDetail) => void;
    mockQueueChatRunInput.mockRejectedValue(new WebApiError(409, "no active run"));
    mockGetChat.mockImplementation(() => new Promise(resolve => { refresh = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ChatView initial={makeDetail()} />);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => expect(mockGetChat).toHaveBeenCalledOnce());
    const next = makeDetail({ runId: "root-b", status: "running", assistantMessageId: "assistant-b", nextEventIndex: 12 });
    if (scope === "session") {
      next.activeRun = { ...makeDetail().activeRun!, nextEventIndex: 12 };
      next.session = { ...next.session!, backendSessionId: "session-b" };
      next.messages = makeDetail().messages;
    }
    if (scope === "message") next.activeRun!.runId = "run-123";
    next.messages[0].content = "Selected queue replacement B";
    const replace = () => replaceSnapshot(next);
    if (!batched) act(replace);
    await act(async () => {
      if (batched) replace();
      refresh(makeDetail(null));
    });
    expect(screen.getByText("Selected queue replacement B")).toBeInTheDocument();
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(mockStreamExistingChatRun).toHaveBeenLastCalledWith("chat-123", next.activeRun!.runId, expect.anything(),
      { assistantMessageId: next.activeRun!.assistantMessageId, nextEventIndex: 12, sessionId: next.session?.backendSessionId });
    expect(mockStreamExistingChatRun.mock.lastCall?.[2].signal?.aborted).toBe(false);
  });

  it.each([401, 404, 500])("does not navigate away for a stale queue error (%s)", async status => {
    const user = userEvent.setup();
    let reject!: (error: Error) => void;
    mockQueueChatRunInput.mockImplementation(() => new Promise((_resolve, fail) => { reject = fail; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ChatView initial={makeDetail()} />);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    const next = makeDetail({ runId: "root-b", status: "running", assistantMessageId: "assistant-b", nextEventIndex: 12 });
    next.messages[0].content = "Selected B after queue error";
    act(() => replaceSnapshot(next));
    await act(async () => reject(new WebApiError(status, "queue response failed")));
    expect(screen.getByText("Selected B after queue error")).toBeInTheDocument();
    expect(pushMock).not.toHaveBeenCalled();
    expect(replaceMock).not.toHaveBeenCalled();
    expect(mockGetChat).not.toHaveBeenCalled();
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(composerSubmissionError).toBeInstanceOf(WebApiError);
    expect(mockStreamExistingChatRun.mock.lastCall?.[2].signal?.aborted).toBe(false);
  });

  it("keeps observation and reports failure when queue-conflict refresh fails", async () => {
    const user = userEvent.setup();
    mockQueueChatRunInput.mockRejectedValue(new WebApiError(409, "queue conflict"));
    mockGetChat.mockRejectedValue(new Error("refresh unavailable"));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    const initial = makeDetail();
    initial.messages[0].content = "Current answer";
    render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => expect(composerSubmissionError).toBeInstanceOf(WebApiError));
    expect(screen.getByText("Current answer")).toBeInTheDocument();
    expect(screen.getByText(/Queued input could not be confirmed/)).toBeInTheDocument();
    expect(mockGetChat).toHaveBeenCalledOnce();
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(mockStreamExistingChatRun.mock.lastCall?.[2].signal?.aborted).toBe(false);
  });

  it("shows an explicit stop action instead of pretending queued input interrupts immediately", async () => {
    const user = userEvent.setup();
    mockStopChatRun.mockResolvedValue({});

    render(<ChatView initial={makeDetail()} />);

    expect(screen.queryByText("Run in progress")).not.toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Stop run" }),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Stop run" }));

    await waitFor(() => {
      expect(mockStopChatRun).toHaveBeenCalledWith("chat-123", { chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: expect.any(String) });
    });
    expect(screen.getByText("Stopped.")).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Stop run" }),
    ).not.toBeInTheDocument();
    expect(mockQueueChatRunInput).not.toHaveBeenCalled();
  });

  it("opens background task, agent, and tool activity from the chat timeline", async () => {
    const user = userEvent.setup();
    mockGetChatWorkSurface.mockResolvedValue({
      sessionId: "chat-123",
      runId: "run-123",
      taskGraph: canonicalTaskGraph(),
      events: [
        {
          type: "agent_spawned",
          agent_id: "agent-1",
          run_id: "child-run",
          parent_run_id: "run-123",
          agent_type: "code-review",
          description: "Review the branch",
          timestamp: 1_801_000_000_000,
        },
        {
          type: "agent_completed",
          agent_id: "agent-1",
          result_summary: "No blockers",
          timestamp: 1_801_000_001_000,
        },
        {
          type: "tool_transport_failed",
          call_id: "call-1",
          tool: "bash",
          success: false,
          error: "Edge transport disconnected",
          error_kind: "transport_disconnected",
          blocked: true,
          workspace: {
            kind: "edge_workspace",
            display_name: "MacBook Pro",
            cwd: "/Users/test/astra",
            authority: "read_write",
            fallback_policy: "disabled",
          },
          executor: {
            kind: "edge_agent",
            executor_id: "edge-macbook-1",
            display_name: "MacBook Pro",
            transport: "edge_ws",
            status: "offline",
          },
          transport: "edge_ws",
          fallback_policy: "disabled",
          route: "edge_agent",
          timestamp: 1_801_000_002_000,
        },
      ],
      generatedAt: "2026-06-07T00:00:00.000Z",
    });

    render(<ChatView initial={makeDetail()} />);

    const backgroundWork = await screen.findByLabelText("Background work");
    expect(within(backgroundWork).getAllByText("Needs attention").length).toBeGreaterThan(0);
    expect(
      screen.getByRole("button", { name: /Open tasks activity/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: /Open agents activity/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: /Open tools activity/i }),
    ).toBeInTheDocument();
    expect(screen.getAllByText("bash").length).toBeGreaterThan(0);
    expect(
      screen.getAllByText("transport disconnected").length,
    ).toBeGreaterThan(0);

    await user.click(
      screen.getByRole("button", { name: /Open tools activity/i }),
    );
    expect(await screen.findAllByText("Needs attention")).not.toHaveLength(0);
    expect(
      await screen.findAllByText("Environment unavailable"),
    ).not.toHaveLength(0);
    expect(screen.getAllByText("Runtime").length).toBeGreaterThan(0);
    expect(screen.getAllByText("MacBook Pro").length).toBeGreaterThan(0);
    expect(screen.getAllByText("Files").length).toBeGreaterThan(0);
    expect(
      screen.getAllByText("/Users/test/astra").length,
    ).toBeGreaterThan(0);
    expect(screen.getAllByText("Connection").length).toBeGreaterThan(0);
    expect(screen.getAllByText("edge ws").length).toBeGreaterThan(0);
    expect(screen.getAllByText("Policy").length).toBeGreaterThan(0);
    expect(screen.getAllByText("disabled").length).toBeGreaterThan(0);
    expect(
      screen.getAllByText(
      "Execution connection disconnected. Reconnect it before retrying.",
      ).length,
    ).toBeGreaterThan(0);

    await user.click(
      screen.getByRole("button", { name: /Open agents activity/i }),
    );
    expect(await screen.findAllByText("No blockers")).not.toHaveLength(0);
    expect(await screen.findAllByText("Live activity")).not.toHaveLength(0);
    await waitFor(() => {
      expect(mockGetChatWorkSurfaceRun).toHaveBeenCalledWith(
        "chat-123",
        "child-run",
        expect.any(AbortSignal),
      );
    });
  });

  it("keeps a terminal blocked task visible after the run has left the chat header", async () => {
    const user = userEvent.setup();
    const taskGraph = canonicalTaskGraph();
    taskGraph.items.entries[0] = {
      ...taskGraph.items.entries[0]!,
      execution: {
        status: "completed",
        terminal: true,
        run: {
          run_id: "run-123",
          attempt_id: "run-123",
          graph_revision: 1,
          run_generation: 1,
          last_event_idx: 7,
          updated_at: "2026-08-04T00:00:00Z",
        },
      },
      delivery: {
        status: "blocked",
        summary: "The web capability is unavailable.",
        blocker_kind: "capability_unavailable",
        unavailable_capabilities: ["web_fetch"],
      },
    };
    mockGetChatWorkSurface.mockResolvedValue({
      sessionId: "chat-123",
      runId: "run-123",
      taskGraph,
      events: [],
      generatedAt: "2026-08-04T00:00:01Z",
    });

    render(<ChatView initial={makeDetail(null)} />);

    const backgroundWork = await screen.findByLabelText("Background work");
    expect(within(backgroundWork).getByText("Needs attention")).toBeInTheDocument();
    expect(screen.getAllByText("Blocked").length).toBeGreaterThan(0);
    await user.click(screen.getByRole("button", { name: /Open tasks activity/i }));
    expect(screen.getAllByText("Blocked").length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Needs attention 1" })).toBeInTheDocument();
  });

  it("shows parent-paused subagent work as waiting in the chat timeline", async () => {
    mockGetChatWorkSurface.mockResolvedValue({
      sessionId: "chat-123",
      runId: "run-123",
      taskGraph: null,
      events: [
        {
          type: "agent_spawned",
          agent_id: "agent-1",
          run_id: "child-run",
          parent_run_id: "run-123",
          agent_type: "code-review",
          description: "Review the branch",
          timestamp: 1_801_000_000_000,
        },
        {
          type: "run_interrupted",
          run_id: "run-123",
          kind: "empty_completion",
          resumable: true,
          timestamp: 1_801_000_001_000,
        },
      ],
      generatedAt: "2026-06-07T00:00:00.000Z",
    });

    render(<ChatView initial={makeDetail()} />);

    const card = await screen.findByLabelText("Background work");
    expect(within(card).getAllByText("Waiting").length).toBeGreaterThan(0);
    expect(within(card).getByText("Review the branch")).toBeInTheDocument();
    expect(within(card).queryByText("Needs attention")).toBeNull();
    expect(within(card).queryByText("interrupted")).toBeNull();
  });

  it("shows empty-completion subagent work as final-answer work in the chat timeline", async () => {
    mockGetChatWorkSurface.mockResolvedValue({
      sessionId: "chat-123",
      runId: "run-123",
      taskGraph: null,
      events: [
        {
          type: "agent_spawned",
          agent_id: "agent-weather",
          run_id: "child-weather",
          parent_run_id: "run-123",
          agent_type: "research",
          description: "Fetch Shanghai weather",
          timestamp: 1_801_000_000_000,
        },
        {
          type: "agent_interrupted",
          agent_id: "agent-weather",
          run_id: "child-weather",
          parent_run_id: "run-123",
          reason: "empty_completion",
          result_summary: "上海今日小雨，33°C / 25°C。",
          timestamp: 1_801_000_001_000,
        },
      ],
      generatedAt: "2026-06-07T00:00:00.000Z",
    });

    render(<ChatView initial={makeDetail()} />);

    const card = await screen.findByLabelText("Background work");
    expect(within(card).getByText("Needs final answer")).toBeInTheDocument();
    expect(within(card).getByText("Fetch Shanghai weather")).toBeInTheDocument();
    expect(within(card).queryByText("Needs attention")).toBeNull();
    expect(within(card).queryByText("Interrupted")).toBeNull();
  });

  it("continues queueing follow-up input while the active run is input-queued", async () => {
    const user = userEvent.setup();
    mockQueueChatRunInput.mockResolvedValue({
      userMessage: {
        id: "queued-user-1",
        role: "user",
        content: "queue this follow-up",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "complete",
      },
      assistantMessage: {
        id: "queued-assistant-1",
        role: "assistant",
        content: "",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "streaming",
      },
      activeRun: {
        runId: "run-123",
        status: "input-queued",
        waitingFor: "user_input",
        assistantMessageId: "queued-assistant-1",
        nextEventIndex: 0,
      },
    });

    render(
      <ChatView
        initial={makeDetail({
          runId: "run-123",
          status: "input-queued",
          waitingFor: "user_input",
        })}
      />,
    );

    expect(screen.getAllByText("Message queued").length).toBeGreaterThan(0);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockQueueChatRunInput).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({
          sessionId: "chat-123", runId: "run-123",
          content: "queue this follow-up",
          options: composerPayload.options,
          pendingMessageId: expect.any(String),
        }),
      );
    });
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
    expect(mockStreamExistingChatRun).toHaveBeenCalledWith(
      "chat-123",
      "run-123",
      expect.objectContaining({
        onText: expect.any(Function),
        onDone: expect.any(Function),
      }),
      expect.objectContaining({
        assistantMessageId: "queued-assistant-1",
      }),
    );
  });

  it("does not send stop while deferred input queueing is in flight", async () => {
    const user = userEvent.setup();
    let resolveQueue: (
      value: Awaited<ReturnType<typeof queueChatRunInput>>,
    ) => void = () => {};
    mockQueueChatRunInput.mockReturnValue(
      new Promise((resolve) => {
        resolveQueue = resolve;
      }),
    );

    render(<ChatView initial={makeDetail()} />);

    await user.click(screen.getByRole("button", { name: "Submit composer" }));
    await waitFor(() => {
      expect(mockQueueChatRunInput).toHaveBeenCalledWith(
        "chat-123",
        expect.objectContaining({
          sessionId: "chat-123", runId: "run-123",
          content: "queue this follow-up",
          options: composerPayload.options,
          pendingMessageId: expect.any(String),
        }),
      );
    });
    expect(screen.getByRole("button", { name: "Stop run" })).toBeDisabled();

    await user.click(screen.getByRole("button", { name: "Stop run" }));

    expect(mockStopChatRun).not.toHaveBeenCalled();

    resolveQueue({
      userMessage: {
        id: "queued-user-1",
        role: "user",
        content: "queue this follow-up",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "complete",
      },
      assistantMessage: {
        id: "queued-assistant-1",
        role: "assistant",
        content: "",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "streaming",
      },
      activeRun: {
        runId: "run-123",
        status: "input-queued",
        waitingFor: "user_input",
        assistantMessageId: "queued-assistant-1",
        nextEventIndex: 0,
      },
    });
    await waitFor(() => {
      expect(screen.getByText("queue this follow-up")).toBeInTheDocument();
    });
  });

  it("keeps the visible run cancelling while backend cancellation is in flight", async () => {
    const user = userEvent.setup();
    let resolveStop: (
      value: Awaited<ReturnType<typeof stopChatRun>>,
    ) => void = () => {};
    mockStopChatRun.mockReturnValue(
      new Promise((resolve) => {
        resolveStop = resolve;
      }),
    );

    render(<ChatView initial={makeDetail()} />);

    await user.click(screen.getByRole("button", { name: "Stop run" }));
    await waitFor(() => {
      expect(mockStopChatRun).toHaveBeenCalledWith("chat-123", { chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: expect.any(String) });
    });
    expect(screen.getByText("Stopped.")).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Submit composer" }),
    ).toBeDisabled();
    expect(screen.getAllByText("Stopping").length).toBeGreaterThan(0);

    resolveStop({});
    await waitFor(() => {
      expect(screen.queryByText("Stopping")).not.toBeInTheDocument();
    });
    expect(
      screen.getByRole("button", { name: "Submit composer" }),
    ).not.toBeDisabled();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        {
          content: "queue this follow-up",
          options: composerPayload.options,
          workspace: null,
          clientMessageId: expect.any(String),
        },
        expect.any(Object),
      );
    });
    expect(mockQueueChatRunInput).not.toHaveBeenCalled();
  });

  it("restores the active run when stop and refresh both fail", async () => {
    const user = userEvent.setup();
    mockStopChatRun.mockRejectedValue(new Error("runtime cancellation failed"));
    mockGetChat.mockRejectedValue(new Error("refresh failed"));

    render(
      <ToastProvider>
        <ChatView
          initial={{
            ...makeDetail({
              ...defaultActiveRun,
              assistantMessageId: "assistant-active",
            }),
            messages: [
              {
                id: "assistant-active",
                role: "assistant",
                content: "working...",
                createdAt: "2026-06-07T00:00:00.000Z",
                status: "streaming",
                reasoningStatus: "streaming",
              },
            ],
          }}
        />
      </ToastProvider>,
    );

    await user.click(screen.getByRole("button", { name: "Stop run" }));

    await waitFor(() => {
      expect(mockStopChatRun).toHaveBeenCalledWith("chat-123", { chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: expect.any(String) });
    });
    await waitFor(() => {
      expect(mockGetChat).toHaveBeenCalledWith("chat-123", expect.any(AbortSignal));
    });
    await waitFor(() => {
      expect(screen.queryByText("Stopping")).not.toBeInTheDocument();
    });
    expect(screen.getAllByText("Working").length).toBeGreaterThan(0);
    expect(screen.getByText("working...")).toBeInTheDocument();
    expect(screen.queryByText(/Stopped\./)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Stop run" })).not.toBeDisabled();
    expect(screen.getByText("runtime cancellation failed")).toBeInTheDocument();
  });

  it("restores the active run when stop hangs and refresh fails", async () => {
    vi.useFakeTimers();
    try {
      mockStopChatRun.mockReturnValue(new Promise(() => {}));
      mockGetChat.mockRejectedValue(new Error("refresh failed"));

      render(
        <ToastProvider>
          <ChatView
            initial={{
              ...makeDetail({
                ...defaultActiveRun,
                assistantMessageId: "assistant-active",
              }),
              messages: [
                {
                  id: "assistant-active",
                  role: "assistant",
                  content: "working...",
                  createdAt: "2026-06-07T00:00:00.000Z",
                  status: "streaming",
                  reasoningStatus: "streaming",
                },
              ],
            }}
          />
        </ToastProvider>,
      );

      await act(async () => {
        fireEvent.click(screen.getByRole("button", { name: "Stop run" }));
        await Promise.resolve();
      });

      expect(mockStopChatRun).toHaveBeenCalledWith("chat-123", { chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: expect.any(String) });
      await act(async () => {
        vi.advanceTimersByTime(10_000);
        await Promise.resolve();
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(mockGetChat).toHaveBeenCalledWith("chat-123", expect.any(AbortSignal));
      expect(screen.queryByText("Stopping")).not.toBeInTheDocument();
    expect(screen.getAllByText("Working").length).toBeGreaterThan(0);
      expect(screen.getByText("working...")).toBeInTheDocument();
      expect(screen.queryByText(/Stopped\./)).not.toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).not.toBeDisabled();
      expect(screen.getByText("Stop request timed out.")).toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("retries active run stream reattach after a transient failure", async () => {
    vi.useFakeTimers();
    try {
      mockStreamExistingChatRun
        .mockRejectedValueOnce(new Error("temporary stream failure"))
        .mockResolvedValueOnce("");

      const initial = makeDetail();
      mockGetChat.mockResolvedValue(initial);
      render(<ChatView initial={initial} />);

      await act(async () => {
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(1);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1_000);
      });

      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("bounds interrupted GETs and resets the budget on authoritative pause/resume", async () => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const initial = makeDetail();
    initial.messages[0].content = "Saved partial answer";
    mockGetChat.mockResolvedValue(initial);
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async () => new Response(
      'data: {"type":"session_info","session_id":"chat-123","run_id":"run-123"}\n\n'));
    try {
      render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
      for (let elapsed = 0; elapsed <= 20_000 && mockStreamExistingChatRun.mock.calls.length < 5; elapsed += 1_000) {
        await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      }
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
      expect(screen.getByRole("alert")).toHaveTextContent("The run stream was interrupted");
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
      mockStopChatRun.mockResolvedValue({ cancelPending: true,
        activeRun: { ...initial.activeRun!, status: "cancelling" } });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      const paused = { ...initial, activeRun: { ...initial.activeRun!, status: "paused" } };
      mockGetChat.mockResolvedValue(paused);
      act(() => replaceSnapshot(paused));
      mockGetChat.mockResolvedValue(initial);
      act(() => replaceSnapshot(initial));
      for (let elapsed = 0; elapsed <= 20_000 && mockStreamExistingChatRun.mock.calls.length < 10; elapsed += 1_000) {
        await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      }
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(10);
      expect(screen.getByRole("alert")).toHaveTextContent("The run stream was interrupted");
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(10);
      expect(screen.getByText("Saved partial answer")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
      expect(mockStopChatRun).toHaveBeenCalledOnce();
    } finally { fetch.mockRestore(); vi.useRealTimers(); }
  });

  it("does not queue input for terminal active-run statuses", async () => {
    const user = userEvent.setup();
    mockStreamChatMessage.mockResolvedValue("new answer");

    render(
      <ChatView
        initial={makeDetail({
          runId: "run-123",
          status: "completed",
          waitingFor: null,
        })}
      />,
    );

    expect(screen.queryByText("Completed")).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", {
        name: /Open agents activity/i,
      }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(mockStreamChatMessage).toHaveBeenCalledWith(
        "chat-123",
        {
          content: "queue this follow-up",
          options: composerPayload.options,
          workspace: null,
          clientMessageId: expect.any(String),
        },
        expect.objectContaining({
          signal: expect.any(AbortSignal),
        }),
      );
    });
    expect(mockQueueChatRunInput).not.toHaveBeenCalled();
  });

  it("blocks new input for unknown non-terminal active-run statuses", async () => {
    const user = userEvent.setup();

    render(
      <ChatView
        initial={makeDetail({
          runId: "run-123",
          status: "initializing-provider",
          waitingFor: null,
        })}
      />,
    );

    expect(screen.getByText("Initializing provider")).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Submit composer" }),
    ).toBeDisabled();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    expect(mockQueueChatRunInput).not.toHaveBeenCalled();
    expect(mockStreamChatMessage).not.toHaveBeenCalled();
  });

  it("keeps blocked active runs visible in activity and reattaches", async () => {
    render(
      <ChatView
        initial={makeDetail({
          runId: "run-blocked",
            assistantMessageId: "assistant-blocked",
          status: "blocked",
          waitingFor: "executor_offline",
        })}
      />,
    );

    expect(screen.getByText("Needs attention")).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Submit composer" }),
    ).toBeEnabled();
    await waitFor(() => {
      expect(mockStreamExistingChatRun).toHaveBeenCalledWith(
        "chat-123",
        "run-blocked",
        expect.any(Object),
        expect.any(Object),
      );
    });
  });

  it("does not auto-scroll deferred messages over manual scrollback", async () => {
    const user = userEvent.setup();
    const scrollTo = vi.fn();
    mockQueueChatRunInput.mockResolvedValue({
      userMessage: {
        id: "queued-user-1",
        role: "user",
        content: "queue this follow-up",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "complete",
      },
      assistantMessage: {
        id: "queued-assistant-1",
        role: "assistant",
        content: "",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "streaming",
      },
      activeRun: {
        runId: "run-123",
        status: "input-queued",
        waitingFor: "user_input",
        assistantMessageId: "queued-assistant-1",
        nextEventIndex: 0,
      },
    });

    render(
      <ChatView
        initial={{
          ...makeDetail(),
          messages: [
            {
              id: "existing-user",
              role: "user",
              content: "older message",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "complete",
            },
          ],
        }}
      />,
    );

    const scroller = screen.getByTestId("chat-scroll-container");
    Object.defineProperties(scroller, {
      scrollHeight: { configurable: true, value: 1000 },
      scrollTop: { configurable: true, value: 200 },
      clientHeight: { configurable: true, value: 500 },
      scrollTo: { configurable: true, value: scrollTo },
    });
    fireEvent.scroll(scroller);
    scrollTo.mockClear();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(screen.getByText("queue this follow-up")).toBeInTheDocument();
    });
    expect(scrollTo).not.toHaveBeenCalled();
  });

  it("auto-scrolls deferred messages when the user is pinned to the bottom", async () => {
    const user = userEvent.setup();
    const scrollTo = vi.fn();
    mockQueueChatRunInput.mockResolvedValue({
      userMessage: {
        id: "queued-user-1",
        role: "user",
        content: "queue this follow-up",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "complete",
      },
      assistantMessage: {
        id: "queued-assistant-1",
        role: "assistant",
        content: "",
        createdAt: "2026-06-07T00:00:00.000Z",
        status: "streaming",
      },
      activeRun: {
        runId: "run-123",
        status: "input-queued",
        waitingFor: "user_input",
        assistantMessageId: "queued-assistant-1",
        nextEventIndex: 0,
      },
    });

    render(
      <ChatView
        initial={{
          ...makeDetail(),
          messages: [
            {
              id: "existing-user",
              role: "user",
              content: "older message",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "complete",
            },
          ],
        }}
      />,
    );

    const scroller = screen.getByTestId("chat-scroll-container");
    Object.defineProperties(scroller, {
      scrollHeight: { configurable: true, value: 1000 },
      scrollTop: { configurable: true, value: 430 },
      clientHeight: { configurable: true, value: 500 },
      scrollTo: { configurable: true, value: scrollTo },
    });
    fireEvent.scroll(scroller);
    scrollTo.mockClear();

    await user.click(screen.getByRole("button", { name: "Submit composer" }));

    await waitFor(() => {
      expect(scrollTo).toHaveBeenCalledWith({ top: 1000 });
    });
  });

  it("does not auto-scroll streaming updates over upward scroll intent", async () => {
    const scrollTo = vi.fn();
    let streamHandlers: Parameters<typeof streamExistingChatRun>[2] | undefined;
    mockStreamExistingChatRun.mockImplementation(
      (_chatId, _runId, handlers) => {
        streamHandlers = handlers;
        return new Promise<string>(() => {});
      },
    );

    render(
      <ChatView
        initial={{
          ...makeDetail({
            runId: "run-123",
            status: "running",
            waitingFor: null,
            assistantMessageId: "assistant-streaming",
          }),
          messages: [
            {
              id: "user-1",
              role: "user",
              content: "older question",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "complete",
            },
            {
              id: "assistant-streaming",
              role: "assistant",
              content: "",
              reasoning: "Initial reasoning",
              reasoningStatus: "streaming",
              createdAt: "2026-06-07T00:00:01.000Z",
              status: "streaming",
            },
          ],
        }}
      />,
    );

    await waitFor(() => {
      expect(streamHandlers).toBeDefined();
    });
    expect(mockStreamExistingChatRun).toHaveBeenCalledWith(
      "chat-123",
      "run-123",
      expect.any(Object),
      expect.objectContaining({ assistantMessageId: "assistant-streaming" }),
    );

    const scroller = screen.getByTestId("chat-scroll-container");
    Object.defineProperties(scroller, {
      scrollHeight: { configurable: true, value: 2000 },
      scrollTop: { configurable: true, value: 1500 },
      clientHeight: { configurable: true, value: 500 },
      scrollTo: { configurable: true, value: scrollTo },
    });
    fireEvent.wheel(scroller, { deltaY: -120 });
    scrollTo.mockClear();

    const animationFrames = mockAnimationFrameQueue();
    try {
      act(() => {
        streamHandlers?.onText?.("Streaming text update");
        animationFrames.flushNext();
      });
    } finally {
      animationFrames.restore();
    }

    expect(scrollTo).not.toHaveBeenCalled();
  });

  it("continues auto-scrolling streaming updates while pinned to the bottom", async () => {
    const scrollTo = vi.fn();
    let streamHandlers: Parameters<typeof streamExistingChatRun>[2] | undefined;
    mockStreamExistingChatRun.mockImplementation(
      (_chatId, _runId, handlers) => {
        streamHandlers = handlers;
        return new Promise<string>(() => {});
      },
    );

    render(
      <ChatView
        initial={{
          ...makeDetail({
            runId: "run-123",
            status: "running",
            waitingFor: null,
            assistantMessageId: "assistant-streaming",
          }),
          messages: [
            {
              id: "assistant-streaming",
              role: "assistant",
              content: "",
              reasoning: "Initial reasoning",
              reasoningStatus: "streaming",
              createdAt: "2026-06-07T00:00:01.000Z",
              status: "streaming",
            },
          ],
        }}
      />,
    );

    await waitFor(() => {
      expect(streamHandlers).toBeDefined();
    });
    expect(mockStreamExistingChatRun).toHaveBeenCalledWith(
      "chat-123",
      "run-123",
      expect.any(Object),
      expect.objectContaining({ assistantMessageId: "assistant-streaming" }),
    );

    const scroller = screen.getByTestId("chat-scroll-container");
    Object.defineProperties(scroller, {
      scrollHeight: { configurable: true, value: 2000 },
      scrollTop: { configurable: true, value: 1500 },
      clientHeight: { configurable: true, value: 500 },
      scrollTo: { configurable: true, value: scrollTo },
    });
    fireEvent.scroll(scroller);
    scrollTo.mockClear();

    const animationFrames = mockAnimationFrameQueue();
    try {
      act(() => {
        streamHandlers?.onText?.("Streaming text update");
        animationFrames.flushNext();
      });
    } finally {
      animationFrames.restore();
    }

    await waitFor(() => {
      expect(screen.getByText("Streaming text update")).toBeInTheDocument();
    });

    await waitFor(() => {
      expect(scrollTo).toHaveBeenCalledWith({ top: 2000 });
    });
  });

  it("lets the web user resume a paused run instead of trapping the composer", async () => {
    const user = userEvent.setup();
    mockResumeChatRun.mockResolvedValue({
      activeRun: {
        runId: "run-123",
        status: "running",
        waitingFor: null,
        assistantMessageId: "assistant-1",
        nextEventIndex: 8,
      },
    });
    mockStreamExistingChatRun.mockResolvedValue("resumed assistant text");

    render(
      <ChatView
        initial={{
          ...makeDetail({
            runId: "run-123",
            status: "paused",
            waitingFor: null,
          }),
          messages: [
            {
              id: "assistant-1",
              role: "assistant",
              content: "Partial reply",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "streaming",
            },
          ],
        }}
      />,
    );

    expect(screen.getByText("Run paused")).toBeInTheDocument();
    expect(
      screen.getByText(
        "Continue this run or close it before changing direction.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Resume" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Stop" })).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Resume" }));

    await waitFor(() => {
      expect(mockResumeChatRun).toHaveBeenCalledWith("chat-123", { sessionId: "chat-123", runId: "run-123" });
    });
    await waitFor(() => {
      expect(mockStreamExistingChatRun).toHaveBeenCalledWith(
        "chat-123",
        "run-123",
        expect.objectContaining({
          onRunUpdated: expect.any(Function),
          onDone: expect.any(Function),
          onPaused: expect.any(Function),
        }),
        expect.objectContaining({
          assistantMessageId: expect.any(String),
        }),
      );
    });
  });

  it("patches the paused streaming assistant instead of the last completed assistant on resume", async () => {
    const user = userEvent.setup();
    mockResumeChatRun.mockResolvedValue({
      activeRun: {
        runId: "run-123",
        status: "running",
        waitingFor: null,
        assistantMessageId: "assistant-paused",
        nextEventIndex: 8,
      },
    });
    mockStreamExistingChatRun.mockImplementation(
      async (_chatId, _runId, handlers) => {
        handlers.onText?.("Resumed patch");
        handlers.onDone?.("Resumed final");
        return "Resumed final";
      },
    );

    render(
      <ChatView
        initial={{
          ...makeDetail({
            runId: "run-123",
            status: "paused",
            waitingFor: null,
          }),
          messages: [
            {
              id: "assistant-paused",
              role: "assistant",
              content: "Partial paused reply",
              createdAt: "2026-06-07T00:00:00.000Z",
              status: "streaming",
            },
            {
              id: "assistant-complete",
              role: "assistant",
              content: "Later completed note",
              createdAt: "2026-06-07T00:00:01.000Z",
              status: "complete",
            },
          ],
        }}
      />,
    );

    await user.click(screen.getByRole("button", { name: "Resume" }));

    await waitFor(() => {
      expect(screen.getByText("Resumed final")).toBeInTheDocument();
    });
    expect(screen.getByText("Later completed note")).toBeInTheDocument();
    expect(screen.queryByText("Partial paused reply")).not.toBeInTheDocument();
  });

  it("continues the authoritative completed paused assistant through the real browser consumer", async () => {
    const user = userEvent.setup();
    mockResumeChatRun.mockResolvedValue({ activeRun: {
      runId: "run-123", status: "running", assistantMessageId: "assistant-paused", nextEventIndex: 8,
    } });
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const events = [
      { type: "chat_stream_init", assistant_message_id: "assistant-paused", session_id: "chat-123", state: {
        runId: "run-123", assistantRawText: "Paused partial", assistantText: "Paused partial", reasoningText: "Saved reasoning",
        lastStatus: "complete", runLifecycle: "paused", terminalStatus: "paused", nextEventIndex: 8,
      } },
      { type: "session_info", session_id: "chat-123", run_id: "run-123" },
      { type: "run_resumed", run_id: "run-123", index: 8 },
      { type: "text_delta", content: " continued", index: 9 },
      { owner_generation: 4, type: "run_finished", run_id: "run-123", status: "completed", index: 10 },
      { type: "turn_complete", continuation_owner: "server" },
    ];
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(
      events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(""),
    ));
    try {
      const { container } = render(<ChatView initial={{
        ...makeDetail({ runId: "run-123", status: "paused", assistantMessageId: "assistant-paused" }),
        messages: [
          { id: "assistant-previous", role: "assistant", content: "Previous complete answer", createdAt: "2026-06-07T00:00:00.000Z", status: "complete" },
          { id: "assistant-paused", role: "assistant", content: "Paused partial", reasoning: "Saved reasoning",
            createdAt: "2026-06-07T00:00:01.000Z", status: "complete", reasoningStatus: "complete" },
        ],
      }} />);
      await user.click(screen.getByRole("button", { name: "Resume" }));
      await waitFor(() => expect(screen.getByText("Paused partial continued")).toBeInTheDocument());
      expect(mockStreamExistingChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", "run-123", expect.anything(), {
        assistantMessageId: "assistant-paused", nextEventIndex: 8, sessionId: "chat-123",
      });
      expect(screen.getByText("Paused partial continued")).toHaveAttribute("data-reasoning", "Saved reasoning");
      expect(screen.getByText("Previous complete answer")).toBeInTheDocument();
      expect(container.querySelectorAll("[data-reasoning]")).toHaveLength(2);
      expect(mockGetChat).not.toHaveBeenCalled();
    } finally { fetch.mockRestore(); }
  });

  it.each([
    { point: "reply", committed: false }, { point: "refresh", committed: false },
    { point: "reply", committed: true }, { point: "refresh", committed: true },
  ])("observes the committed newer binding after delayed $point (committed=$committed)", async ({ point, committed }) => {
    const user = userEvent.setup();
    const initial: ChatDetail = {
      ...makeDetail({ runId: "run-123", status: "paused", assistantMessageId: "assistant-a" }),
      messages: [
        { id: "assistant-a", role: "assistant", content: "Paused answer A", createdAt: "2026-06-07T00:00:00.000Z", status: "complete" },
        { id: "assistant-b", role: "assistant", content: "New selected answer B", createdAt: "2026-06-07T00:00:01.000Z", status: "complete" },
      ],
    };
    const response = { activeRun: { runId: "run-123", status: "running", assistantMessageId: "assistant-a", nextEventIndex: 8 } };
    let reply!: (value: Awaited<ReturnType<typeof resumeChatRun>>) => void;
    let refresh!: (value: ChatDetail) => void;
    mockResumeChatRun.mockImplementation(() => point === "reply" ? new Promise(resolve => { reply = resolve; })
      : Promise.resolve({ activeRun: { runId: "run-123", status: "running" } }));
    mockGetChat.mockImplementation(() => new Promise(resolve => { refresh = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ChatView initial={initial} />);
    await user.click(screen.getByRole("button", { name: "Resume" }));
    if (point === "refresh") await waitFor(() => expect(mockGetChat).toHaveBeenCalled());
    const replaceBinding = () => replaceSnapshot({
      ...initial, activeRun: { runId: "run-123", status: "running", assistantMessageId: "assistant-b", nextEventIndex: 12 },
    });
    if (committed) act(replaceBinding);
    await act(async () => {
      if (!committed) replaceBinding();
      if (point === "reply") reply(response);
      else refresh({ ...initial, activeRun: response.activeRun });
    });
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", "run-123", expect.anything(),
      { assistantMessageId: "assistant-b", nextEventIndex: 12, sessionId: "chat-123" }));
    expect(mockStreamExistingChatRun.mock.calls[0][2].signal?.aborted).toBe(false);
    expect(screen.getByText("New selected answer B")).toBeInTheDocument();
    expect(screen.getByText("Paused answer A")).toBeInTheDocument();
  });

  it.each(["streaming", "interrupted", "replaced"] as const)("keeps one pending POST transcript recovery (%s)", async mode => {
    vi.useFakeTimers();
    try {
      const userMessage = { id: "pending-user", role: "user" as const, content: "First turn", createdAt: "2026-06-07T00:00:00Z", status: "complete" as const };
      const assistant = { id: "assistant-a", role: "assistant" as const, content: "", createdAt: "2026-06-07T00:00:01Z", status: "streaming" as const };
      let resolveTranscript!: (detail: ChatDetail) => void;
      let failStream!: (error: Error) => void;
      mockGetChat.mockImplementation(() => new Promise(resolve => { resolveTranscript = resolve; }));
      mockStreamChatMessage.mockImplementation((_chat, _payload, handlers) => {
        handlers.onLocalMessages?.({ userMessage, assistantMessage: assistant });
        handlers.onRunStarted?.("root-a");
        return new Promise((_resolve, reject) => { failStream = reject; });
      });
      mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
      const initial: ChatDetail = { ...makeDetail(null), messages: [userMessage], pendingTurn: {
        messageId: userMessage.id, content: userMessage.content, options: composerPayload.options,
      } };
      render(<ChatView initial={initial} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(0); });
      expect(mockStreamChatMessage).toHaveBeenCalledOnce();
      const creation = mockStreamChatMessage.mock.calls[0][2].signal!;
      await act(async () => { await vi.advanceTimersByTimeAsync(3_000); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockGetChat).toHaveBeenCalledExactlyOnceWith("chat-123", creation);
      if (mode === "interrupted") {
        await act(async () => failStream(new WebApiError(502, "Lost stream", "stream_observation_interrupted")));
        expect(mockGetChat).toHaveBeenCalledOnce();
      }
      let replacement: AbortSignal | undefined;
      if (mode === "replaced") {
        const next = makeDetail({ runId: "root-b", status: "running", assistantMessageId: "assistant-b", nextEventIndex: 12 });
        next.messages[0].content = "Selected B";
        act(() => replaceSnapshot(next));
        await act(async () => { await vi.advanceTimersByTimeAsync(0); });
        expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
        replacement = mockStreamExistingChatRun.mock.calls[0][2].signal;
      }
      const persistedUser = mode === "interrupted" ? { ...userMessage, id: "input:root-a" } : userMessage;
      await act(async () => resolveTranscript({ ...makeDetail(null), messages: [persistedUser,
        { ...assistant, runId: "root-a", content: "Recovered A", status: "complete" }],
      }));
      if (mode === "replaced") {
        expect(replacement?.aborted).toBe(false);
        expect(screen.getByText("Selected B")).toBeInTheDocument();
        expect(screen.queryByText("Recovered A")).not.toBeInTheDocument();
        expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      } else {
        if (mode === "streaming") expect(creation.aborted).toBe(true);
        expect(screen.getByText("Recovered A")).toBeInTheDocument();
        expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
        await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
        expect(mockGetChat).toHaveBeenCalledOnce();
      }
      expect(mockStopChatRun).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

  it.each(["missing run", "older cursor", "same cursor", "before receipt", "early 404", "upstream error"] as const)(
    "recovers a first POST after a stale conversation read (%s)", async (mode) => {
      vi.useFakeTimers();
      const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
      mockStreamChatMessage.mockImplementation(actual.streamChatMessage);
      mockGetChat.mockImplementation(actual.getChat);
      mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
      const createdAt = "2026-06-07T00:00:00Z";
      const user = { id: "pending-user", role: "user" as const, content: "First turn", createdAt, status: "complete" as const };
      const assistant = { id: "assistant-a", role: "assistant" as const, content: "Partial output after admission",
        createdAt, status: "streaming" as const };
      const initial = { ...makeDetail(null), messages: [user], pendingTurn: {
        messageId: user.id, content: user.content, options: composerPayload.options,
      } };
      const run = { runId: "root-a", status: "running", assistantMessageId: assistant.id, nextEventIndex: 8 };
      const latest = { ...makeDetail(run), messages: [user, assistant] };
      const stale = mode === "older cursor" || mode === "same cursor"
        ? { ...makeDetail({ ...run, nextEventIndex: mode === "older cursor" ? 3 : 8 }),
            messages: [user, { ...assistant, content: "Older output" }] }
        : { ...makeDetail(null), messages: [user] };
      const earlyReply = mode === "early 404"
        ? Response.json({ error: "Chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 })
        : mode === "upstream error"
          ? Response.json({ error: "Unavailable", code: "chat_read_unavailable" }, { status: 502 })
          : Response.json(stale);
      const needsRead = mode === "before receipt" || mode === "early 404";
      let stream!: ReadableStreamDefaultController<Uint8Array>;
      const body = new ReadableStream<Uint8Array>({ start(controller) { stream = controller; } });
      let finishRead: (() => void) | undefined;
      const fetch = vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
        if (init?.method === "POST") return Promise.resolve(new Response(body));
        if (input !== "/api/chats/chat-123") throw new Error("Unexpected request: " + input);
        return finishRead ? Promise.resolve(Response.json(latest))
          : new Promise(resolve => { finishRead = () => resolve(earlyReply); });
      });
      try {
        render(<ChatView initial={initial} />);
        await act(async () => vi.advanceTimersByTimeAsync(3_000));
        expect(mockGetChat).toHaveBeenCalledOnce();
        if (!needsRead && mode !== "upstream error") {
          const events = [
            { type: "local_messages", assistant_message: { ...assistant, content: "" }, user_message: user },
            { type: "session_info", session_id: "chat-123", run_id: run.runId },
            { type: "text_delta", content: assistant.content, index: 6 },
            { type: "run_input_queued", run_id: run.runId, index: 7 },
          ];
          await act(async () => {
            stream.enqueue(new TextEncoder().encode(events.map(event => `data: ${JSON.stringify(event)}\n\n`).join("")));
            await vi.advanceTimersByTimeAsync(100);
          });
          expect(screen.getByText(assistant.content)).toBeInTheDocument();
        }
        await act(async () => { stream.close(); });
        expect(mockGetChat).toHaveBeenCalledOnce();
        await act(async () => { finishRead!(); });
        await act(async () => vi.advanceTimersByTimeAsync(8_000));
        expect(mockGetChat).toHaveBeenCalledTimes(needsRead ? 2 : 1);
        expect(mockStreamChatMessage).toHaveBeenCalledOnce();
        if (mode === "upstream error") {
          expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
          return;
        }
        expect(screen.getByText(assistant.content)).toBeInTheDocument();
        expect(screen.queryByText("Older output")).not.toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
        expect(mockStreamExistingChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", run.runId, expect.anything(),
          { assistantMessageId: assistant.id, nextEventIndex: 8, sessionId: "chat-123" });
      } finally {
        fetch.mockRestore();
        vi.useRealTimers();
      }
    },
  );

  it.each([
    { turn: "first", status: "completed", own: true },
    { turn: "follow-up", status: "completed", own: true },
    { turn: "first", status: "completed", own: false },
    { turn: "first", status: "running", own: false },
  ])("correlates a $turn POST without a Run receipt ($status, own=$own)", async ({ turn, status, own }) => {
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamChatMessage.mockImplementation(actual.streamChatMessage);
    mockGetChat.mockImplementation(actual.getChat);
    const user = { id: crypto.randomUUID(), role: "user" as const, content: composerPayload.text,
      createdAt: "2026-06-07T00:00:00Z", status: "complete" as const };
    const initial = makeDetail(null);
    if (turn === "first") {
      initial.messages = [user];
      initial.pendingTurn = { messageId: user.id, content: user.content, options: composerPayload.options };
    }
    let submittedId: string | undefined;
    const answer = "Saved answer from the selected Run";
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async (url, init) => {
      if (init?.method === "POST") {
        const body = JSON.parse(String(init.body));
        submittedId = body.pendingMessageId ?? body.clientMessageId;
        return new Response('data: {"type":"session_bound","session_id":"chat-123"}\n\n');
      }
      if (url !== "/api/chats/chat-123") throw new Error("Unexpected request: " + url);
      const receipt = { runId: "root-a", clientMessageId: own ? submittedId : crypto.randomUUID() };
      const assistant = { ...user, id: "assistant-a", runId: receipt.runId, role: "assistant", content: answer };
      return Response.json({
        ...makeDetail(status === "running" ? { ...receipt, status, assistantMessageId: assistant.id, nextEventIndex: 8 } : null),
        settledRun: status === "completed" ? receipt : undefined,
        messages: [{ ...user, id: "input:root-a:source" }, assistant],
      });
    });
    try {
      render(<ChatView initial={initial} />);
      if (turn === "follow-up") fireEvent.click(screen.getByRole("button", { name: "Submit composer" }));
      await waitFor(() => expect(mockGetChat).toHaveBeenCalledOnce());
      await act(async () => {});
      expect(submittedId).toBeTruthy();
      expect(screen.queryByText(answer) !== null).toBe(own);
      expect(mockStreamChatMessage).toHaveBeenCalledOnce();
      expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
      expect(fetch).toHaveBeenCalledTimes(2);
    } finally { fetch.mockRestore(); }
  });

  it.each(["complete", "disconnect"] as const)("retains displayed output during rebuilt projection replay (%s)", async ending => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamChatMessage.mockImplementation(actual.streamChatMessage);
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    mockGetChat.mockImplementation(actual.getChat);
    const encode = (events: object[]) => new TextEncoder().encode(
      events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(""));
    const runId = "root-a";
    const oldId = "warm-assistant";
    const recoveredId = `inflight:${runId}`;
    const createdAt = "2026-06-07T00:00:00Z";
    const user = { id: "pending-user", role: "user" as const, content: "First turn", createdAt, status: "complete" as const };
    const assistant = { id: oldId, role: "assistant" as const, content: "", createdAt, status: "streaming" as const };
    const initial = { ...makeDetail(null), messages: [user],
      pendingTurn: { messageId: user.id, content: user.content, options: composerPayload.options } };
    const cold = { ...makeDetail({ runId, status: "running", assistantMessageId: recoveredId, nextEventIndex: 0 }),
      messages: [user, { ...assistant, id: recoveredId, reasoning: "" }] };
    let snapshot = cold;
    let post!: ReadableStreamDefaultController<Uint8Array>;
    let replay!: ReadableStreamDefaultController<Uint8Array>;
    const postBody = new ReadableStream<Uint8Array>({ start(controller) { post = controller; } });
    const replayBody = new ReadableStream<Uint8Array>({ start(controller) { replay = controller; } });
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
      if (init?.method === "POST") return Promise.resolve(new Response(postBody));
      const url = new URL(String(input), "http://web.test");
      if (url.pathname === "/api/chats/chat-123") return Promise.resolve(Response.json(snapshot));
      expect(url.pathname).toBe("/api/chats/chat-123/stream");
      if (url.searchParams.get("assistantMessageId") !== recoveredId || url.searchParams.get("last_index") !== "0") {
        return Promise.resolve(Response.json({ error: "Continuation unavailable", code: "stream_continuation_unavailable" }, { status: 409 }));
      }
      return Promise.resolve(new Response(replayBody));
    });
    try {
      render(<ChatView initial={initial} />);
      await act(async () => vi.advanceTimersByTimeAsync(0));
      await act(async () => {
        post.enqueue(encode([
          { type: "local_messages", assistant_message: assistant, user_message: user },
          { type: "session_info", session_id: "chat-123", run_id: runId },
          { type: "text_delta", content: "Previously observed answer", index: 5 },
          { type: "reasoning_delta", content: "Previously observed reasoning", index: 6 },
          { type: "run_input_queued", run_id: runId, index: 7 },
        ]));
        await vi.advanceTimersByTimeAsync(100);
      });
      await act(async () => { post.close(); });
      await act(async () => vi.advanceTimersByTimeAsync(1_000));
      expect(mockStreamExistingChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", runId, expect.anything(),
        { assistantMessageId: recoveredId, nextEventIndex: 0, sessionId: "chat-123" });
      await act(async () => {
        replay.enqueue(encode([{ type: "chat_stream_init", assistant_message_id: recoveredId, session_id: "chat-123",
          state: { runId, assistantRawText: "", assistantText: "", reasoningText: "", lastStatus: "streaming",
            runLifecycle: "running", nextEventIndex: 0 } }]));
        await vi.advanceTimersByTimeAsync(100);
      });
      expect(screen.getByText("Previously observed answer")).toHaveAttribute("data-reasoning", "Previously observed reasoning");
      const prefix = "Previously observed";
      await act(async () => {
        replay.enqueue(encode([{ type: "text_delta", content: prefix, index: 0 }]));
        await vi.advanceTimersByTimeAsync(100);
      });
      expect(screen.getByText("Previously observed answer")).toBeInTheDocument();
      if (ending === "disconnect") {
        snapshot = { ...cold, activeRun: { ...cold.activeRun!, nextEventIndex: 1 },
          messages: [user, { ...assistant, id: recoveredId, content: prefix, reasoning: "" }] };
        await act(async () => { replay.close(); });
        expect(screen.getByText("Previously observed answer")).toHaveAttribute("data-reasoning", "Previously observed reasoning");
        expect(mockGetChat).toHaveBeenCalledTimes(2);
        expect(mockStreamChatMessage).toHaveBeenCalledOnce();
        return;
      }
      await act(async () => {
        replay.enqueue(encode([
          { type: "text_done", full_text: "Replayed final answer", index: 1 },
          { type: "run_finished", owner_generation: 4, run_id: runId, status: "completed", index: 2 },
          { type: "turn_complete", continuation_owner: "server" },
        ]));
        replay.close();
      });
      expect(screen.getByText("Replayed final answer")).toBeInTheDocument();
      expect(screen.queryByText("Previously observed answer")).not.toBeInTheDocument();
      expect(mockGetChat).toHaveBeenCalledOnce();
      expect(mockStreamChatMessage).toHaveBeenCalledOnce();
    } finally {
      fetch.mockRestore();
      vi.useRealTimers();
    }
  });

  it("shares bounded backoff across assistant projections of the same Run", async () => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    mockGetChat.mockImplementation(actual.getChat);
    const warmId = "warm-assistant";
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: warmId, nextEventIndex: 8 });
    const refreshed = makeDetail({ ...initial.activeRun!, assistantMessageId: "inflight:run" });
    let attaches = 0;
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(input => {
      const url = new URL(String(input), "http://web.test");
      if (!url.pathname.endsWith("/stream")) return Promise.resolve(Response.json(refreshed));
      if (++attaches > 12) return Promise.resolve(new Response(new ReadableStream()));
      const events = [
        { type: "chat_stream_init", assistant_message_id: warmId, session_id: "chat-123",
          ...(url.searchParams.get("assistantMessageId") !== warmId ? { projection_reset: true } : {}),
          state: { runId: "run", nextEventIndex: 8, assistantRawText: "", assistantText: "", reasoningText: "",
            lastStatus: "streaming", runLifecycle: "running" } },
        { type: "error", code: "stream_observation_interrupted", message: "Runtime stream unavailable", status: 502 },
      ];
      return Promise.resolve(new Response(events.map(event => `data: ${JSON.stringify(event)}\n\n`).join("")));
    });
    try {
      render(<ChatView initial={initial} />);
      const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
      await advance(0);
      expect(attaches).toBe(1);
      for (const [i, delay] of [1_000, 2_000, 4_000, 8_000].entries()) {
        await advance(delay - 1);
        expect(attaches).toBe(i + 1);
        await advance(1);
        expect(attaches).toBe(i + 2);
      }
      await advance(60_000);
      expect(attaches).toBe(5);
      expect(mockGetChat).toHaveBeenCalledTimes(5);
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
      vi.useRealTimers();
    }
  });

  it.each([502, 504])("backs off after a cold read HTTP %s without reading the conversation again", async status => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    mockGetChat.mockImplementation(actual.getChat);
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: "old", nextEventIndex: 8 });
    initial.messages[0].content = "Visible partial answer";
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(input => {
      const stream = String(input).includes("/stream?");
      return Promise.resolve(Response.json({
        error: stream ? "The run projection could not be recovered." : "Chat details could not be refreshed.",
        phase: "conversation", code: status === 504 ? "chat_read_timeout" : "stream_observation_interrupted",
        http_status: 503, request_id: stream ? "cold-read-503" : "immediate-read-503",
      }, { status }));
    });
    try {
      render(<ChatView initial={initial} />);
      const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
      for (const delay of [0, 1_000, 2_000, 4_000, 8_000, 60_000]) await advance(delay);
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
      expect(screen.getByText("Visible partial answer")).toBeInTheDocument();
      expect(mockGetChat).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
      vi.useRealTimers();
    }
  });

  it("shows a cold Run's saved answer without another conversation GET", async () => {
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: "old-assistant", nextEventIndex: 8 });
    initial.messages[0].content = "Previously visible answer";
    const chat = { ...makeDetail(null), messages: [{ ...initial.messages[0],
      id: "durable-answer", runId: "run", status: "complete" as const, content: "Saved final answer" }] };
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      Response.json({ type: "chat_run_settled", runId: "run", chat }),
    );
    try {
      render(<ChatView initial={initial} />);
      await waitFor(() => expect(screen.getByText("Saved final answer")).toBeInTheDocument());
      expect(screen.queryByText("Previously visible answer")).not.toBeInTheDocument();
      expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      expect(mockGetChat).not.toHaveBeenCalled();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally { fetch.mockRestore(); }
  });

  it.each(["released", "still busy"])("backs off when the stream lease is busy, then %s", async state => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: "old", nextEventIndex: 8 });
    initial.messages[0].content = "Previously observed answer";
    const chat = { ...makeDetail(null), messages: [{ ...initial.messages[0],
      id: "saved", runId: "run", status: "complete" as const, content: "Saved final answer" }] };
    let busy = true;
    const reason = "This message is already being observed by another connection.";
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(() => Promise.resolve(busy
      ? Response.json({ code: "stream_projection_busy", error: reason }, { status: 409 })
      : Response.json({ type: "chat_run_settled", runId: "run", chat })));
    try {
      render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
      const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
      await advance(0);
      expect(fetch).toHaveBeenCalledOnce();
      expect(screen.getByText("Previously observed answer")).toBeInTheDocument();
      busy = state === "still busy";
      for (const [i, delay] of (busy ? [1_000, 2_000, 4_000, 8_000] : [1_000]).entries()) {
        await advance(delay - 1);
        expect(fetch).toHaveBeenCalledTimes(i + 1);
        await advance(1);
        expect(fetch).toHaveBeenCalledTimes(i + 2);
      }
      if (busy) {
        expect(screen.getByRole("alert")).toHaveTextContent(reason);
        expect(screen.getByText("Previously observed answer")).toBeInTheDocument();
      } else {
        expect(screen.getByText("Saved final answer")).toBeInTheDocument();
        expect(mockStreamExistingChatRun.mock.calls[1][3]).toMatchObject({ nextEventIndex: 8 });
      }
      await advance(60_000);
      expect(fetch).toHaveBeenCalledTimes(busy ? 5 : 2);
      expect(mockGetChat).not.toHaveBeenCalled();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
      vi.useRealTimers();
    }
  });

  it.each(["disconnected", "refresh pending", "projection reset"])("reconnects when the browser comes online (%s)", async phase => {
    vi.useFakeTimers();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    mockGetChat.mockImplementation(actual.getChat);
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: "old-assistant", nextEventIndex: 8 });
    const chat = { ...makeDetail(null), messages: [{ ...initial.messages[0],
      id: "durable-answer", runId: "run", status: "complete" as const, content: "Finished while offline" }] };
    const failure = new TypeError("Network disconnected");
    let streamController!: ReadableStreamDefaultController<Uint8Array>;
    const lastStream = new ReadableStream<Uint8Array>({ start(controller) { streamController = controller; } });
    let online = false;
    let attempts = 0, refreshes = 0;
    let rejectLastRefresh!: (reason: Error) => void;
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(input => {
      const isStream = String(input).includes("/stream?");
      if (!isStream) {
        if (++refreshes === 5 && phase === "refresh pending") {
          return new Promise((_resolve, reject) => { rejectLastRefresh = reject; });
        }
        return Promise.reject(failure);
      }
      if (!online) {
        if (++attempts === 5 && phase === "projection reset") return Promise.resolve(new Response(lastStream));
        return Promise.reject(failure);
      }
      return Promise.resolve(Response.json({ type: "chat_run_settled", runId: "run", chat }));
    });
    try {
      render(<ChatView initial={initial} />);
      const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
      for (const delay of [0, 1_000, 2_000, 4_000, 8_000]) await advance(delay);
      if (phase === "disconnected") await advance(86_400_000);
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
      expect(mockGetChat).toHaveBeenCalledTimes(phase === "projection reset" ? 4 : 5);
      online = true;
      act(() => {
        window.dispatchEvent(new Event("online"));
        window.dispatchEvent(new Event("online"));
      });
      if (phase !== "disconnected") {
        await advance(0);
        expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(5);
        if (phase === "refresh pending") {
          rejectLastRefresh(failure);
        } else {
          const frames = [
            { type: "chat_stream_init", assistant_message_id: "inflight:run", session_id: "chat-123",
              projection_reset: true, state: { runId: "run", nextEventIndex: 0, assistantRawText: "",
                assistantText: "", reasoningText: "", lastStatus: "streaming", runLifecycle: "running" } },
            { type: "error", code: "stream_observation_interrupted", status: 502, message: "Previous stream failed" },
          ];
          await act(async () => {
            streamController.enqueue(new TextEncoder().encode(frames.map(frame => `data: ${JSON.stringify(frame)}\n\n`).join("")));
            streamController.close();
          });
        }
      }
      await advance(30_000);
      expect(screen.getByText("Finished while offline")).toBeInTheDocument();
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(6);
      expect(mockGetChat).toHaveBeenCalledTimes(5);
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
      vi.useRealTimers();
    }
  });

  it("accepts a reset from the receiving Web instance and continues on the same connection", async () => {
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const initial = makeDetail({ runId: "run", status: "running", assistantMessageId: "old-assistant", nextEventIndex: 8 });
    initial.messages[0].content = "Previously observed answer";
    const fetch = vi.spyOn(globalThis, "fetch").mockImplementation(input => {
      const url = new URL(String(input), "http://web.test");
      const sameSession = url.searchParams.get("sessionId") === "chat-123";
      const initialization = { type: "chat_stream_init", assistant_message_id: "inflight:run",
        session_id: "chat-123", projection_reset: true, state: { runId: "run", assistantRawText: "",
          assistantText: "", reasoningText: "", lastStatus: "streaming", runLifecycle: "running", nextEventIndex: 0 } };
      return Promise.resolve(sameSession ? new Response([
        initialization,
        { type: "text_delta", content: "Replayed final answer", index: 0 },
        { type: "run_finished", owner_generation: 4, run_id: "run", status: "completed", index: 1 },
        { type: "turn_complete", continuation_owner: "server" },
      ].map(event => `data: ${JSON.stringify(event)}\n\n`).join("")) :
        Response.json({ error: "missing selection", code: WEB_CHAT_NOT_FOUND }, { status: 404 }));
    });
    try {
      render(<ChatView initial={initial} />);
      await waitFor(() => expect(screen.getByText("Replayed final answer")).toBeInTheDocument());
      expect(screen.queryByText("Previously observed answer")).not.toBeInTheDocument();
      expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      expect(mockGetChat).not.toHaveBeenCalled();
      expect(replaceMock).not.toHaveBeenCalled();
    } finally { fetch.mockRestore(); }
  });

  it("admits one observer in StrictMode and none after immediate unmount", async () => {
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    const first = render(<StrictMode><ChatView initial={makeDetail()} /></StrictMode>);
    first.unmount();
    await act(async () => { await Promise.resolve(); });
    expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
    const second = render(<StrictMode><ChatView initial={makeDetail()} /></StrictMode>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
    const signal = mockStreamExistingChatRun.mock.calls[0][2].signal!;
    second.unmount();
    expect(signal.aborted).toBe(true);
    expect(mockStopChatRun).not.toHaveBeenCalled();
  });

  it.each(["message", "root", "session"])("fences stale callbacks, RAF and cleanup after %s replacement", async change => {
    const frames = mockAnimationFrameQueue();
    const first = makeDetail({ ...defaultActiveRun, assistantMessageId: "assistant-a" });
    first.messages = [
      { id: "assistant-a", role: "assistant", content: "Saved A", createdAt: "2026-06-07T00:00:00Z", status: "streaming" },
      { id: "assistant-b", role: "assistant", content: "Saved B", createdAt: "2026-06-07T00:00:01Z", status: "streaming" },
    ];
    const next: ChatDetail = { ...first, session: { ...first.session!, backendSessionId: change === "session" ? "next-session" : "chat-123" },
      activeRun: { runId: change === "root" ? "next-root" : "run-123", status: "running", assistantMessageId: "assistant-b", nextEventIndex: 12 } };
    let finish!: () => void;
    let fail!: (error: Error) => void;
    mockStreamExistingChatRun.mockImplementationOnce(() => new Promise((resolve, reject) => {
      finish = () => resolve(""); fail = reject;
    })).mockImplementation(() => new Promise(() => {}));
    try {
      render(<ChatView initial={first} />);
      await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
      const old = mockStreamExistingChatRun.mock.calls[0][2];
      act(() => old.onText?.("Pending stale A"));
      act(() => replaceSnapshot(next));
      await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2));
      const current = mockStreamExistingChatRun.mock.calls[1][2];
      expect(old.signal?.aborted).toBe(true);
      act(() => {
        old.onRunUpdated?.({ runId: "run-123", status: "running" });
        old.onText?.("Late stale A"); old.onDone?.("Stale terminal");
        frames.flushAll();
      });
      await act(async () => {
        if (change === "message") finish();
        else fail(change === "root" ? new WebApiError(500, "Stale failure", "canonical_persistence_failed") : new Error("stale socket"));
      });
      act(() => replaceSnapshot({
        ...next, activeRun: { ...next.activeRun!, status: "waiting", nextEventIndex: 20 },
      }));
      expect(current.signal?.aborted).toBe(false);
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2);
      expect(screen.getByText("Saved A")).toBeInTheDocument();
      expect(screen.getByText("Saved B")).toBeInTheDocument();
      expect(screen.queryByText(/Stale terminal|Late stale|Pending stale/)).not.toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      expect(mockStopChatRun).not.toHaveBeenCalled();
    } finally { frames.restore(); }
  });

  it("retires the old binding's retry timer when a new message is selected", async () => {
    vi.useFakeTimers();
    try {
      const first = makeDetail();
      mockGetChat.mockResolvedValue(first);
      mockStreamExistingChatRun.mockRejectedValueOnce(new Error("temporary stream failure"))
        .mockImplementation(() => new Promise(() => {}));
      render(<ChatView initial={first} />);
      await act(async () => { await vi.advanceTimersByTimeAsync(0); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      const next = { ...first, activeRun: { ...first.activeRun!, assistantMessageId: "assistant-next", nextEventIndex: 12 },
        messages: [{ id: "assistant-next", role: "assistant" as const, content: "New answer", createdAt: "2026-06-07T00:00:01Z", status: "streaming" as const }] };
      act(() => replaceSnapshot(next));
      await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2);
      expect(mockStreamExistingChatRun.mock.calls[1][3]).toMatchObject({ assistantMessageId: "assistant-next", nextEventIndex: 12 });
    } finally { vi.useRealTimers(); }
  });

  it("registers the live POST with the same owner and retains trailing authoritative text", async () => {
    const user = userEvent.setup();
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamChatMessage.mockImplementation(actual.streamChatMessage);
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    const stream = new ReadableStream<Uint8Array>({ start(value) { controller = value; } });
    const send = (events: object[]) => controller.enqueue(new TextEncoder().encode(events.map(event => `data: ${JSON.stringify(event)}\n\n`).join("")));
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(stream));
    const lifecycleChange = vi.fn();
    const unsubscribe = subscribeChatLifecycleChange(lifecycleChange);
    try {
      const initial = makeDetail(null);
      render(<ChatView initial={{
        ...initial,
        session: { ...initial.session!, backendSessionId: null, persisted: false },
      }} />);
      await user.click(screen.getByRole("button", { name: "Submit composer" }));
      expect(lifecycleChange).not.toHaveBeenCalled();
      await act(async () => send([
        { type: "session_bound", chat_id: "chat-123", session_id: "created-session" },
        { type: "session_bound", chat_id: "chat-123", session_id: "created-session" },
        { type: "session_info", session_id: "created-session", run_id: "created-root" },
        { type: "text_delta", content: "Partial POST answer", index: 8 },
      ]));
      await waitFor(() => expect(screen.getByText("Partial POST answer")).toBeInTheDocument());
      expect(lifecycleChange).toHaveBeenCalledExactlyOnceWith({ action: "create", chatId: "chat-123" });
      expect(mockGetChat).not.toHaveBeenCalled();
      expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      await act(async () => send([{ owner_generation: 4, type: "run_finished", run_id: "created-root", status: "completed", index: 9 },
      { type: "turn_complete", continuation_owner: "server" }]));
      await act(async () => {
        send([{ type: "turn_complete", assistant_text: "Authoritative POST answer", index: 10 }]); controller.close();
      });
      await waitFor(() => expect(screen.getByText("Authoritative POST answer")).toBeInTheDocument());
      expect(mockStreamChatMessage).toHaveBeenCalledOnce();
      expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
    } finally { unsubscribe(); fetch.mockRestore(); }
  });

  it.each([
    { mode: "POST", refresh: true }, { mode: "POST", refresh: false },
    { mode: "GET", refresh: true }, { mode: "GET", refresh: false },
  ])("recovers an interrupted $mode through GET while preserving output (refresh=$refresh)", async ({ mode, refresh }) => {
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamChatMessage.mockImplementation(actual.streamChatMessage);
    mockStreamExistingChatRun.mockImplementation(actual.streamExistingChatRun);
    const user = userEvent.setup();
    const assistant = { id: "assistant-observed", role: "assistant" as const, content: "Partial answer",
      reasoning: "Saved reasoning", status: "streaming" as const, createdAt: "2026-06-07T00:00:00Z" };
    const observed = { ...makeDetail({ ...defaultActiveRun, assistantMessageId: assistant.id, nextEventIndex: 8 }),
      messages: [assistant] };
    if (refresh) mockGetChat.mockResolvedValue(observed);
    else mockGetChat.mockRejectedValue(new Error("refresh unavailable"));
    const encode = (events: object[]) => new TextEncoder().encode(
      events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(""));
    const interrupted = encode([
      ...(mode === "POST" ? [{ type: "local_messages", assistant_message: { ...assistant, content: "", reasoning: "" },
        user_message: { id: "user-observed", role: "user", content: "Start", createdAt: assistant.createdAt } }] : []),
      { type: "session_info", session_id: "chat-123", run_id: "run-123" },
      { type: "text_delta", content: assistant.content },
      { type: "reasoning_delta", content: assistant.reasoning },
      { type: "run_input_queued", run_id: "run-123", index: 7 },
    ]);
    let continuation!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({ start(controller) { continuation = controller; } });
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(new Response(interrupted))
      .mockResolvedValue(new Response(body));
    try {
      render(<ToastProvider><ChatView initial={mode === "POST" ? makeDetail(null) : observed} /></ToastProvider>);
      if (mode === "POST") await user.click(screen.getByRole("button", { name: "Submit composer" }));
      await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(mode === "POST" ? 1 : 2), { timeout: 3_000 });
      expect(screen.getByText(assistant.content)).toHaveAttribute("data-reasoning", assistant.reasoning);
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      expect(screen.queryByText(/could not reach the Astra runtime/)).not.toBeInTheDocument();
      expect(mockStreamExistingChatRun).toHaveBeenLastCalledWith("chat-123", "run-123", expect.anything(),
        { assistantMessageId: assistant.id, nextEventIndex: 8, sessionId: "chat-123" });
      await act(async () => {
        continuation.enqueue(encode([{ type: "text_done", full_text: "Completed answer" },
          { owner_generation: 4, type: "run_finished", run_id: "run-123", status: "completed", index: 8 },
      { type: "turn_complete", continuation_owner: "server" }]));
        continuation.close();
      });
      await waitFor(() => expect(screen.getByText("Completed answer")).toBeInTheDocument());
      expect(mockStreamChatMessage).toHaveBeenCalledTimes(mode === "POST" ? 1 : 0);
      expect(mockStopChatRun).not.toHaveBeenCalled();
    } finally { fetch.mockRestore(); }
  });

  it.each(["chat", "upstream run"])("keeps missing-resource navigation scoped to the %s", async owner => {
    const actual = await vi.importActual<typeof import("@/lib/api/chats")>("@/lib/api/chats");
    mockStreamExistingChatRun.mockImplementationOnce(actual.streamExistingChatRun)
      .mockImplementation(() => new Promise(() => {}));
    const initial = makeDetail();
    initial.messages[0].content = "Saved partial answer";
    mockGetChat.mockResolvedValue(initial);
    const response = owner === "chat"
      ? Response.json({ error: "Chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 })
      : new Response('data: {"type":"error","message":"The run stream was interrupted.","status":502,"code":"stream_observation_interrupted","http_status":404,"error_code":"run_not_found"}\n\n');
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValue(response);
    try {
      render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
      if (owner === "chat") {
        await waitFor(() => expect(replaceMock).toHaveBeenCalledOnce());
        expect(mockGetChat).not.toHaveBeenCalled();
      } else {
        await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2), { timeout: 3_000 });
        expect(replaceMock).not.toHaveBeenCalled();
        expect(screen.getByText("Saved partial answer")).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      }
    } finally { fetch.mockRestore(); }
  });

  it.each([true, false])("refreshes a missing resume binding once (recovered=%s)", async recovered => {
    const user = userEvent.setup();
    const initial: ChatDetail = {
      ...makeDetail({ runId: "run-123", status: "paused", assistantMessageId: "assistant-paused" }),
      messages: [{ id: "assistant-paused", role: "assistant", content: "Saved partial", reasoning: "Saved reasoning",
        createdAt: "2026-06-07T00:00:00.000Z", status: "complete" }],
    };
    mockResumeChatRun.mockResolvedValue({ activeRun: { runId: "run-123", status: "running" } });
    mockGetChat.mockResolvedValue({ ...initial, activeRun: {
      runId: "run-123", status: "running",
      ...(recovered ? { assistantMessageId: "assistant-paused", nextEventIndex: 8 } : {}),
    } });
    mockStreamExistingChatRun.mockImplementation(async (_chat, _run, handlers) => {
      handlers.onText?.("Recovered answer"); handlers.onDone?.("Recovered answer"); return "Recovered answer";
    });
    const { container } = render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
    await user.click(screen.getByRole("button", { name: "Resume" }));
    if (recovered) {
      await waitFor(() => expect(screen.getByText("Recovered answer")).toBeInTheDocument());
      expect(mockStreamExistingChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", "run-123", expect.anything(), {
        assistantMessageId: "assistant-paused", nextEventIndex: 8, sessionId: "chat-123",
      });
    } else {
      await waitFor(() => expect(screen.getByText(/The run resumed, but its stream continuation is unavailable/)).toBeInTheDocument());
      expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
      expect(screen.getByText("Saved partial")).toHaveAttribute("data-reasoning", "Saved reasoning");
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
    }
    expect(mockGetChat).toHaveBeenCalledExactlyOnceWith("chat-123");
    expect(container.querySelectorAll("[data-reasoning]")).toHaveLength(1);
    expect(mockStopChatRun).not.toHaveBeenCalled();
  });

  it.each(["same", "other run", "other session"])("reconciles a terminal snapshot during Resume (%s)", async target => {
    const initial = makeDetail({ runId: "run-123", status: "paused", assistantMessageId: "paused" });
    mockResumeChatRun.mockResolvedValue({ activeRun: { runId: "run-123", status: "running" } });
    const settled = makeDetail(null);
    if (target === "other session") settled.session!.backendSessionId = "other";
    settled.settledRun = { runId: target === "other run" ? "other" : "run-123" };
    settled.messages = [{ id: "answer", role: "assistant", content: "Complete result",
      status: "complete", createdAt: "2026-06-07T00:00:00Z" }];
    mockGetChat.mockResolvedValue(settled);
    render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
    await userEvent.click(screen.getByRole("button", { name: "Resume" }));
    if (target === "same") {
      expect(await screen.findByText("Complete result")).toBeVisible();
      expect(screen.queryByRole("button", { name: "Resume" })).toBeNull();
    } else {
      expect(await screen.findByText(/run changed while restoring/)).toBeVisible();
      expect(screen.queryByText("Complete result")).toBeNull();
    }
    expect(mockStreamExistingChatRun).not.toHaveBeenCalled();
  });

  it("refreshes chat detail when a resumed run cannot reconnect to the stream", async () => {
    const user = userEvent.setup();
    mockResumeChatRun.mockResolvedValue({
      activeRun: {
        runId: "run-123",
        status: "running",
        waitingFor: null,
        assistantMessageId: "assistant-paused",
        nextEventIndex: 8,
      },
    });
    mockStreamExistingChatRun.mockRejectedValue(
      new Error("stream socket closed"),
    );
    mockGetChat.mockResolvedValue({
      ...makeDetail({
        runId: "run-123",
        status: "paused",
        waitingFor: "user_resume",
      }),
      messages: [
        {
          id: "assistant-refreshed",
          role: "assistant",
          content: "Refreshed paused transcript",
          createdAt: "2026-06-07T00:00:00.000Z",
          status: "streaming",
        },
      ],
    });

    render(
      <ToastProvider>
        <ChatView
          initial={{
            ...makeDetail({
              runId: "run-123",
              status: "paused",
              waitingFor: null,
            }),
            messages: [
              {
                id: "assistant-paused",
                role: "assistant",
                content: "Partial paused reply",
                createdAt: "2026-06-07T00:00:00.000Z",
                status: "streaming",
              },
            ],
          }}
        />
      </ToastProvider>,
    );

    await user.click(screen.getByRole("button", { name: "Resume" }));

    await waitFor(() => {
      expect(mockGetChat).toHaveBeenCalledWith("chat-123", expect.any(AbortSignal));
    });
    await waitFor(() => {
      expect(
        screen.getByText("Refreshed paused transcript"),
      ).toBeInTheDocument();
    });
    expect(screen.getByText("Run paused")).toBeInTheDocument();
    expect(mockGetChat).toHaveBeenCalledExactlyOnceWith("chat-123", expect.any(AbortSignal));
    expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
  });

  it.each([
    { point: "reply", replaced: false }, { point: "reply", replaced: "root" },
    { point: "refresh", replaced: false }, { point: "refresh", replaced: "root" },
    { point: "reply", replaced: "session" }, { point: "refresh", replaced: "message" },
  ])("fences Stop $point after binding replacement (replaced=$replaced)", async ({ point, replaced }) => {
    const initial = makeDetail();
    initial.messages[0].content = "Original answer A";
    const next = makeDetail({ runId: replaced === "root" ? "new-root" : "run-123", status: "running",
      assistantMessageId: replaced === "session" ? "assistant-live" : "assistant-b", nextEventIndex: 12 });
    if (replaced === "session") next.session!.backendSessionId = "new-session";
    next.messages[0].content = "Selected answer B";
    let reply!: () => void;
    let refresh!: (value: ChatDetail) => void;
    mockStopChatRun.mockImplementation(() => new Promise((resolve, reject) => {
      reply = () => point === "reply" ? resolve({}) : reject(new Error("Stop rejected"));
    }));
    mockGetChat.mockImplementation(() => new Promise(resolve => { refresh = resolve; }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
    await waitFor(() => expect(mockStreamExistingChatRun).toHaveBeenCalledOnce());
    await userEvent.setup().click(screen.getByRole("button", { name: "Stop run" }));
    expect(mockStopChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", { chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: expect.any(String) });
    if (point === "refresh") {
      await act(async () => reply());
      await waitFor(() => expect(mockGetChat).toHaveBeenCalledOnce());
    }
    if (replaced) act(() => replaceSnapshot(next));
    await act(async () => { if (point === "reply") reply(); else refresh(initial); });
    if (replaced) {
      expect(screen.getByText("Selected answer B")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
      expect(mockStreamExistingChatRun).toHaveBeenLastCalledWith("chat-123", next.activeRun!.runId, expect.anything(),
        { assistantMessageId: next.activeRun!.assistantMessageId, nextEventIndex: 12, sessionId: next.session?.backendSessionId });
    } else if (point === "reply") {
      expect(screen.queryByRole("button", { name: "Stop run" })).not.toBeInTheDocument();
    } else {
      expect(screen.getByText("Original answer A")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
    }
  });

  it("releases a replaced Stop promptly without letting its finalizer unlock the successor", async () => {
    let settleA!: () => void;
    let settleB!: () => void;
    mockStopChatRun.mockImplementationOnce(() => new Promise(resolve => { settleA = () => resolve({}); }))
      .mockImplementationOnce(() => new Promise(resolve => { settleB = () => resolve({}); }));
    mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
    render(<ChatView initial={makeDetail()} />);
    await userEvent.setup().click(screen.getByRole("button", { name: "Stop run" }));
    const next = makeDetail({ ...defaultActiveRun, runId: "new-root", assistantMessageId: "assistant-b" });
    act(() => replaceSnapshot(next));
    expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
    await userEvent.setup().click(screen.getByRole("button", { name: "Stop run" }));
    await act(async () => settleA());
    expect(screen.getByRole("button", { name: "Submit composer" })).toBeDisabled();
    expect(mockStopChatRun).toHaveBeenCalledTimes(2);
    await act(async () => settleB());
    expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
  });

  it("retires Stop effects on unmount before a late pending ACK", async () => {
    vi.useFakeTimers();
    try {
      let settle!: () => void;
      mockStopChatRun.mockImplementation(() => new Promise(resolve => {
        settle = () => resolve({ cancelPending: true, activeRun: { ...defaultActiveRun, status: "cancelling" } });
      }));
      const { unmount } = render(<ChatView initial={makeDetail()} />);
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      unmount();
      await act(async () => settle());
      await act(async () => { await vi.advanceTimersByTimeAsync(20_000); });
      expect(mockGetChat).not.toHaveBeenCalled();
      expect(pushMock).not.toHaveBeenCalled();
      expect(replaceMock).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

  it("keeps Stop reconciliation single-flight and discards a superseded read", async () => {
    vi.useFakeTimers();
    try {
      let settle!: (value: ChatDetail) => void;
      mockGetChat.mockImplementation(() => new Promise(resolve => { settle = resolve; }));
      mockStopChatRun.mockResolvedValue({ cancelPending: true, activeRun: { ...defaultActiveRun, status: "cancelling" } });
      render(<ChatView initial={makeDetail()} />);
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      await act(async () => { await vi.advanceTimersByTimeAsync(500); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      const newer = makeDetail({ ...defaultActiveRun, status: "cancelling", nextEventIndex: 12 });
      newer.messages[0].content = "Newer cancelling output";
      act(() => replaceSnapshot(newer));
      await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      await act(async () => settle(makeDetail()));
      expect(screen.getByText("Newer cancelling output")).toBeInTheDocument();
      await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      expect(mockGetChat).toHaveBeenCalledTimes(2);
      const next = makeDetail({ ...defaultActiveRun, runId: "new-root", assistantMessageId: "assistant-b" });
      next.messages[0].content = "Successor output";
      act(() => replaceSnapshot(next));
      await act(async () => settle(makeDetail()));
      await act(async () => { await vi.advanceTimersByTimeAsync(20_000); });
      expect(mockGetChat).toHaveBeenCalledTimes(2);
      expect(screen.getByText("Successor output")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Stop run" })).toBeEnabled();
    } finally { vi.useRealTimers(); }
  });


  it.each(["ACK", "failure refresh"])("preserves a newer terminal observation across Stop %s", async point => {
    let settle!: () => void;
    let refresh!: (value: ChatDetail) => void;
    mockStopChatRun.mockImplementation(() => new Promise((resolve, reject) => {
      settle = () => point === "ACK" ? resolve({}) : reject(new Error("Stop rejected"));
    }));
    mockGetChat.mockImplementation(() => new Promise(resolve => { refresh = resolve; }));
    render(<ToastProvider><ChatView initial={makeDetail()} /></ToastProvider>);
    await userEvent.setup().click(screen.getByRole("button", { name: "Stop run" }));
    if (point === "failure refresh") await act(async () => settle());
    const terminal = makeDetail(null);
    terminal.messages = [{ id: "assistant-live", role: "assistant", content: "New canonical result",
      createdAt: "2026-06-07T00:00:00Z", status: "complete" }];
    act(() => replaceSnapshot(terminal));
    await act(async () => { if (point === "ACK") settle(); else refresh(makeDetail()); });
    expect(screen.getByText("New canonical result")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Stop run" })).not.toBeInTheDocument();
    expect(screen.queryByText("Stop rejected")).not.toBeInTheDocument();
  });


  it.each([
    { reply: "error", outcome: "running", refreshed: true, reconnect: true },
    { reply: "error", outcome: "running", refreshed: false, reconnect: true },
    ...["accepted", "pending"].flatMap(reply => ["running", "waiting", "blocked", "input-queued", "paused", "terminal"]
      .map(outcome => ({ reply, outcome, refreshed: true, reconnect: outcome !== "paused" && outcome !== "terminal" }))),
  ])("recovers Stop observation (reply=$reply, outcome=$outcome, refresh=$refreshed)", async ({ reply, outcome, refreshed, reconnect }) => {
    vi.useFakeTimers();
    try {
      const initial = makeDetail({ ...defaultActiveRun, nextEventIndex: 8 });
      initial.messages[0].content = "Saved partial output";
      mockStreamExistingChatRun.mockImplementationOnce(() => new Promise(() => {}))
        .mockImplementationOnce((_chat, _run, handlers) => {
          handlers.onText?.("Recovered live output");
          return new Promise(() => {});
        });
      if (reply !== "error") mockStopChatRun.mockResolvedValue({ cancelPending: reply === "pending",
        activeRun: { ...defaultActiveRun, status: "cancelling", nextEventIndex: 8 } });
      else mockStopChatRun.mockRejectedValue(new Error("Stop rejected"));
      if (refreshed) mockGetChat.mockResolvedValue({ ...initial,
        activeRun: outcome === "terminal" ? undefined : { ...initial.activeRun!, status: outcome } });
      else mockGetChat.mockRejectedValue(new Error("Refresh unavailable"));
      render(<ToastProvider><ChatView initial={initial} /></ToastProvider>);
      await act(async () => { await Promise.resolve(); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      expect(mockStreamExistingChatRun.mock.calls[0][2].signal?.aborted).toBe(true);
      if (reply !== "error") await act(async () => { await vi.advanceTimersByTimeAsync(500); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      await act(async () => { await vi.advanceTimersByTimeAsync(2_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(reconnect ? 2 : 1);
      if (reconnect) {
        expect(mockStreamExistingChatRun).toHaveBeenLastCalledWith("chat-123", "run-123", expect.anything(),
          { assistantMessageId: "assistant-live", nextEventIndex: 8, sessionId: "chat-123" });
        await act(async () => { await vi.advanceTimersByTimeAsync(50); });
        expect(screen.getByText("Recovered live output")).toBeInTheDocument();
      } else if (outcome === "paused") {
        expect(screen.getByRole("button", { name: "Resume" })).toBeEnabled();
      } else {
        expect(screen.queryByRole("button", { name: "Stop run" })).not.toBeInTheDocument();
        expect(screen.queryByText("Stopping")).not.toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
      }
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockGetChat).toHaveBeenCalledOnce();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });


  it("recovers only the committed fresh Stop selection and cursor", async () => {
    vi.useFakeTimers();
    try {
      const initial = makeDetail({ ...defaultActiveRun, nextEventIndex: 8 });
      initial.messages[0].content = "Original output";
      const polls: Array<(value: ChatDetail) => void> = [];
      mockGetChat.mockImplementation(() => new Promise(resolve => polls.push(resolve)));
      mockStopChatRun.mockResolvedValue({ cancelPending: true,
        activeRun: { ...initial.activeRun!, status: "cancelling" } });
      mockStreamExistingChatRun.mockImplementationOnce(() => new Promise(() => {}))
        .mockImplementationOnce((_chat, _run, handlers) => {
          handlers.onText?.("Fresh live output");
          return new Promise(() => {});
        });
      render(<ChatView initial={initial} />);
      await act(async () => { await Promise.resolve(); });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      await act(async () => { await vi.advanceTimersByTimeAsync(500); });
      const current = makeDetail({ ...defaultActiveRun, status: "cancelling", nextEventIndex: 12 });
      current.messages[0].content = "Newer partial output";
      act(() => replaceSnapshot(current));
      await act(async () => polls[0](initial));
      expect(screen.getByText("Newer partial output")).toBeInTheDocument();
      await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      expect(mockGetChat).toHaveBeenCalledTimes(2);
      expect(mockStreamExistingChatRun).toHaveBeenCalledOnce();
      await act(async () => polls[1]({ ...current, activeRun: { ...current.activeRun!, status: "running" } }));
      await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      expect(mockStreamExistingChatRun).toHaveBeenLastCalledWith("chat-123", "run-123", expect.anything(),
        { assistantMessageId: "assistant-live", nextEventIndex: 12, sessionId: "chat-123" });
      await act(async () => { await vi.advanceTimersByTimeAsync(50); });
      expect(screen.getByText("Fresh live output")).toBeInTheDocument();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

  it("hands Stop recovery back to ordinary observation exactly once", async () => {
    vi.useFakeTimers();
    try {
      const blocked = makeDetail({ ...defaultActiveRun, status: "blocked", nextEventIndex: 8 });
      mockGetChat.mockResolvedValue(blocked);
      mockStopChatRun.mockResolvedValue({ cancelPending: true,
        activeRun: { ...defaultActiveRun, status: "cancelling", nextEventIndex: 8 } });
      mockStreamExistingChatRun.mockImplementationOnce(() => new Promise(() => {}))
        .mockImplementationOnce(async (_chat, _run, handlers) => {
          handlers.onPaused?.("Blocked output");
          return "Blocked output";
        });
      render(<ChatView initial={makeDetail()} />);
      await act(async () => { await Promise.resolve(); });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      await act(async () => { await vi.advanceTimersByTimeAsync(500); });
      await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2);
      blocked.messages[0].status = "complete";
      blocked.messages[0].content = "Blocked output";
      act(() => replaceSnapshot({ ...blocked }));
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(2);
      expect(mockGetChat).toHaveBeenCalledOnce();
      expect(screen.getByText("Blocked output")).toBeInTheDocument();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

  it.each([
    { assistant: true, terminalAck: true, failFirstRead: false },
    { assistant: false, terminalAck: true, failFirstRead: false },
    { assistant: false, terminalAck: false, failFirstRead: false },
    { assistant: false, terminalAck: false, failFirstRead: true },
  ])("settles Stop without an unnecessary observer (assistant=$assistant, terminal ACK=$terminalAck, read failure=$failFirstRead)", async ({ assistant, terminalAck, failFirstRead }) => {
    vi.useFakeTimers();
    try {
      const initial = makeDetail({ ...defaultActiveRun, assistantMessageId: assistant ? "assistant-live" : undefined });
      initial.messages = [{ id: "unrelated", role: "assistant", content: "Unrelated saved answer",
        createdAt: "2026-06-07T00:00:00Z", status: "complete" }, ...initial.messages];
      mockStreamExistingChatRun.mockImplementation(() => new Promise(() => {}));
      mockStopChatRun.mockResolvedValue({ cancelPending: false,
        activeRun: terminalAck ? undefined : { ...initial.activeRun!, status: "cancelling" } });
      if (failFirstRead) mockGetChat.mockRejectedValueOnce(new Error("Status temporarily unavailable"));
      mockGetChat.mockResolvedValue({ ...initial, activeRun: undefined });
      render(<ChatView initial={initial} />);
      await act(async () => { await Promise.resolve(); });
      await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Stop run" })); });
      await act(async () => { await vi.advanceTimersByTimeAsync(500); });
      if (failFirstRead) {
        expect(mockGetChat).toHaveBeenCalledOnce();
        expect(screen.getByRole("button", { name: "Submit composer" })).toBeDisabled();
        expect(screen.getByText("Stopping")).toBeInTheDocument();
        await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
      }
      expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(mockGetChat).toHaveBeenCalledTimes(terminalAck ? 0 : failFirstRead ? 2 : 1);
      expect(mockStopChatRun).toHaveBeenCalledExactlyOnceWith("chat-123", {
        chatId: "chat-123", sessionId: "chat-123", runId: "run-123", assistantMessageId: assistant ? "assistant-live" : null,
      });
      expect(mockStreamExistingChatRun).toHaveBeenCalledTimes(assistant ? 1 : 0);
      expect(screen.getByText("Unrelated saved answer")).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Submit composer" })).toBeEnabled();
      expect(screen.queryByText("Stopping")).not.toBeInTheDocument();
      expect(mockStreamChatMessage).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

});
