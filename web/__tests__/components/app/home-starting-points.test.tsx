import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HomeScreen } from "@/components/app/home-screen";
import { createChat } from "@/lib/api/chats";

vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn() }),
}));

vi.mock("@/lib/api/models", () => ({
  listModels: async () => ({
    items: [{ id: "model", name: "Test model" }],
    defaultOfferingId: "model",
    accesses: [],
  }),
}));

vi.mock("@/lib/api/chats", () => ({
  createChat: vi.fn(),
  getEdgeStatus: async () => ({ edges: [] }),
  getRuntimeCapabilities: async () => ({
    tools: ["web_search", "web_fetch"].map((name) => ({
      name,
      providers: [{ provider_id: "server", kind: "server", status: "ready" }],
    })),
  }),
}));

async function openHome() {
  render(<HomeScreen />);
  await screen.findByText("Test model");
  return {
    editor: screen.getByRole("textbox"),
    review: screen.getByRole("button", { name: /Multi-agent review/ }),
    task: screen.getByRole("button", { name: /Durable task work/ }),
    send: screen.getByRole("button", { name: "Send message" }),
  };
}

describe("Home starting points", () => {
  beforeEach(() => {
    window.localStorage.clear();
    vi.mocked(createChat).mockReset().mockResolvedValue({ chatId: "c", messageId: "m" });
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("keeps the draft and its submitted skills when replacement is declined", async () => {
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    const { editor, review, send } = await openHome();
    editor.innerHTML = '<span data-composer-skill-token="true" data-skill-name="review">/review</span> my draft';
    fireEvent.input(editor);
    fireEvent.click(review);
    expect(screen.getByRole("textbox")).toHaveTextContent("/review my draft");
    expect(confirm).toHaveBeenCalledOnce();
    await act(async () => { fireEvent.click(send); });
    expect(createChat).toHaveBeenCalledWith(expect.objectContaining({
      message: "/review my draft",
      options: expect.objectContaining({ activeSkills: ["review"] }),
    }));
  });

  it("switches untouched prompts, protects edits and can refill the same cleared prompt", async () => {
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(true);
    const { editor, review, task } = await openHome();
    fireEvent.click(review);
    fireEvent.click(task);
    expect(screen.getByRole("textbox")).toHaveTextContent("Turn this goal");
    expect(confirm).not.toHaveBeenCalled();
    editor.append("Author's edits");
    fireEvent.input(editor);
    fireEvent.click(review);
    expect(confirm).toHaveBeenCalledOnce();
    expect(editor).toHaveTextContent("Review the current workspace");
    editor.replaceChildren();
    fireEvent.input(editor);
    fireEvent.click(review);
    expect(editor).toHaveTextContent("Review the current workspace");
    expect(confirm).toHaveBeenCalledOnce();
  });

  it("retains web access selected before choosing a starting point", async () => {
    const user = userEvent.setup();
    const { task } = await openHome();
    await user.click(screen.getByRole("button", { name: "Open add menu" }));
    await user.click(screen.getByRole("button", { name: /Web access/ }));
    await user.keyboard("{Escape}");
    await user.click(task);
    const send = screen.getByRole("button", { name: "Send message" });
    await waitFor(() => expect(send).toBeEnabled());
    await user.click(send);
    expect(createChat).toHaveBeenCalledWith(expect.objectContaining({
      options: expect.objectContaining({ webSearch: true, activeTools: ["web_search", "web_fetch"] }),
    }));
  });

  it("keeps the original draft recoverable while chat creation is pending", async () => {
    const pending = Promise.withResolvers<Awaited<ReturnType<typeof createChat>>>();
    vi.mocked(createChat).mockReturnValueOnce(pending.promise);
    const { editor, task, send } = await openHome();
    editor.textContent = "Retry this draft";
    fireEvent.input(editor);
    fireEvent.click(send);
    expect(createChat).toHaveBeenCalledOnce();
    expect(task).toBeDisabled();
    fireEvent.click(task);
    await act(async () => pending.reject(new Error("Offline")));
    expect(screen.getByRole("textbox")).toHaveTextContent("Retry this draft");
    expect(send).toBeEnabled();
    expect(task).toBeEnabled();
  });
});
