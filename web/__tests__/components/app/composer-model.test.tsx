import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Composer } from "@/components/app/composer";
import { listModels } from "@/lib/api/models";

vi.mock("@/components/app/composer-plus-menu", () => ({
  ComposerEnvironmentChip: () => null,
  ComposerPlusMenu: () => null,
}));

vi.mock("@/components/app/slash-command-panel", () => ({
  SlashCommandPanel: () => null,
}));

vi.mock("@/components/ui/icon-button", () => ({
  IconButton: ({
    label,
    type = "button",
    disabled,
    onClick,
  }: {
    label: string;
    type?: "button" | "submit";
    disabled?: boolean;
    onClick?: () => void;
  }) => (
    <button type={type} aria-label={label} disabled={disabled} onClick={onClick}>
      {label}
    </button>
  ),
}));

vi.mock("@/hooks/use-skill-catalog", () => ({
  useSkillCatalog: () => ({
    items: [{ name: "review" }],
    loading: false,
    error: null,
    loadedAll: true,
    loadAll: vi.fn(),
  }),
}));

vi.mock("@/lib/api/models", () => ({
  listModels: vi.fn(),
}));

const mockListModels = vi.mocked(listModels);

const deepseekModels = [
  {
    id: "deepseek-v4-flash-anthropic",
    name: "deepseek-v4-flash-anthropic",
    subtitle: "anthropic",
    tier: "included" as const,
    accessLabel: "Self-hosted",
    executionPlacement: "server" as const,
  },
  {
    id: "deepseek-v4-pro-official",
    name: "deepseek-v4-pro-official",
    subtitle: "openai",
    tier: "included" as const,
    accessLabel: "Self-hosted",
    executionPlacement: "server" as const,
  },
];

describe("Composer submission and model selection", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    window.localStorage.clear();
  });

  function renderEnabledComposer() {
    mockListModels.mockResolvedValue({
      items: deepseekModels,
      accesses: [],
      defaultOfferingId: "deepseek-v4-flash-anthropic",
      catalogRevision: "sha256:catalog",
      observedAt: "2026-07-20T00:00:00Z",
      source: "astra",
    });
    const onSubmit = vi.fn().mockResolvedValue(undefined);
    render(<Composer onSubmit={onSubmit} />);
    return { editor: screen.getByRole("textbox", { name: /how can i help you today/i }), onSubmit };
  }

  function input(editor: HTMLElement, text: string) {
    editor.textContent = text;
    fireEvent.input(editor);
  }

  it("submits with the catalog default when browser preferences are blocked", async () => {
    const storage = vi.spyOn(window, "localStorage", "get").mockImplementation(() => {
      throw new DOMException("Blocked", "SecurityError");
    });
    try {
      const { editor, onSubmit } = renderEnabledComposer();
      input(editor, "hello");
      const send = screen.getByRole("button", { name: "Send message" });
      await waitFor(() => expect(send).toBeEnabled());
      fireEvent.click(send);
      await waitFor(() => expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({
        text: "hello", options: expect.objectContaining({ model: deepseekModels[0].id }),
      })));
    } finally {
      storage.mockRestore();
    }
  });

  const imeEnterEvents = [
    ["active composition", { isComposing: true, keyCode: 13 }],
    ["IME key code 229", { isComposing: false, keyCode: 229 }],
  ] as const;

  it.each(imeEnterEvents)("keeps chat draft when Enter confirms %s", async (_name, event) => {
    const { editor, onSubmit } = renderEnabledComposer();
    input(editor, "候補");
    await waitFor(() => expect(screen.getByRole("button", { name: "Send message" })).not.toBeDisabled());

    const uncancelled = fireEvent.keyDown(editor, { key: "Enter", ...event });
    expect(onSubmit).not.toHaveBeenCalled();
    expect(editor.textContent).toBe("候補");
    expect(uncancelled).toBe(true);

    input(editor, "候補を確定");
    fireEvent.keyDown(editor, { key: "Enter", isComposing: false, keyCode: 13 });
    await waitFor(() => expect(onSubmit).toHaveBeenCalledOnce());
    expect(onSubmit.mock.calls[0][0].text).toBe("候補を確定");
  });

  it.each(imeEnterEvents)("does not select a slash item when Enter confirms %s", async (_name, event) => {
    const { editor, onSubmit } = renderEnabledComposer();
    await waitFor(() => expect(mockListModels).toHaveBeenCalled());
    editor.textContent = "/rev";
    const range = document.createRange();
    range.setStart(editor.firstChild!, 4);
    range.collapse(true);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
    fireEvent.input(editor);

    const uncancelled = fireEvent.keyDown(editor, { key: "Enter", ...event });
    expect(editor.querySelector('[data-composer-skill-token="true"]')).toBeNull();
    expect(editor.textContent).toBe("/rev");
    expect(uncancelled).toBe(true);
    expect(onSubmit).not.toHaveBeenCalled();

    expect(fireEvent.keyDown(editor, { key: "Enter", keyCode: 13 })).toBe(false);
    expect(editor.querySelectorAll('[data-skill-name="review"]')).toHaveLength(1);
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("keeps Shift+Enter available for a newline in ordinary chat", async () => {
    const { editor, onSubmit } = renderEnabledComposer();
    input(editor, "First line");
    await waitFor(() => expect(screen.getByRole("button", { name: "Send message" })).not.toBeDisabled());

    expect(fireEvent.keyDown(editor, { key: "Enter", shiftKey: true })).toBe(true);
    expect(editor.textContent).toBe("First line");
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("blocks submit for an unavailable persisted model until a canonical model is selected", async () => {
    window.localStorage.setItem("astra.composer.model", "deepseek-v4-pro");
    mockListModels.mockResolvedValue({
      items: deepseekModels,
      accesses: [],
      defaultOfferingId: "deepseek-v4-flash-anthropic",
      catalogRevision: "sha256:catalog",
      observedAt: "2026-07-20T00:00:00Z",
      source: "astra",
    });
    const onSubmit = vi.fn().mockResolvedValue(undefined);

    render(<Composer onSubmit={onSubmit} />);

    const editor = screen.getByRole("textbox", {
      name: /how can i help you today/i,
    });
    editor.textContent = "hello";
    fireEvent.input(editor);

    const send = screen.getByRole("button", { name: "Send message" });
    await waitFor(() =>
      expect(
        screen.getByRole("button", { name: /unavailable model/i }),
      ).toHaveAttribute("title", "deepseek-v4-pro"),
    );
    expect(send).toBeDisabled();

    fireEvent.click(send);
    fireEvent.keyDown(editor, { key: "Enter", code: "Enter" });
    expect(onSubmit).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: /unavailable model/i }));
    fireEvent.click(
      await screen.findByRole("button", {
        name: /deepseek-v4-pro-official/i,
      }),
    );

    await waitFor(() => expect(send).not.toBeDisabled());
    fireEvent.click(send);

    await waitFor(() => expect(onSubmit).toHaveBeenCalledTimes(1));
    expect(onSubmit).toHaveBeenCalledWith({
      text: "hello",
      attachments: [],
      options: {
        webSearch: false,
        thinking: true,
        model: "deepseek-v4-pro-official",
        activeSkills: [],
        activeTools: [],
      },
    });
  });

  it.each(["form", "enter"])("restores an unconfirmed draft and skill tokens for explicit retry (%s)", async trigger => {
    mockListModels.mockResolvedValue({ items: deepseekModels, accesses: [],
      defaultOfferingId: "deepseek-v4-flash-anthropic", catalogRevision: "sha256:catalog",
      observedAt: "2026-07-20T00:00:00Z", source: "astra" });
    const onSubmit = vi.fn().mockRejectedValueOnce(new Error("queue conflict")).mockResolvedValue(undefined);
    render(<Composer onSubmit={onSubmit} />);
    const editor = screen.getByRole("textbox", { name: /how can i help you today/i });
    editor.innerHTML = '<span data-composer-skill-token="true" data-skill-name="review" contenteditable="false">/review</span> Keep this draft';
    const html = editor.innerHTML;
    fireEvent.input(editor);
    const send = screen.getByRole("button", { name: "Send message" });
    await waitFor(() => expect(send).not.toBeDisabled());
    if (trigger === "form") fireEvent.submit(editor.closest("form")!);
    else fireEvent.keyDown(editor, { key: "Enter", code: "Enter" });
    await waitFor(() => expect(onSubmit).toHaveBeenCalledOnce());
    await waitFor(() => expect(editor.innerHTML).toBe(html));
    expect(onSubmit.mock.calls[0][0]).toEqual(expect.objectContaining({
      text: "/review Keep this draft", options: expect.objectContaining({ activeSkills: ["review"] }),
    }));
    expect(send).not.toBeDisabled();
    fireEvent.click(send);
    await waitFor(() => expect(onSubmit).toHaveBeenCalledTimes(2));
    expect(onSubmit.mock.calls[1]).toEqual(onSubmit.mock.calls[0]);
    await waitFor(() => expect(editor.textContent).toBe(""));
  });

  async function selectDraftWithSkill(maxLength?: number) {
    mockListModels.mockResolvedValue({ items: deepseekModels, accesses: [],
      defaultOfferingId: deepseekModels[0].id, catalogRevision: "sha256:catalog",
      observedAt: "2026-07-20T00:00:00Z", source: "astra" });
    const onSubmit = vi.fn().mockResolvedValue(undefined);
    const { rerender } = render(<Composer onSubmit={onSubmit} maxLength={maxLength} />);
    const editor = screen.getByRole("textbox");
    editor.innerHTML = '<span data-composer-skill-token="true" data-skill-name="review" contenteditable="false">/review</span> Keep this draft';
    fireEvent.input(editor);
    const send = screen.getByRole("button", { name: "Send message" });
    await waitFor(() => expect(send).toBeEnabled());
    window.getSelection()!.selectAllChildren(editor);
    return { editor, send, onSubmit, rerender };
  }

  it("protects both the text and skill tokens while the draft is read-only", async () => {
    const { editor, send, onSubmit, rerender } = await selectDraftWithSkill();
    rerender(<Composer onSubmit={onSubmit} disabled />);
    expect(editor).toHaveAttribute("aria-readonly", "true");
    fireEvent.mouseDown(screen.getByText("/review"));
    fireEvent.paste(editor, { clipboardData: { getData: () => "replacement" } });
    fireEvent.keyDown(editor, { key: "Enter" });
    expect(onSubmit).not.toHaveBeenCalled();

    rerender(<Composer onSubmit={onSubmit} />);
    fireEvent.click(send);
    await waitFor(() => expect(onSubmit).toHaveBeenCalledOnce());
    expect(onSubmit.mock.calls[0][0]).toMatchObject({
      text: "/review Keep this draft", options: { activeSkills: ["review"] },
    });
  });

  it("preserves the selected draft and skills when pasting a clipboard image", async () => {
    const { editor, send, onSubmit } = await selectDraftWithSkill();
    const html = editor.innerHTML;
    const uncancelled = fireEvent.paste(editor, {
      clipboardData: { types: ["Files"], getData: () => "" },
    });

    expect(uncancelled).toBe(false);
    expect(editor.innerHTML).toBe(html);
    expect(window.getSelection()!.toString()).toBe("/review Keep this draft");
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.click(send);
    await waitFor(() => expect(onSubmit).toHaveBeenCalledOnce());
    expect(onSubmit.mock.calls[0][0]).toMatchObject({
      text: "/review Keep this draft", options: { activeSkills: ["review"] },
    });
  });

  it.each(["New draft", "  "])("still replaces the selection with plain text %j", async text => {
    const { editor } = await selectDraftWithSkill();
    fireEvent.paste(editor, {
      clipboardData: { getData: (type: string) => type === "text/plain" ? text : "" },
    });
    expect(editor.textContent).toBe(text);
  });

  it.each([
    ["surrogate pair", "a😀b", 2, "a"],
    ["combining mark", "ae\u0301b", 2, "a"],
    ["joined emoji", "a👩‍💻b", 3, "a"],
    ["emoji ending at the limit", "a😀b", 3, "a😀"],
  ] as const)("pastes and submits only whole characters at the limit for a %s", async (_, text, limit, expected) => {
    const { editor, send, onSubmit } = await selectDraftWithSkill(limit);
    fireEvent.paste(editor, { clipboardData: { getData: () => text } });
    expect(editor.textContent).toBe(expected);
    fireEvent.click(send);
    await waitFor(() => expect(onSubmit).toHaveBeenCalledOnce());
    expect(onSubmit.mock.calls[0][0]).toMatchObject({ text: expected, options: { activeSkills: [] } });
  });

  it("keeps the selected draft and skill when the first pasted character cannot fit", async () => {
    const { editor } = await selectDraftWithSkill(1);
    const html = editor.innerHTML;
    fireEvent.paste(editor, { clipboardData: { getData: () => "😀" } });
    expect(editor.innerHTML).toBe(html);
    expect(window.getSelection()!.toString()).toBe("/review Keep this draft");
  });
});
