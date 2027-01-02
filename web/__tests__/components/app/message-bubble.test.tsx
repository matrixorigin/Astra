import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { renderToString } from "react-dom/server";
import { MessageBubble } from "@/components/app/message-bubble";
import { artifactFromRuntime } from "@/lib/api/stream-artifacts";
import type { ChatMessage } from "@/lib/api/types";

vi.mock("react-markdown", () => ({
  __esModule: true,
  default: ({ children }: { children: string }) => <div>{children}</div>,
}));
vi.mock("rehype-highlight", () => ({
  __esModule: true,
  default: vi.fn(),
}));
vi.mock("rehype-katex", () => ({
  __esModule: true,
  default: vi.fn(),
}));
vi.mock("remark-gfm", () => ({
  __esModule: true,
  default: vi.fn(),
}));
vi.mock("remark-math", () => ({
  __esModule: true,
  default: vi.fn(),
}));

function assistantMessage(overrides: Partial<ChatMessage> = {}): ChatMessage {
  return {
    id: "assistant-1",
    role: "assistant",
    content: "",
    createdAt: new Date().toISOString(),
    status: "streaming",
    reasoning: "",
    reasoningStatus: "streaming",
    ...overrides,
  };
}

describe("MessageBubble", () => {
  it.each([
    "Explain <think>this example</think> literally.",
    "What follows <thinking> in this log?",
    "Does this end with </think>?",
    "<||DSML||tool_calls>example</||DSML||tool_calls>",
    "first line  \n\n\n    last line",
  ])("preserves literal user input %j", (content) => {
    render(
      <MessageBubble
        message={{ id: "user", role: "user", content, createdAt: "2026-10-25" }}
      />,
    );

    expect(screen.getByRole("article").textContent).toBe(content);
  });

  it("still separates assistant reasoning from the copyable answer", async () => {
    render(
      <MessageBubble
        message={assistantMessage({
          status: "complete",
          content: "<think>working</think>Answer.",
        })}
      />,
    );

    expect(screen.getByRole("button", { name: /^Thought/ })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Copy response" }));
    await waitFor(() => {
      expect(navigator.clipboard.writeText).toHaveBeenCalledWith("Answer.");
    });
  });

  it("displays image-only user messages without adding placeholder text", () => {
    render(<MessageBubble message={{ id: "user", role: "user", content: "", imageCount: 2, createdAt: "2026-10-25", status: "complete" }} />);
    expect(screen.getByText("2 images")).toBeInTheDocument();
  });

  it.each([true, null, false])("renders Context-saving evidence independently of the answer (%s)", observation => {
    render(<MessageBubble message={assistantMessage({ content: "partial answer", status: "complete", contextNotSaved: observation })} />);
    expect(screen.getByText("partial answer")).toBeInTheDocument();
    if (observation === false) expect(screen.queryByText(/context.*not saved|Context saving could not/)).not.toBeInTheDocument();
    else expect(screen.getByText(observation ? /context was not saved/ : /Context saving could not be confirmed/)).toBeInTheDocument();
  });

  beforeEach(() => {
    HTMLElement.prototype.scrollTo = vi.fn();
    HTMLElement.prototype.scrollBy = vi.fn();
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: {
        writeText: vi.fn().mockResolvedValue(undefined),
      },
    });
  });

  it("shows thinking immediately while the first reasoning chunk is pending", () => {
    render(<MessageBubble message={assistantMessage()} />);

    expect(screen.getByText(/^Thinking/)).toBeInTheDocument();
    expect(
      screen.queryByRole("status", { name: "Astra is responding" }),
    ).not.toBeInTheDocument();
    expect(screen.queryByText("Working")).not.toBeInTheDocument();
    expect(screen.queryByText("Preparing response...")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /^Thinking/ })).toHaveAttribute(
      "aria-expanded",
      "false",
    );
  });

  it("does not render settled empty assistant messages", () => {
    const { container } = render(
      <MessageBubble
        message={assistantMessage({
          status: "complete",
          reasoningStatus: undefined,
        })}
      />,
    );

    expect(container).toBeEmptyDOMElement();
  });

  it("groups search and fetch into one Web capability on user messages", () => {
    render(
      <MessageBubble
        message={{
          id: "user-1",
          role: "user",
          content: "Find the latest release notes.",
          activeTools: ["web_search", "web_fetch", "github"],
          createdAt: new Date().toISOString(),
          status: "complete",
        }}
      />,
    );

    expect(screen.getAllByText("Web access")).toHaveLength(1);
    expect(screen.getByText("GitHub")).toBeInTheDocument();
    expect(screen.queryByText("web search")).not.toBeInTheDocument();
    expect(screen.queryByText("web fetch")).not.toBeInTheDocument();
  });

  it("shows the reasoning panel once reasoning content is available", async () => {
    render(
      <MessageBubble
        message={assistantMessage({
          reasoning: "Checking the execution boundary.",
        })}
      />,
    );

    await waitFor(() => {
      expect(screen.getByText(/^Thinking \d+s$/)).toBeInTheDocument();
    });
    expect(
      screen.getAllByText("Checking the execution boundary.").length,
    ).toBeGreaterThan(0);
  });

  it.each([
    ["🚀", 52, ""],
    ["e\u0301", 52, ""],
    ["👩‍💻", 52, ""],
    ["🚀", 51, "🚀"],
  ] as const)(
    "shortens the reasoning preview at a complete character (%s after %i units)",
    (character, length, retained) => {
      const prefix = "a".repeat(length);
      const reasoning = `${prefix}${character} more text`;
      render(
        <MessageBubble
          message={assistantMessage({
            status: "complete",
            reasoningStatus: "complete",
            reasoning,
            content: "Answer.",
          })}
        />,
      );

      const toggle = screen.getByRole("button", { name: /^Thought/ });
      expect(toggle).toHaveTextContent(`${prefix}${retained}...`);
      fireEvent.click(toggle);
      expect(screen.getByTestId("reasoning-scroll-container")).toHaveTextContent(
        reasoning,
      );
    },
  );

  it("expands completed reasoning without offering to copy an empty answer", () => {
    render(
      <MessageBubble
        message={assistantMessage({
          reasoning: "Checking the execution boundary.",
          content: "  ",
          reasoningStatus: "complete",
          status: "complete",
          createdAt: "2026-06-11T00:00:00.000Z",
          completedAt: "2026-06-11T00:00:12.000Z",
        })}
      />,
    );

    const toggle = screen.getByRole("button", {
      name: /Thought 12s/,
    });
    expect(toggle).toHaveAttribute("aria-expanded", "false");

    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(screen.queryByText("Done")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Copy response" })).toBeNull();
  });

  it("copies completed assistant text and does not expose unwired actions", async () => {
    render(
      <MessageBubble
        message={assistantMessage({
          content: "Final answer.",
          reasoningStatus: undefined,
          status: "complete",
        })}
      />,
    );

    expect(
      screen.queryByRole("button", { name: "Regenerate response" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Good response" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Bad response" }),
    ).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Copy response" }));

    await waitFor(() => {
      expect(navigator.clipboard.writeText).toHaveBeenCalledWith(
        "Final answer.",
      );
    });
    expect(
      await screen.findByRole("button", { name: "Response copied" }),
    ).toBeInTheDocument();
  });

  it("keeps thinking copy while the assistant message is still streaming", async () => {
    render(
      <MessageBubble
        message={assistantMessage({
          reasoning: "Finished one internal reasoning segment.",
          reasoningStatus: "complete",
          status: "streaming",
        })}
      />,
    );

    await waitFor(() => {
      expect(screen.getByText(/^Thinking \d+s$/)).toBeInTheDocument();
    });
    expect(screen.queryByText(/^Thought/)).not.toBeInTheDocument();
  });

  it("does not flash Thought during a transient reasoning completion", async () => {
    vi.useFakeTimers();
    try {
      const { rerender } = render(
        <MessageBubble
          message={assistantMessage({
            reasoning: "Finished one internal reasoning segment.",
            reasoningStatus: "streaming",
            status: "streaming",
          })}
        />,
      );

      expect(screen.getByText(/^Thinking/)).toBeInTheDocument();

      rerender(
        <MessageBubble
          message={assistantMessage({
            reasoning: "Finished one internal reasoning segment.",
            reasoningStatus: "complete",
            status: "complete",
            completedAt: null,
          })}
        />,
      );

      expect(screen.getByText(/^Thinking/)).toBeInTheDocument();
      expect(screen.queryByText(/^Thought/)).not.toBeInTheDocument();

      act(() => {
        vi.advanceTimersByTime(899);
      });
      expect(screen.getByText(/^Thinking/)).toBeInTheDocument();

      act(() => {
        vi.advanceTimersByTime(1);
      });
      expect(screen.getByText(/^Thought/)).toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not force-scroll reasoning after manual scrollback", async () => {
    const scrollTo = vi.fn();
    const { rerender } = render(
      <MessageBubble
        message={assistantMessage({
          reasoning: "First reasoning line.\n\nSecond reasoning line.",
          reasoningStatus: "streaming",
          status: "streaming",
        })}
      />,
    );

    const scroller = screen.getByTestId("reasoning-scroll-container");
    Object.defineProperties(scroller, {
      scrollHeight: { configurable: true, value: 1000 },
      scrollTop: { configurable: true, value: 300 },
      clientHeight: { configurable: true, value: 240 },
      scrollTo: { configurable: true, value: scrollTo },
    });
    fireEvent.wheel(scroller, { deltaY: -120 });
    scrollTo.mockClear();

    rerender(
      <MessageBubble
        message={assistantMessage({
          reasoning:
            "First reasoning line.\n\nSecond reasoning line.\n\nNew reasoning line.",
          reasoningStatus: "streaming",
          status: "streaming",
        })}
      />,
    );

    expect(screen.getByText("New reasoning line.")).toBeInTheDocument();
    expect(scrollTo).not.toHaveBeenCalled();
  });

  it("forwards streaming reasoning wheel gestures to the chat scroller", () => {
    const scrollBy = vi.fn();
    const { container } = render(
      <div data-chat-scroll-container="true">
        <MessageBubble
          message={assistantMessage({
            reasoning: "Streaming reasoning line.",
            reasoningStatus: "streaming",
            status: "streaming",
          })}
        />
      </div>,
    );
    const chatScroller = container.querySelector(
      '[data-chat-scroll-container="true"]',
    ) as HTMLElement;
    Object.defineProperty(chatScroller, "scrollBy", {
      configurable: true,
      value: scrollBy,
    });

    fireEvent.wheel(screen.getByTestId("reasoning-scroll-container"), {
      deltaY: 120,
    });

    expect(scrollBy).toHaveBeenCalledWith({
      top: 120,
      left: 0,
      behavior: "auto",
    });
  });

  it("does not render live elapsed time into streaming reasoning SSR markup", () => {
    const html = renderToString(
      <MessageBubble
        message={assistantMessage({
          reasoning: "Checking the execution boundary.",
          createdAt: "2026-06-11T00:00:00.000Z",
        })}
      />,
    );

    expect(html).toContain("Thinking");
    expect(html).not.toMatch(/Thinking \d+s/);
  });

  it.each([
    ["utf-8", "empty.txt", "text/plain"],
    ["base64", "empty.bin", "application/octet-stream"],
  ])("downloads an empty %s file published by the runtime", (encoding, filename, contentType) => {
    const artifact = artifactFromRuntime({
      artifact_id: "empty",
      artifact_kind: "file",
      source: "publish_artifact",
      metadata: { normalize_version: "artifact_file_v1", download_filename: filename },
      content: { encoding, data: "", byte_size: 0, content_type: contentType, filename },
    });
    if (!artifact) throw new Error("Missing published artifact");

    const createObjectURL = vi.fn(() => "blob:empty");
    const revokeObjectURL = vi.fn();
    vi.stubGlobal("URL", class extends URL {
      static createObjectURL = createObjectURL;
      static revokeObjectURL = revokeObjectURL;
    });
    const click = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    try {
      render(
        <MessageBubble message={assistantMessage({ status: "complete", artifacts: [artifact] })} />,
      );
      const button = screen.getByRole("button", { name: "Download" });
      expect(button).toBeEnabled();
      expect(screen.queryByRole("button", { name: "Copy response" })).toBeNull();
      fireEvent.click(button);
      expect(createObjectURL).toHaveBeenCalledWith(expect.objectContaining({ size: 0 }));
      expect(click.mock.instances[0]).toMatchObject({ download: filename, href: "blob:empty" });
      expect(revokeObjectURL).toHaveBeenCalledWith("blob:empty");
      expect(screen.getByText(`${contentType} · 0 B`)).toBeInTheDocument();
    } finally {
      click.mockRestore();
      vi.unstubAllGlobals();
    }
  });

  it.each([
    { sizeBytes: 0, content: { encoding: "utf-8" } },
    { sizeBytes: 5, content: { encoding: "base64", data: "" } },
    { content: { encoding: "utf-8", data: "" } },
  ])("keeps Download disabled for incomplete file data %j", (fields) => {
    render(
      <MessageBubble message={assistantMessage({
        status: "complete",
        artifacts: [{ id: "missing", kind: "file", ...fields }],
      })} />,
    );
    expect(screen.getByRole("button", { name: "Download" })).toBeDisabled();
  });

  it.each([
    {},
    { sizeBytes: 0, content: { encoding: "utf-8", data: "" } },
  ])("downloads a projected tool artifact from its safe URL %j", (fields) => {
    let clickedHref = "";
    const click = vi
      .spyOn(HTMLAnchorElement.prototype, "click")
      .mockImplementation(function captureHref(this: HTMLAnchorElement) {
        clickedHref = this.href;
      });
    try {
      render(
        <MessageBubble
          message={assistantMessage({
            status: "complete",
            reasoningStatus: undefined,
            artifacts: [
              {
                id: "artifact-1",
                kind: "file",
                filename: "report.pdf",
                downloadUrl: "/api/files/file-1",
                ...fields,
              },
            ],
          })}
        />,
      );

      fireEvent.click(screen.getByRole("button", { name: "Download" }));

      expect(clickedHref).toBe("http://localhost:3000/api/files/file-1");
    } finally {
      click.mockRestore();
    }
  });
});
