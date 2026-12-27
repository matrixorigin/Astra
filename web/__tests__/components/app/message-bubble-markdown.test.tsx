import { fireEvent, render, screen } from "@testing-library/react";
import { MessageBubble } from "@/components/app/message-bubble";
import { ToastProvider } from "@/components/ui/toast";

function renderAnswer(content: string) {
  return render(
    <MessageBubble
      message={{
        id: "assistant-1",
        role: "assistant",
        content,
        createdAt: "2026-10-25",
        status: "complete",
      }}
    />,
    { wrapper: ToastProvider },
  ).container;
}

describe("MessageBubble assistant Markdown", () => {
  it("reports a failed code copy, clears the previous success and allows retry", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    try {
      renderAnswer("~~~js\nconst answer = 42;\n~~~");
      const button = screen.getByRole("button", { name: "Copy code" });
      fireEvent.click(button);
      await screen.findByRole("button", { name: "Code copied" });

      writeText.mockRejectedValueOnce(new Error("Write failed"));
      fireEvent.click(button);
      expect(await screen.findByRole("alert")).toHaveTextContent("Unable to copy this code.");
      expect(button).toHaveAccessibleName("Copy code");

      fireEvent.click(button);
      await screen.findByRole("button", { name: "Code copied" });
      expect(writeText).toHaveBeenCalledTimes(3);
      expect(writeText).toHaveBeenLastCalledWith("const answer = 42;");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("renders an indented code block at the start of an answer", () => {
    const view = renderAnswer('    print("ok")');
    expect(view.querySelector("pre code")?.textContent).toBe('print("ok")\n');
  });

  it("distinguishes two trailing spaces from a soft line wrap", () => {
    const view = renderAnswer("First  \nSecond\nThird");
    expect(view.querySelectorAll("p br")).toHaveLength(1);
    expect(view.querySelector("p br")?.previousSibling?.textContent).toBe("First");
  });

  it("keeps consecutive blank lines inside fenced code", () => {
    const view = renderAnswer("```text\nfirst\n\n\nlast\n```");
    expect(view.querySelector("pre code")?.textContent).toBe("first\n\n\nlast\n");
  });

  it("still hides an unfinished tool call", () => {
    const view = renderAnswer("Done.\n\n<||DSML||tool_calls>internal");
    expect(view.querySelector("p")?.textContent).toBe("Done.");
    expect(view).not.toHaveTextContent("internal");
  });
});
