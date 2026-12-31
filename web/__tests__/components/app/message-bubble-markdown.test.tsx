import { act, fireEvent, render, screen } from "@testing-library/react";
import { MessageBubble } from "@/components/app/message-bubble";
import { ToastProvider } from "@/components/ui/toast";

function answer(content: string) {
  return (
    <MessageBubble
      message={{
        id: "assistant-1",
        role: "assistant",
        content,
        createdAt: "2026-10-25",
        status: "complete",
      }}
    />
  );
}

function renderAnswer(content: string) {
  return render(answer(content), { wrapper: ToastProvider }).container;
}

describe("MessageBubble assistant Markdown", () => {
  it("clears response copy feedback on failure and ignores superseded writes", async () => {
    const pending = Promise.withResolvers<void>();
    const writeText = vi.fn()
      .mockResolvedValueOnce(undefined)
      .mockReturnValueOnce(pending.promise)
      .mockRejectedValueOnce(new Error("Write failed"))
      .mockResolvedValueOnce(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    vi.useFakeTimers();
    try {
      const view = render(answer("Full answer"), { wrapper: ToastProvider });
      const button = screen.getByRole("button", { name: "Copy response" });
      await act(async () => { fireEvent.click(button); });
      expect(button).toHaveAccessibleName("Response copied");

      fireEvent.click(button);
      await act(async () => { fireEvent.click(button); });
      expect(screen.getByText("Unable to copy this response.")).toBeInTheDocument();
      expect(button).toHaveAccessibleName("Copy response");
      await act(async () => pending.resolve());
      expect(button).toHaveAccessibleName("Copy response");
      expect(screen.queryByText("Copied response.")).toBeNull();

      await act(async () => { fireEvent.click(button); });
      expect(button).toHaveAccessibleName("Response copied");
      expect(screen.getByRole("alert")).toHaveTextContent("Copied response.");
      expect(writeText).toHaveBeenLastCalledWith("Full answer");
      view.rerender(answer("New answer"));
      expect(screen.queryByRole("alert")).toBeNull();
      expect(button).toHaveAccessibleName("Copy response");
    } finally {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });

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
      expect(screen.queryByRole("alert")).toBeNull();
      expect(writeText).toHaveBeenCalledTimes(3);
      expect(writeText).toHaveBeenLastCalledWith("const answer = 42;");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it.each(["success", "failure"])("keeps the latest copy %s when the first write settles last", async (outcome) => {
    const first = Promise.withResolvers<void>();
    const second = Promise.withResolvers<void>();
    const writeText = vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    try {
      renderAnswer("~~~js\nconst answer = 42;\n~~~");
      const button = screen.getByRole("button", { name: "Copy code" });
      fireEvent.click(button);
      fireEvent.click(button);
      expect(writeText).toHaveBeenCalledTimes(2);
      if (outcome === "success") {
        await act(async () => second.resolve());
        await act(async () => first.reject(new Error("Late failure")));
        expect(button).toHaveAccessibleName("Code copied");
        expect(screen.queryByRole("alert")).toBeNull();
      } else {
        await act(async () => second.reject(new Error("Write failed")));
        await act(async () => first.resolve());
        expect(button).toHaveAccessibleName("Copy code");
        expect(screen.getByRole("alert")).toHaveTextContent("Unable to copy this code.");
      }
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("discards copy feedback when the code changes or the block disappears", async () => {
    const pending = Promise.withResolvers<void>();
    const writeText = vi.fn().mockResolvedValueOnce(undefined).mockReturnValueOnce(pending.promise);
    vi.stubGlobal("navigator", { clipboard: { writeText } });
    try {
      const view = render(answer("~~~js\nfirst\n~~~"), { wrapper: ToastProvider });
      fireEvent.click(screen.getByRole("button", { name: "Copy code" }));
      await screen.findByRole("button", { name: "Code copied" });
      view.rerender(answer("~~~js\nsecond\n~~~"));
      fireEvent.click(screen.getByRole("button", { name: "Copy code" }));
      expect(writeText).toHaveBeenLastCalledWith("second");
      view.rerender(answer("No code"));
      await act(async () => pending.reject(new Error("Late failure")));
      expect(screen.queryByRole("alert")).toBeNull();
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
