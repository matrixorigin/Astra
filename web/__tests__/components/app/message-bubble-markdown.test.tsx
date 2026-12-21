import { render } from "@testing-library/react";
import { MessageBubble } from "@/components/app/message-bubble";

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
  ).container;
}

describe("MessageBubble assistant Markdown", () => {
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
