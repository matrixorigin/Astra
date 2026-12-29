import {
  mergeTextDelta,
  splitThinkingTags,
  stripDsmlToolCallBlocks,
} from "@/lib/api/stream-text";

describe("mergeTextDelta", () => {
  it("ignores empty, duplicate, and replayed suffix deltas", () => {
    expect(mergeTextDelta("Hello", "")).toBe("Hello");
    expect(mergeTextDelta("Hello", "Hello")).toBe("Hello");
    expect(mergeTextDelta("Hello World", " World")).toBe("Hello World");
  });

  it("accepts full-text replacement deltas and appends normal incremental deltas", () => {
    expect(mergeTextDelta("Hello", "Hello World")).toBe("Hello World");
    expect(mergeTextDelta("Hello", " World")).toBe("Hello World");
  });
});

describe("splitThinkingTags", () => {
  it("keeps whitespace-only stream updates empty for status fallbacks", () => {
    expect(splitThinkingTags("  \t\n").visibleText).toBe("");
  });

  it("trims the unfinished stream tail but preserves a completed hard break", () => {
    expect(splitThinkingTags("First  ").visibleText).toBe("First");
    expect(splitThinkingTags("First  \nSecond ").visibleText).toBe("First  \nSecond");
  });

  it("splits visible text and reasoning from thinking tags", () => {
    expect(splitThinkingTags("<thinking>hidden</thinking>visible")).toEqual({
      visibleText: "visible",
      reasoning: "hidden",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("preserves visible and reasoning text around mixed-case tags after Unicode expansion", () => {
    expect(splitThinkingTags("İ<ThInK>abc</THINK>Yes")).toEqual({
      visibleText: "İYes",
      reasoning: "abc",
      hasThinking: true,
      reasoningOpen: false,
    });
    expect(splitThinkingTags("<thinking>İ</thinking>Yes").reasoning).toBe("İ");
  });

  it("keeps the original offsets for unfinished and orphan tags", () => {
    expect(splitThinkingTags("İ<think>unfinished")).toEqual({
      visibleText: "İ",
      reasoning: "unfinished",
      hasThinking: true,
      reasoningOpen: true,
    });
    expect(splitThinkingTags("İ</THINK>Yes")).toEqual({
      visibleText: "Yes",
      reasoning: "İ",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("preserves previously recognized Kelvin sign tag spelling", () => {
    expect(splitThinkingTags("<thinK>hidden</thinK>İYes")).toEqual({
      visibleText: "İYes",
      reasoning: "hidden",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("handles orphan close tags as reasoning", () => {
    expect(splitThinkingTags("hidden</thinking>visible")).toEqual({
      visibleText: "visible",
      reasoning: "hidden",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("keeps orphan reasoning out of the answer as another block streams in", () => {
    const prefix = "first</THINKING>Hello";
    expect(splitThinkingTags(prefix + "<think>second")).toEqual({
      visibleText: "Hello",
      reasoning: "firstsecond",
      hasThinking: true,
      reasoningOpen: true,
    });
    expect(splitThinkingTags(prefix + "<think>second</think>!")).toEqual({
      visibleText: "Hello!",
      reasoning: "firstsecond",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("handles an orphan close before a later block of the same kind", () => {
    expect(splitThinkingTags("a</think>b<think>c</think>d")).toEqual({
      visibleText: "bd",
      reasoning: "ac",
      hasThinking: true,
      reasoningOpen: false,
    });
  });

  it("marks unterminated thinking tags as open reasoning", () => {
    expect(splitThinkingTags("visible <think>still thinking")).toEqual({
      visibleText: "visible",
      reasoning: "still thinking",
      hasThinking: true,
      reasoningOpen: true,
    });
  });

  it("keeps DSML tool-call envelopes out of visible assistant text", () => {
    const dsml =
      "<\uFF5C\uFF5CDSML\uFF5C\uFF5Ctool_calls> " +
      "<\uFF5C\uFF5CDSML\uFF5C\uFF5Cinvoke name=\"agent\">" +
      "<\uFF5C\uFF5CDSML\uFF5C\uFF5Cparameter name=\"action\">get_result" +
      "</\uFF5C\uFF5CDSML\uFF5C\uFF5Cparameter>" +
      "</\uFF5C\uFF5CDSML\uFF5C\uFF5Cinvoke> " +
      "</\uFF5C\uFF5CDSML\uFF5C\uFF5Ctool_calls>";

    expect(splitThinkingTags(`Done.\n\n${dsml}`).visibleText).toBe("Done.");
  });
});

describe("stripDsmlToolCallBlocks", () => {
  it("hides incomplete DSML tool-call blocks while streaming", () => {
    const partial =
      "Waiting.\n\n<\uFF5C\uFF5CDSML\uFF5C\uFF5Ctool_calls>" +
      "<\uFF5C\uFF5CDSML\uFF5C\uFF5Cinvoke name=\"agent\">";

    expect(stripDsmlToolCallBlocks(partial)).toBe("Waiting.");
  });
});
