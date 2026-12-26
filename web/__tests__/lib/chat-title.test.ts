import { createChatWithMessage, getChat } from "@/lib/api/web-store";

describe("automatic chat titles", () => {
  const prefix = "a".repeat(52);

  beforeEach(() => {
    globalThis.__astraWebStores = undefined;
  });

  it.each([
    ["surrogate pair", prefix + "😀 more", prefix + "..."],
    ["combining mark", prefix + "e\u0301 more", prefix + "..."],
    ["joined emoji", "a".repeat(51) + "👩‍💻 more", "a".repeat(51) + "..."],
    ["exact prefix fit", "a".repeat(51) + "😀 more", "a".repeat(51) + "😀..."],
    ["56-unit title", prefix + "😀ab", prefix + "😀ab"],
    ["normalized whitespace", "  first\n  second  ", "first second"],
  ])("keeps the title and original message intact for %s", async (_, message, expected) => {
    const { chatId } = await createChatWithMessage("title-test", {
      message,
      model: "test-model",
      options: { webSearch: false, thinking: false },
    });
    const detail = getChat("title-test", chatId);
    expect(detail?.chat.title).toBe(expected);
    expect(detail?.messages[0]?.content).toBe(message);
  });
});
