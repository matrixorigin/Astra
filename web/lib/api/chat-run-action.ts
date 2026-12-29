import { NextResponse } from "next/server";
import { isRunTarget } from "@/lib/api/active-run-merge";
import { requireRuntimeUser } from "@/lib/api/auth-guard";
import { beginChatRead } from "@/lib/api/chat-read";
import { WEB_CHAT_NOT_FOUND, WebApiError } from "@/lib/api/errors";
import type { QueueRunInputRequest } from "@/lib/api/types";
import {
  deferredInputTooLarge,
  getChatHydrated,
  queueDeferredRunInput,
  resumeActiveRun,
} from "@/lib/api/web-store";
import { RuntimeClientError } from "@/lib/runtime-client";

// Both actions need the currently selected conversation even on a cold worker.
// A failed read must never fall through to a mutation against a cached run.
export async function postChatRunAction(request: Request, chatId: string, action: "input" | "resume") {
  const { signal, failure } = beginChatRead(request.signal, chatId);
  const auth = await requireRuntimeUser({ signal, onError: error => failure("authentication", error) });
  if (auth.response) return auth.response;

  const body: unknown = await request.json().catch(() => null);
  if (!isRunTarget(body)) {
    return NextResponse.json({ error: "A session and run are required." }, { status: 400 });
  }
  const input = action === "input" ? body as QueueRunInputRequest : null;
  if (input) {
    if (typeof input.content !== "string" || !input.content.trim()) {
      return NextResponse.json({ error: "content is required" }, { status: 400 });
    }
    if (deferredInputTooLarge(input.content)) {
      return NextResponse.json({ error: "deferred input is too large" }, { status: 413 });
    }
  }

  const owner = auth.user.user_id;
  const missing = () => NextResponse.json({ error: "chat not found", code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  let chat;
  try {
    signal.throwIfAborted();
    chat = await getChatHydrated(owner, chatId, auth.client, signal);
    signal.throwIfAborted();
  } catch (error) {
    return failure("conversation", error);
  }
  if (!chat) return missing();
  if (chat.chat.archivedAt) {
    return NextResponse.json({ error: "archived chat is read-only" }, { status: 409 });
  }

  try {
    const result = input
      ? await queueDeferredRunInput(owner, chat.chat.id, input, auth.client, signal)
      : await resumeActiveRun(owner, chat.chat.id, body, auth.client);
    return result ? NextResponse.json(result) : missing();
  } catch (error) {
    if (signal.aborted && error === signal.reason) return failure("conversation", error);
    if (error instanceof WebApiError || (error instanceof RuntimeClientError && error.status)) {
      return NextResponse.json({ error: error.detail, code: error.code }, { status: error.status });
    }
    const message = error instanceof Error ? error.message : "Failed to update the selected run.";
    return NextResponse.json({ error: message }, { status: 502 });
  }
}
