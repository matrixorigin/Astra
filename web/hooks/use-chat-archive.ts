"use client";

import { editChatMetadata } from "@/lib/chat-metadata";
import { useRouter } from "next/navigation";
import { useCallback, useEffect, useRef, useState, type Dispatch, type SetStateAction } from "react";
import { getChat } from "@/lib/api/chats";
import { isWebChatNotFoundError } from "@/lib/api/errors";
import type { ChatDetail } from "@/lib/api/types";
import { getArchiveRevision, subscribeChatLifecycleChange } from "@/lib/chat-lifecycle-events";

export function useChatArchive(
  { id, archivedAt }: ChatDetail["chat"],
  listHref: string,
  setDetail: Dispatch<SetStateAction<ChatDetail>>,
) {
  const router = useRouter();
  const revision = useRef<number | null>(getArchiveRevision());
  const read = useRef<AbortController | null>(null);
  const [checking, setChecking] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Only the stream owns the transcript. A catch-up read may predate the current run.
  const apply = useCallback((value: string | null) => {
    revision.current = getArchiveRevision();
    setError(null);
    setChecking(false);
    setDetail(current => current.chat.id === id
      ? editChatMetadata(current, { archivedAt: value })
      : current);
  }, [id, setDetail]);

  const revalidate = useCallback(async () => {
    read.current?.abort();
    const controller = new AbortController();
    read.current = controller;
    // A cancelled or failed read leaves this visit unconfirmed until a matching reply.
    revision.current = null;
    setChecking(true);
    setError(null);
    try {
      const { chat } = await getChat(id, controller.signal);
      if (controller.signal.aborted) return;
      if (chat.id !== id) throw new Error("The response was for another chat.");
      apply(chat.archivedAt ?? null);
    } catch (cause) {
      if (controller.signal.aborted) return;
      if (isWebChatNotFoundError(cause)) router.replace(listHref);
      else setError(cause instanceof Error && cause.message ? cause.message : "Please try again.");
    } finally {
      if (read.current === controller) {
        read.current = null;
        setChecking(false);
      }
    }
  }, [apply, id, listHref, router]);

  useEffect(() => {
    const unsubscribe = subscribeChatLifecycleChange(event => {
      if (event.action === "create" || event.action === "move") return;
      if (event.action === "clearArchived") {
        if (event.deleted !== 0 && (archivedAt || revision.current === null)) void revalidate();
        return;
      }
      if (event.chatId !== id) return;
      read.current?.abort();
      read.current = null;
      if (event.action === "delete") router.replace(listHref);
      else if (event.archivedAt !== undefined) apply(event.archivedAt);
      else void revalidate();
    });

    if (revision.current !== getArchiveRevision()) void revalidate();
    return () => {
      if (revision.current !== null) revision.current = getArchiveRevision();
      read.current?.abort();
      read.current = null;
      unsubscribe();
    };
  }, [apply, archivedAt, id, listHref, revalidate, router]);

  return { checking, error, retry: revalidate };
}
