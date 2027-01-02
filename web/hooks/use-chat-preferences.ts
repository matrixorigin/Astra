"use client";

import { editChatMetadata, orderedChatSaves } from "@/lib/chat-metadata";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type Dispatch, type SetStateAction } from "react";
import { getEdgeStatus, updateChatModel, updateChatWorkspaceSelection } from "@/lib/api/chats";
import { isNotFoundError } from "@/lib/api/errors";
import type { ChatDetail, WorkspaceSelection } from "@/lib/api/types";
import { readPreference, savePreference } from "@/lib/utils/local-preferences";
import { normalizeWorkspaceSelection } from "@/lib/workspace-authority";
import { usePageVisit } from "@/hooks/use-page-visit";
import { useToast } from "@/components/ui/toast";

const WORKSPACE_SELECTION_STORAGE_KEY = "astra.web.workspaceSelection";
const save = orderedChatSaves();
type SetDetail = Dispatch<SetStateAction<ChatDetail>>;
type Choice = { model: string } | { workspace: WorkspaceSelection | null };

// A save can outlive its page. Share only the acknowledged field with other
// mounted views of this owner's chat. Keep no snapshots or completed writes.
const views = new Map<SetDetail, string>();

function storedWorkspace(key: string) {
  const raw = readPreference(key);
  if (!raw) return null;
  try {
    return normalizeWorkspaceSelection(JSON.parse(raw)) ?? null;
  } catch {
    return null;
  }
}

export function useChatPreferences(ownerId: string, detail: ChatDetail, setDetail: SetDetail) {
  const { addToast } = useToast();
  const chatId = detail.chat.id;
  const sessionId = detail.session?.backendSessionId;
  const scope = JSON.stringify([ownerId, chatId]);
  const storageKey = `${WORKSPACE_SELECTION_STORAGE_KEY}.${chatId}`;
  const captureVisit = usePageVisit(scope);

  useLayoutEffect(() => {
    views.set(setDetail, scope);
    return () => { views.delete(setDetail); };
  }, [scope, setDetail]);

  // The detail owns confirmed choices. Only a partial detail can fall back
  // to the browser preference. An explicit clear always means Web.
  const confirmed = useMemo(() => {
    if (detail.workspaceSelectionExplicit === false) return null;
    return detail.workspaceSelection ?? storedWorkspace(storageKey);
  }, [detail.workspaceSelection, detail.workspaceSelectionExplicit, storageKey]);
  const [pending, setPending] = useState<{ model?: string; workspace?: WorkspaceSelection | null }>({});
  const latest = useRef<{ model?: Choice; workspace?: Choice }>({});

  useEffect(() => {
    savePreference(storageKey, confirmed ? JSON.stringify(confirmed) : null);
  }, [storageKey, confirmed]);

  const [edgeWorkspaces, setEdgeWorkspaces] = useState<
    Awaited<ReturnType<typeof getEdgeStatus>>["edges"]
  >([]);
  const [edgeWorkspacesLoading, setEdgeWorkspacesLoading] = useState(false);
  const [edgeWorkspacesError, setEdgeWorkspacesError] = useState<string | null>(
    null,
  );
  const edgeWorkspaceGeneration = useRef(0);

  const choose = useCallback((choice: Choice) => {
    const field = "model" in choice ? "model" : "workspace";
    const isCurrent = captureVisit();
    latest.current[field] = choice;
    setPending(current => ({ ...current, ...choice }));
    void save(`${scope}:${field}`, async () => {
      const saved = await ("model" in choice
        ? updateChatModel(chatId, choice.model)
        : updateChatWorkspaceSelection(chatId, choice.workspace));
      const savedSession = saved.session?.backendSessionId ?? sessionId;
      if (saved.chat.id !== chatId || (sessionId && savedSession !== sessionId)) {
        throw new Error("The chat changed while saving.");
      }
      const workspace = saved.workspaceSelectionExplicit === false ? undefined : saved.workspaceSelection;
      const change = "model" in choice ? { model: saved.chat.model ?? choice.model } : {
        workspaceSelection: workspace, workspaceSelectionExplicit: Boolean(workspace),
      };
      const apply = (current: ChatDetail) => {
        const session = current.session?.backendSessionId;
        if (current.chat.id !== chatId || (session && session !== savedSession)) return current;
        return editChatMetadata(current, change);
      };
      // Activity can retain the original view while its effects are detached.
      if (!views.has(setDetail)) setDetail(apply);
      for (const [view, key] of views) {
        if (key === scope) view(apply);
      }
    }).catch(error => {
      if (latest.current[field] === choice && isCurrent()) {
        const label = field === "model" ? "model" : "environment";
        addToast(`Could not confirm the ${label} change. ${error instanceof Error ? error.message : "Please try again."}`, "warning");
      }
    }).finally(() => {
      if (latest.current[field] !== choice) return;
      delete latest.current[field];
      setPending(current => ({ ...current, [field]: undefined }));
    });
  }, [addToast, captureVisit, chatId, scope, sessionId, setDetail]);

  const refreshEdgeWorkspaces = useCallback(async () => {
    const generation = ++edgeWorkspaceGeneration.current;
    setEdgeWorkspacesLoading(true);
    setEdgeWorkspacesError(null);
    try {
      const status = await getEdgeStatus();
      if (generation !== edgeWorkspaceGeneration.current) return;
      setEdgeWorkspaces(status.edges);
    } catch (error) {
      if (generation !== edgeWorkspaceGeneration.current) return;
      if (isNotFoundError(error)) {
        setEdgeWorkspaces([]);
        return;
      }
      setEdgeWorkspacesError(
        error instanceof Error
          ? error.message
          : "Failed to load environments.",
      );
    } finally {
      if (generation === edgeWorkspaceGeneration.current) {
        setEdgeWorkspacesLoading(false);
      }
    }
  }, []);

  // Load edge workspaces on mount
  useEffect(() => {
    void refreshEdgeWorkspaces();
  }, [refreshEdgeWorkspaces]);

  return {
    model: pending.model ?? detail.chat.model,
    setModel: (model: string) => choose({ model }),
    workspaceSelection: pending.workspace === undefined ? confirmed : pending.workspace,
    edgeWorkspaces,
    edgeWorkspacesLoading,
    edgeWorkspacesError,
    setWorkspaceSelection: (workspace: WorkspaceSelection | null) => choose({ workspace }),
    refreshEdgeWorkspaces,
  };
}
