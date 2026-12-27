"use client";

import { editChatMetadata, orderedChatSaves } from "@/lib/chat-metadata";
import { useCallback, useEffect, useMemo, useRef, useState, type Dispatch, type SetStateAction } from "react";
import { getEdgeStatus, updateChatWorkspaceSelection } from "@/lib/api/chats";
import { isNotFoundError } from "@/lib/api/errors";
import type { ChatDetail, WorkspaceSelection } from "@/lib/api/types";
import { readPreference, savePreference } from "@/lib/utils/local-preferences";
import { normalizeWorkspaceSelection } from "@/lib/workspace-authority";
import { usePageVisit } from "@/hooks/use-page-visit";
import { useToast } from "@/components/ui/toast";

const WORKSPACE_SELECTION_STORAGE_KEY = "astra.web.workspaceSelection";
const saveWorkspace = orderedChatSaves();

function storedWorkspace(key: string) {
  const raw = readPreference(key);
  if (!raw) return null;
  try {
    return normalizeWorkspaceSelection(JSON.parse(raw)) ?? null;
  } catch {
    return null;
  }
}

export interface UseWorkspaceSelectionParams {
  detail: ChatDetail;
  setDetail: Dispatch<SetStateAction<ChatDetail>>;
}

export function useWorkspaceSelection(params: UseWorkspaceSelectionParams) {
  const { detail, setDetail } = params;
  const { addToast } = useToast();

  const chatId = detail.chat.id;
  const storageKey = `${WORKSPACE_SELECTION_STORAGE_KEY}.${chatId}`;
  const captureVisit = usePageVisit(chatId);
  // The detail owns confirmed choices. Only a partial detail can fall back
  // to the browser preference. An explicit clear always means Web.
  const confirmed = useMemo(() => {
    if (detail.workspaceSelectionExplicit === false) return null;
    return detail.workspaceSelection ?? storedWorkspace(storageKey);
  }, [detail.workspaceSelection, detail.workspaceSelectionExplicit, storageKey]);
  const [pending, setPending] = useState<{ chatId: string; selection: WorkspaceSelection | null } | null>(null);
  const latest = useRef(pending);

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

  const setWorkspaceSelection = useCallback((selection: WorkspaceSelection | null) => {
    const choice = { chatId, selection };
    const isCurrent = captureVisit();
    latest.current = choice;
    setPending(choice);
    void saveWorkspace(chatId, () => updateChatWorkspaceSelection(chatId, selection))
      .then(updated => {
        if (updated.chat.id !== chatId) throw new Error("Failed to save the selected environment.");
        const saved = updated.workspaceSelectionExplicit === false ? undefined : updated.workspaceSelection;
        setDetail(current => current.chat.id !== chatId ? current : editChatMetadata(current, {
          workspaceSelection: saved,
          workspaceSelectionExplicit: Boolean(saved),
        }));
      })
      .catch(error => {
        if (latest.current === choice && isCurrent()) {
          addToast(`Environment was not updated. ${error instanceof Error ? error.message : "Failed to save the selected environment."}`, "warning");
        }
      })
      .finally(() => {
        if (latest.current === choice) setPending(null);
      });
  }, [addToast, captureVisit, chatId, setDetail]);

  const refreshEdgeWorkspaces = useCallback(async () => {
    setEdgeWorkspacesLoading(true);
    setEdgeWorkspacesError(null);
    try {
      const status = await getEdgeStatus();
      setEdgeWorkspaces(status.edges);
    } catch (error) {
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
      setEdgeWorkspacesLoading(false);
    }
  }, []);

  // Load edge workspaces on mount
  useEffect(() => {
    void refreshEdgeWorkspaces();
  }, [refreshEdgeWorkspaces]);

  return {
    workspaceSelection: pending?.chatId === chatId ? pending.selection : confirmed,
    edgeWorkspaces,
    edgeWorkspacesLoading,
    edgeWorkspacesError,
    setWorkspaceSelection,
    refreshEdgeWorkspaces,
  };
}
