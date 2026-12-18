"use client";

import { useCallback, useEffect, useRef, useState, type Dispatch, type SetStateAction } from "react";
import { getEdgeStatus, updateChatWorkspaceSelection } from "@/lib/api/chats";
import { isNotFoundError } from "@/lib/api/errors";
import type { ChatDetail, WorkspaceSelection } from "@/lib/api/types";
import { useToast } from "@/components/ui/toast";

const WORKSPACE_SELECTION_STORAGE_KEY = "astra.web.workspaceSelection";

export type WorkspaceSelectionState = {
  selection: WorkspaceSelection | null;
  explicit: boolean;
};

function workspaceSelectionStorageKey(chatId: string) {
  return `${WORKSPACE_SELECTION_STORAGE_KEY}.${chatId}`;
}

function defaultWorkspaceSelection(): WorkspaceSelection | null {
  return null;
}

function defaultWorkspaceSelectionState(): WorkspaceSelectionState {
  return { selection: defaultWorkspaceSelection(), explicit: false };
}

export function readStoredWorkspaceSelectionState(
  chatId: string,
): WorkspaceSelectionState {
  if (typeof window === "undefined") {
    return defaultWorkspaceSelectionState();
  }
  const raw = window.localStorage.getItem(workspaceSelectionStorageKey(chatId));
  if (!raw) {
    return defaultWorkspaceSelectionState();
  }
  try {
    const value = JSON.parse(raw) as WorkspaceSelection;
    if (value.kind === "server_sandbox") {
      return { selection: value, explicit: true };
    }
    if (
      value.kind === "edge_workspace" &&
      value.edgeAgentId?.trim() &&
      value.cwd?.trim()
    ) {
      return { selection: value, explicit: true };
    }
  } catch {
    // Fall through to the implicit server sandbox display default.
  }
  return defaultWorkspaceSelectionState();
}

export function workspaceSelectionStateFromDetail(
  detail: ChatDetail,
): WorkspaceSelectionState {
  if (
    detail.workspaceSelection &&
    detail.workspaceSelectionExplicit !== false
  ) {
    return { selection: detail.workspaceSelection, explicit: true };
  }
  return readStoredWorkspaceSelectionState(detail.chat.id);
}

function storeWorkspaceSelectionState(
  chatId: string,
  state: WorkspaceSelectionState,
) {
  if (!state.explicit || !state.selection) {
    window.localStorage.removeItem(workspaceSelectionStorageKey(chatId));
    return;
  }
  window.localStorage.setItem(
    workspaceSelectionStorageKey(chatId),
    JSON.stringify(state.selection),
  );
}

export interface UseWorkspaceSelectionParams {
  detail: ChatDetail;
  setDetail: Dispatch<SetStateAction<ChatDetail>>;
}

export function useWorkspaceSelection(params: UseWorkspaceSelectionParams) {
  const { detail, setDetail } = params;
  const { addToast } = useToast();

  const [workspaceSelectionState, setWorkspaceSelectionState] =
    useState<WorkspaceSelectionState>(() =>
      workspaceSelectionStateFromDetail(detail),
    );
  const [edgeWorkspaces, setEdgeWorkspaces] = useState<
    Awaited<ReturnType<typeof getEdgeStatus>>["edges"]
  >([]);
  const [edgeWorkspacesLoading, setEdgeWorkspacesLoading] = useState(false);
  const [edgeWorkspacesError, setEdgeWorkspacesError] = useState<string | null>(
    null,
  );

  const previousWorkspaceRef = useRef(workspaceSelectionState);
  const workspaceSelectionRequestRef = useRef(0);
  const activeChatIdRef = useRef(detail.chat.id);
  activeChatIdRef.current = detail.chat.id;

  const setWorkspaceSelection = useCallback(
    (selection: WorkspaceSelection | null) => {
      const chatId = detail.chat.id;
      const previous = previousWorkspaceRef.current;
      const next = { selection, explicit: Boolean(selection) };
      const requestId = workspaceSelectionRequestRef.current + 1;
      workspaceSelectionRequestRef.current = requestId;
      previousWorkspaceRef.current = next;
      setWorkspaceSelectionState(next);
      storeWorkspaceSelectionState(chatId, next);
      void updateChatWorkspaceSelection(chatId, selection)
        .then((updated) => {
          if (workspaceSelectionRequestRef.current !== requestId ||
              activeChatIdRef.current !== chatId || updated.chat.id !== chatId) {
            return;
          }
          const updatedState = workspaceSelectionStateFromDetail(updated);
          // The response acknowledges only workspace selection. Its chat,
          // messages, and run snapshot can be older than local changes.
          setDetail((current) => current.chat.id === chatId ? {
            ...current,
            workspaceSelection: updated.workspaceSelection,
            workspaceSelectionExplicit: updated.workspaceSelectionExplicit,
          } : current);
          setWorkspaceSelectionState(updatedState);
          storeWorkspaceSelectionState(chatId, updatedState);
          previousWorkspaceRef.current = updatedState;
        })
        .catch((error) => {
          if (workspaceSelectionRequestRef.current !== requestId ||
              activeChatIdRef.current !== chatId) {
            return;
          }
          setWorkspaceSelectionState(previous);
          storeWorkspaceSelectionState(chatId, previous);
          previousWorkspaceRef.current = previous;
          addToast(
            `Environment was not updated. ${
              error instanceof Error
                ? error.message
                : "Failed to save the selected environment."
            }`,
            "warning",
          );
        });
    },
    [addToast, detail.chat.id, setDetail],
  );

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

  // Sync detail → localStorage
  useEffect(() => {
    const nextState =
      detail.workspaceSelection && detail.workspaceSelectionExplicit !== false
        ? { selection: detail.workspaceSelection, explicit: true }
        : readStoredWorkspaceSelectionState(detail.chat.id);
    setWorkspaceSelectionState(nextState);
    storeWorkspaceSelectionState(detail.chat.id, nextState);
  }, [
    detail.chat.id,
    detail.workspaceSelection,
    detail.workspaceSelectionExplicit,
  ]);

  // Load edge workspaces on mount
  useEffect(() => {
    void refreshEdgeWorkspaces();
  }, [refreshEdgeWorkspaces]);

  return {
    workspaceSelection: workspaceSelectionState.selection,
    workspaceSelectionExplicit: workspaceSelectionState.explicit,
    workspaceSelectorDisabled: false, // caller computes this from ui state
    edgeWorkspaces,
    edgeWorkspacesLoading,
    edgeWorkspacesError,
    setWorkspaceSelection,
    refreshEdgeWorkspaces,
  };
}
