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

  const savesRef = useRef({
    chatId: detail.chat.id,
    latestRequestId: 0,
    latestPending: false,
    confirmedRequestId: 0,
    confirmed: workspaceSelectionState,
  });
  if (savesRef.current.chatId !== detail.chat.id) {
    savesRef.current = {
      chatId: detail.chat.id,
      latestRequestId: 0,
      latestPending: false,
      confirmedRequestId: 0,
      confirmed: workspaceSelectionStateFromDetail(detail),
    };
  }

  const setWorkspaceSelection = useCallback(
    (selection: WorkspaceSelection | null) => {
      const saves = savesRef.current;
      const chatId = detail.chat.id;
      if (saves.chatId !== chatId) return;
      const requestId = ++saves.latestRequestId;
      saves.latestPending = true;
      setWorkspaceSelectionState({ selection, explicit: Boolean(selection) });

      const applyConfirmed = () => {
        const confirmed = saves.confirmed;
        // Merge only workspace data: the response's model, messages and run
        // snapshot may be older than local state.
        setDetail((current) => current.chat.id === chatId ? {
          ...current,
          workspaceSelection: confirmed.selection ?? undefined,
          workspaceSelectionExplicit: confirmed.explicit,
        } : current);
        setWorkspaceSelectionState(confirmed);
        storeWorkspaceSelectionState(chatId, confirmed);
      };
      void updateChatWorkspaceSelection(chatId, selection)
        .then((updated) => {
          if (savesRef.current !== saves) return;
          if (updated.chat.id !== chatId) throw new Error("Failed to save the selected environment.");
          if (requestId < saves.confirmedRequestId) return;
          const confirmedSelection = updated.workspaceSelectionExplicit === false
            ? null : updated.workspaceSelection ?? null;
          saves.confirmedRequestId = requestId;
          saves.confirmed = { selection: confirmedSelection, explicit: Boolean(confirmedSelection) };
          if (requestId === saves.latestRequestId) saves.latestPending = false;
          if (saves.latestPending) {
            // Keep the newer optimistic choice visible, but persist a
            // rollback target that the server has actually acknowledged.
            storeWorkspaceSelectionState(chatId, saves.confirmed);
          } else {
            applyConfirmed();
          }
        })
        .catch((error) => {
          if (savesRef.current !== saves || saves.latestRequestId !== requestId) return;
          saves.latestPending = false;
          applyConfirmed();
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

  // Sync acknowledged detail to the active chat's workspace preference.
  useEffect(() => {
    const saves = savesRef.current;
    if (saves.chatId !== detail.chat.id || saves.latestPending) return;
    const nextState = workspaceSelectionStateFromDetail(detail);
    saves.confirmed = nextState;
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
