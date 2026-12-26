"use client";

import { useCallback, useEffect, useLayoutEffect, useRef, useState, type Dispatch, type SetStateAction } from "react";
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
  try {
    const raw = window.localStorage.getItem(workspaceSelectionStorageKey(chatId));
    if (!raw) return defaultWorkspaceSelectionState();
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
  const key = workspaceSelectionStorageKey(chatId);
  if (state.explicit && state.selection) {
    try {
      window.localStorage.setItem(key, JSON.stringify(state.selection));
      return;
    } catch {
      // A full cache can still hold the previous environment. Drop that stale fallback.
    }
  }
  try {
    window.localStorage.removeItem(key);
  } catch {
    // Unavailable storage must not turn a confirmed server save into a failed one.
  }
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
    detailEcho: undefined as WorkspaceSelectionState | undefined,
  });
  if (savesRef.current.chatId !== detail.chat.id) {
    savesRef.current = {
      chatId: detail.chat.id,
      latestRequestId: 0,
      latestPending: false,
      confirmedRequestId: 0,
      confirmed: workspaceSelectionStateFromDetail(detail),
      detailEcho: undefined,
    };
  }

  useLayoutEffect(() => () => {
    // Invalidate closures, not just a mounted flag: Strict Mode can run
    // cleanup followed by setup on the same instance.
    savesRef.current = { ...savesRef.current, latestPending: false, detailEcho: undefined };
  }, []);

  const setWorkspaceSelection = useCallback(
    (selection: WorkspaceSelection | null) => {
      const saves = savesRef.current;
      const chatId = detail.chat.id;
      if (saves.chatId !== chatId) return;
      const requestId = ++saves.latestRequestId;
      saves.latestPending = true;
      setWorkspaceSelectionState({ selection, explicit: Boolean(selection) });

      const applyConfirmed = (mergeDetail: boolean) => {
        const confirmed = saves.confirmed;
        if (mergeDetail) {
          // Acknowledgments carry only workspace data, not a newer chat
          // snapshot. Remember our own merge so synchronization can't fence
          // unrelated pending writes as if an outside snapshot arrived.
          saves.detailEcho = confirmed;
          setDetail((current) => current.chat.id === chatId ? {
            ...current,
            workspaceSelection: confirmed.selection ?? undefined,
            workspaceSelectionExplicit: confirmed.explicit,
          } : current);
        }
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
            applyConfirmed(true);
          }
        })
        .catch((error) => {
          if (savesRef.current !== saves || saves.latestRequestId !== requestId) return;
          saves.latestPending = false;
          // Restore visible and stored preference; a rejected save cannot
          // write an older workspace into an independently refreshed detail.
          applyConfirmed(false);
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

  // A same-chat server snapshot can update the fallback while the newer
  // optimistic workspace remains visible.
  useEffect(() => {
    const saves = savesRef.current;
    if (saves.chatId !== detail.chat.id) return;
    const echo = saves.detailEcho;
    saves.detailEcho = undefined;
    if (echo && (echo.selection ?? undefined) === detail.workspaceSelection &&
        echo.explicit === detail.workspaceSelectionExplicit) return;
    if (saves.latestPending && detail.workspaceSelection === undefined &&
        detail.workspaceSelectionExplicit === undefined) return;
    const nextState = saves.latestPending && detail.workspaceSelectionExplicit === false
      ? { selection: null, explicit: false }
      : workspaceSelectionStateFromDetail(detail);
    saves.confirmedRequestId = saves.latestRequestId;
    saves.confirmed = nextState;
    if (!saves.latestPending) setWorkspaceSelectionState(nextState);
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
