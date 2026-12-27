import type { ChatDetail } from "@/lib/api/types";

// Object spreads keep these markers in the view. They never enter API JSON.
// Comparing values would miss a change followed by an undo in the same batch.
const edits = Symbol("chat edits");
type Edits = Partial<Record<"archive" | "model" | "project" | "workspace", number>>;
type ViewDetail = ChatDetail & { [edits]?: Edits };

type Change =
  | { archivedAt: string | null }
  | { model: string | null }
  | { projectId: string | null; project: ChatDetail["project"] }
  | { workspaceSelection: ChatDetail["workspaceSelection"]; workspaceSelectionExplicit: boolean };

export function editChatMetadata(current: ViewDetail, change: Change): ViewDetail {
  const versions = { ...current[edits] };
  const next = { ...current, [edits]: versions };
  if ("workspaceSelection" in change) {
    versions.workspace = (versions.workspace ?? 0) + 1;
    return { ...next, ...change };
  }
  if ("projectId" in change) {
    versions.project = (versions.project ?? 0) + 1;
    next.project = change.project;
    next.chat = { ...current.chat, projectId: change.projectId };
  } else {
    const field = "model" in change ? "model" : "archive";
    versions[field] = (versions[field] ?? 0) + 1;
    next.chat = { ...current.chat, ...change };
  }
  return next;
}

export function captureChatMetadata(detail: ViewDetail, modelPending: boolean) {
  return { versions: detail[edits], modelPending };
}

// A run owns the transcript. Accept each unrelated server field even if
// another field changed locally after this particular read started.
export function mergeRunSnapshot(
  current: ViewDetail,
  snapshot: ChatDetail,
  { versions: before, modelPending }: ReturnType<typeof captureChatMetadata>,
): ViewDetail {
  if (current.chat.id !== snapshot.chat.id) return current;
  const versions = current[edits];
  if (!versions && !modelPending) return snapshot;
  const result = { ...snapshot, chat: { ...snapshot.chat }, [edits]: versions };
  if (versions?.archive !== before?.archive) result.chat.archivedAt = current.chat.archivedAt;
  if (modelPending || versions?.model !== before?.model) result.chat.model = current.chat.model;
  if (versions?.project !== before?.project) {
    result.chat.projectId = current.chat.projectId;
    result.project = current.project;
  }
  if (versions?.workspace !== before?.workspace) {
    result.workspaceSelection = current.workspaceSelection;
    result.workspaceSelectionExplicit = current.workspaceSelectionExplicit;
  }
  return result;
}

// Serialize only writes to the same field on the same chat. The browser
// preserves click order across visits. Web also orders verification and
// persistence for concurrent requests admitted by the same instance.
export function orderedChatSaves() {
  const pending = new Map<string, Promise<unknown>>();
  return async function save<T>(key: string, write: () => Promise<T>): Promise<T> {
    const previous = pending.get(key);
    const current = previous ? previous.then(write, write) : write();
    pending.set(key, current);
    try {
      return await current;
    } finally {
      if (pending.get(key) === current) pending.delete(key);
    }
  };
}
