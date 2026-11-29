import type { WorkTaskGraphItemV2 } from "@astra/sdk";

export type WorkTaskTone = "neutral" | "running" | "warning" | "danger" | "success";

export type WorkTaskPresentation = {
  label: string;
  tone: WorkTaskTone;
  needsAttention: boolean;
};

/**
 * Project the declared, execution, and delivery facts into one user-facing state.
 *
 * Declared state owns whether the item still exists, execution owns whether an
 * attempt is active or terminal, and delivery owns what that attempt produced. A terminal
 * Run alone is deliberately never presented as completed work.
 */
export function workTaskPresentation(item: WorkTaskGraphItemV2): WorkTaskPresentation {
  if (item.declaration_state !== "active") {
    return {
      label: item.declaration_state === "cancelled" ? "Cancelled" : "Replaced",
      tone: "neutral",
      needsAttention: false,
    };
  }

  if (item.delivery.status === "blocked") {
    return { label: "Blocked", tone: "warning", needsAttention: true };
  }
  if (item.delivery.status === "failed") {
    return { label: "Failed", tone: "danger", needsAttention: true };
  }

  switch (item.execution.status) {
    case "running":
    case "delegated":
      return { label: "Working", tone: "running", needsAttention: false };
    case "waiting":
      return { label: "Waiting", tone: "warning", needsAttention: true };
    case "paused":
      return { label: "Paused", tone: "warning", needsAttention: true };
    case "failed":
      return { label: "Failed", tone: "danger", needsAttention: true };
    case "cancelled":
      return { label: "Cancelled", tone: "warning", needsAttention: true };
    case "not_started":
      return { label: "Planned", tone: "neutral", needsAttention: false };
    case "completed":
      break;
  }

  if (item.delivery.status === "unreported") {
    return {
      label: "Result not reported",
      tone: "warning",
      needsAttention: true,
    };
  }

  return { label: "Completed", tone: "success", needsAttention: false };
}

export function workTaskNeedsAttention(item: WorkTaskGraphItemV2): boolean {
  return workTaskPresentation(item).needsAttention;
}

export function isWorkTaskOpen(item: WorkTaskGraphItemV2): boolean {
  return item.declaration_state === "active" &&
    (item.execution.status !== "completed" || item.delivery.status !== "delivered");
}

export function workTaskCounts(items: WorkTaskGraphItemV2[]) {
  let working = 0;
  let planned = 0;
  let attention = 0;
  let completed = 0;
  let open = 0;
  for (const item of items) {
    if (item.declaration_state !== "active") continue;
    if (isWorkTaskOpen(item)) open += 1;
    else completed += 1;
    if (item.execution.status === "running" || item.execution.status === "delegated") working += 1;
    if (item.execution.status === "not_started") planned += 1;
    if (workTaskNeedsAttention(item)) attention += 1;
  }
  return { working, planned, attention, completed, open };
}
