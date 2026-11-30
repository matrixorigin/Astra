import type { WorkTaskGraphItemV2 } from "@astra/sdk";
import {
  isWorkTaskOpen,
  workTaskCounts,
  workTaskNeedsAttention,
  workTaskPresentation,
} from "@/lib/work-task-presentation";

function task(overrides: Partial<WorkTaskGraphItemV2> = {}): WorkTaskGraphItemV2 {
  return {
    item_id: "task-1",
    revision: 1,
    kind: "task",
    objective: "Deliver a verified change",
    expected_result: "The change is reviewable",
    declaration_state: "active",
    execution: { status: "not_started", terminal: false, run: null },
    delivery: {
      status: "unreported",
      summary: null,
      blocker_kind: null,
      unavailable_capabilities: [],
    },
    ...overrides,
  };
}

const terminalRun = {
  status: "completed",
  terminal: true,
  run: {
    run_id: "run-1",
    attempt_id: "run-1",
    graph_revision: 1,
    run_generation: 1,
    last_event_idx: 5,
    updated_at: "2026-08-04T00:00:00Z",
  },
} as const;

const delivered: WorkTaskGraphItemV2["delivery"] = {
  status: "delivered",
  summary: "The requested result was produced.",
  blocker_kind: null,
  unavailable_capabilities: [],
};

test("terminal execution needs an explicit delivery result before completion", () => {
  const runOnly = task({ execution: terminalRun });
  expect(workTaskPresentation(runOnly).label).toBe("Result not reported");
  expect(isWorkTaskOpen(runOnly)).toBe(true);
  expect(workTaskNeedsAttention(runOnly)).toBe(true);
  const completed = task({ execution: terminalRun, delivery: delivered });
  expect(workTaskPresentation(completed)).toMatchObject({
    label: "Completed",
    needsAttention: false,
  });
  expect(isWorkTaskOpen(completed)).toBe(false);
});

test("typed blockers and failed attempts stay visible as open attention", () => {
  const blocked = task({
    execution: terminalRun,
    delivery: {
      status: "blocked",
      summary: "A capability is unavailable.",
      blocker_kind: "capability_unavailable",
      unavailable_capabilities: ["web_fetch"],
    },
  });
  const failed = task({
    execution: { ...terminalRun, status: "failed" },
  });
  const replaced = task({ declaration_state: "superseded" });

  expect(workTaskPresentation(blocked).label).toBe("Blocked");
  expect(workTaskPresentation(failed).label).toBe("Failed");
  expect(workTaskCounts([blocked, failed, replaced])).toEqual({
    working: 0,
    planned: 0,
    attention: 2,
    completed: 0,
    open: 2,
  });
});
