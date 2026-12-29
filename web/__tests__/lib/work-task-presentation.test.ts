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

test("counts delegated work and distinguishes a cancelled attempt from a cancelled task", () => {
  const run = (id: string) => ({ ...terminalRun.run, run_id: id, attempt_id: id });
  const items = [
    task({ item_id: "cancelled", declaration_state: "cancelled" }),
    task({ item_id: "completed", execution: terminalRun, delivery: delivered }),
    task({
      item_id: "delegated",
      execution: { status: "delegated", terminal: true, run: run("run-2") },
    }),
    task({
      item_id: "interrupted",
      execution: { status: "cancelled", terminal: true, run: run("run-3") },
    }),
    task({ item_id: "planned" }),
    task({
      item_id: "running",
      execution: { status: "running", terminal: false, run: run("run-4") },
    }),
    task({ item_id: "superseded", declaration_state: "superseded" }),
  ];

  expect(workTaskCounts(items)).toEqual({
    working: 2,
    planned: 1,
    attention: 1,
    completed: 1,
    open: 4,
  });
  const current = items.filter(isWorkTaskOpen);
  const attention = items.filter(workTaskNeedsAttention);
  expect(current.map((item) => workTaskPresentation(item).label)).toEqual([
    "Working", "Cancelled", "Planned", "Working",
  ]);
  expect(attention.map((item) => item.item_id)).toEqual(["interrupted"]);
});
