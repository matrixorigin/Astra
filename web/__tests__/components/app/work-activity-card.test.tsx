import type { WorkEventRecordV1 } from "@astra/sdk";
import { render, screen, within } from "@testing-library/react";
import { WorkActivityCard } from "@/components/app/work-activity-card";

const events: WorkEventRecordV1[] = [
  {
    event_seq: 3,
    branch_id: "branch-1",
    kind: "graph_replaced",
    work_revision: 1,
    goal_revision: 1,
    branch_revision: 1,
    graph_revision: 1,
    source_ref: "proposal-1",
    created_at: "2026-08-01T00:01:00Z",
  },
  {
    event_seq: 4,
    branch_id: "branch-1",
    kind: "branch_archived",
    work_revision: null,
    goal_revision: null,
    branch_revision: null,
    graph_revision: 1,
    source_ref: "proposal-2",
    created_at: "2026-08-01T00:02:00Z",
  },
];

test("renders the bounded retained history newest first", () => {
  render(<WorkActivityCard events={events} />);

  expect(screen.getByRole("heading", { name: "Recent activity" })).toBeVisible();
  expect(screen.getByText("Showing the latest 2 updates.")).toBeVisible();
  expect(within(screen.getByRole("list")).getAllByRole("listitem").map((item) => item.textContent))
    .toEqual(["Approach archived", "Plan updated"]);
  expect(events.map((event) => event.event_seq)).toEqual([3, 4]);
});

test("shows complete activity newest first without a truncation banner", () => {
  const complete: WorkEventRecordV1[] = [
    { ...events[0]!, event_seq: 1, kind: "work_created" },
    { ...events[1]!, event_seq: 2, kind: "subject_changed" },
    { ...events[1]!, event_seq: 3, kind: "branch_restored" },
  ];
  const { rerender } = render(<WorkActivityCard events={complete} />);

  expect(screen.queryByText(/Showing the latest/)).not.toBeInTheDocument();
  const rendered = () => within(screen.getByRole("list")).getAllByRole("listitem").map((item) => item.textContent);
  expect(rendered()).toEqual(["Approach restored", "Current result changed", "Work started"]);
  // Rendering a second time must not have reversed the caller's history.
  rerender(<WorkActivityCard events={complete} />);
  expect(rendered()).toEqual(["Approach restored", "Current result changed", "Work started"]);
  expect(complete.map((event) => event.event_seq)).toEqual([1, 2, 3]);
});

test("omits an empty history", () => {
  const { container } = render(<WorkActivityCard events={[]} />);
  expect(container).toBeEmptyDOMElement();
});
