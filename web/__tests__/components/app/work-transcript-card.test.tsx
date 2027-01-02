vi.mock("@/app/(workspace)/works/[workId]/actions", () => ({
  loadWorkTranscriptPageAction: vi.fn(),
}));

import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import type { WorkTranscriptPageV1 } from "@astra/sdk";
import { loadWorkTranscriptPageAction } from "@/app/(workspace)/works/[workId]/actions";
import { WorkTranscriptCard } from "@/components/app/work-transcript-card";

const loadEarlier = vi.mocked(loadWorkTranscriptPageAction);
const head = {
  completed_turn: 2,
  journal_event_seq: 2,
  conversation_seq: 2,
  canonical_root_hash: "a".repeat(64),
  projection_schema: 2,
  compaction_generation: 0,
  config_version_id: null,
};
const initial: WorkTranscriptPageV1 = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  sync: "projection_stale",
  canonical_head: { ...head, completed_turn: 3, journal_event_seq: 3, conversation_seq: 3 },
  transcript_cursor: head,
  items: [
    {
      item_seq: 4,
      committed_turn: 2,
      role: "assistant",
      content: "Recent answer",
      content_truncated: true,
      payload: null,
      payload_omitted: false,
      content_hash: "b".repeat(64),
      created_at: "2026-08-01T00:02:00Z",
    },
  ],
  next_before_item_seq: 4,
  has_more: true,
};
const emptyPage: WorkTranscriptPageV1 = {
  ...initial,
  sync: "current",
  canonical_head: head,
  items: [],
  next_before_item_seq: null,
  has_more: false,
};
const newBranch = { ...emptyPage, canonical_head: null, transcript_cursor: null };

beforeEach(() => vi.clearAllMocks());

test("distinguishes a new branch from committed turns with no visible messages", () => {
  const { rerender } = render(
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={newBranch} />,
  );
  expect(screen.getByText("No committed turns yet.")).toBeVisible();

  rerender(
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={emptyPage} />,
  );
  expect(screen.queryByText("No committed turns yet.")).not.toBeInTheDocument();
  expect(screen.getByText("No messages are available for these turns.")).toBeVisible();
});

test.each([
  ["projection_stale", "status", /conversation is catching up/i],
  ["offline", "status", /temporarily unavailable/i],
  ["degraded", "status", /temporarily unavailable/i],
  ["corrupt", "alert", /needs repair/i],
] as const)("shows the %s notice without claiming the branch is empty", (sync, role, message) => {
  const page = {
    ...newBranch,
    sync,
    canonical_head: sync === "projection_stale" ? initial.canonical_head : null,
  };
  render(<WorkTranscriptCard workId="work-1" branchId="branch-1" initial={page} />);

  expect(screen.getByRole(role)).toHaveTextContent(message);
  expect(screen.queryByText("No committed turns yet.")).not.toBeInTheDocument();
});

test("refreshing sync health never rolls back the last safe window and clears corrupt history", () => {
  const card = (page: WorkTranscriptPageV1) =>
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={page} />;
  const current = { ...initial, sync: "current" as const, canonical_head: head };
  const { rerender } = render(card(current));
  rerender(card({ ...newBranch, sync: "offline" }));
  expect(screen.getByRole("status")).toHaveTextContent(/temporarily unavailable/i);
  expect(screen.getByText("Recent answer")).toBeVisible();

  const older = { ...head, completed_turn: 1, journal_event_seq: 1, conversation_seq: 1 };
  rerender(card({ ...emptyPage, sync: "degraded", canonical_head: older, transcript_cursor: older }));
  expect(screen.getByRole("status")).toHaveTextContent(/temporarily unavailable/i);
  expect(screen.getByText("Recent answer")).toBeVisible();

  rerender(card(current));
  expect(screen.queryByRole("status")).toBeNull();
  expect(screen.getByRole("button", { name: "Earlier" })).toBeEnabled();
  rerender(card({ ...newBranch, sync: "corrupt" }));
  expect(screen.getByRole("alert")).toHaveTextContent(/needs repair/i);
  expect(screen.queryByText("Recent answer")).toBeNull();
  expect(screen.queryByRole("button", { name: "Earlier" })).toBeNull();
});

test("a corrupt earlier page cannot be combined with visible messages", async () => {
  loadEarlier.mockResolvedValueOnce({ ok: true, page: { ...newBranch, sync: "corrupt" } });
  render(<WorkTranscriptCard workId="work-1" branchId="branch-1" initial={initial} />);
  fireEvent.click(screen.getByRole("button", { name: "Earlier" }));
  expect(await screen.findByRole("alert")).toHaveTextContent(/needs repair/i);
  expect(screen.queryByRole("article")).toBeNull();
});

test("shows the last safe committed prefix without hiding projection lag", () => {
  render(<WorkTranscriptCard workId="work-1" branchId="branch-1" initial={initial} />);

  expect(screen.getByText("Recent answer")).toBeInTheDocument();
  expect(screen.getByText("Astra")).toBeInTheDocument();
  expect(screen.getByText(/Turn 2/)).toBeInTheDocument();
  expect(screen.getByText(/conversation is catching up/i)).toBeInTheDocument();
  expect(screen.getByText(/some detail is omitted/i)).toBeInTheDocument();
});

test("renders committed markdown as readable content instead of a raw paragraph", () => {
  render(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-1"
      initial={{
        ...initial,
        sync: "current",
        items: [
          {
            ...initial.items[0]!,
            content: "## Result\n\n- first check\n- second check\n\n`cargo test`",
            content_truncated: false,
          },
        ],
      }}
    />,
  );

  expect(screen.getByRole("heading", { name: "Result" })).toBeInTheDocument();
  expect(screen.getByText("first check")).toBeInTheDocument();
  expect(screen.getByText("cargo test")).toBeInTheDocument();
});

test("prepends the next keyset page and advances its pagination fact", async () => {
  loadEarlier.mockResolvedValue({
    ok: true,
    page: {
      ...initial,
      sync: "current",
      canonical_head: head,
      items: [
        { ...initial.items[0]!, item_seq: 2, committed_turn: 1, role: "user", content: "Earlier question" },
      ],
      next_before_item_seq: null,
      has_more: false,
    },
  });
  render(<WorkTranscriptCard workId="work-1" branchId="branch-1" initial={initial} />);

  fireEvent.click(screen.getByRole("button", { name: "Earlier" }));
  await waitFor(() => expect(screen.getByText("Earlier question")).toBeInTheDocument());
  expect(loadEarlier).toHaveBeenCalledWith({
    workId: "work-1",
    branchId: "branch-1",
    beforeItemSeq: 4,
  });
  expect(screen.getAllByText("Recent answer")).toHaveLength(1);
  expectTranscriptOrder(["Earlier question", "Recent answer"]);
  expect(screen.getByRole("article", { name: "You, Turn 1" })).toHaveTextContent("Earlier question");
  expect(screen.getByRole("article", { name: "Astra, Turn 2" })).toHaveTextContent("Recent answer");
  expect(screen.queryByRole("button", { name: "Earlier" })).not.toBeInTheDocument();
});

test("does not let an earlier-branch response clear the newly selected branch", async () => {
  let finishOld!: (value: {
    ok: false;
    status: number;
    code: string;
    retryable: boolean;
  }) => void;
  loadEarlier.mockReturnValue(
    new Promise((resolve) => {
      finishOld = resolve as typeof finishOld;
    }) as never,
  );
  const { rerender } = render(
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={initial} />,
  );

  fireEvent.click(screen.getByRole("button", { name: "Earlier" }));
  const nextBranch = {
    ...initial,
    branch_id: "branch-2",
    sync: "current" as const,
    items: [{ ...initial.items[0]!, item_seq: 8, content: "Branch B answer" }],
    next_before_item_seq: null,
    has_more: false,
  };
  rerender(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-2"
      initial={nextBranch}
    />,
  );
  await waitFor(() => expect(screen.getByText("Branch B answer")).toBeInTheDocument());

  finishOld({
    ok: false,
    status: 503,
    code: "transcript_unavailable",
    retryable: true,
  });
  await waitFor(() =>
    expect(screen.queryByText(/earlier conversation could not be loaded/i)).not.toBeInTheDocument(),
  );
  expect(screen.getByText("Branch B answer")).toBeInTheDocument();
});

test("uses a fresh bounded window instead of rendering a disconnected transcript island", async () => {
  const { rerender } = render(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-1"
      initial={{
        ...initial,
        sync: "current",
        items: [{ ...initial.items[0]!, item_seq: 40, content: "Older window" }],
      }}
    />,
  );
  rerender(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-1"
      initial={{
        ...initial,
        sync: "current",
        canonical_head: {
          ...initial.canonical_head!,
          completed_turn: 5,
          journal_event_seq: 5,
          conversation_seq: 5,
        },
        transcript_cursor: {
          ...initial.transcript_cursor!,
          completed_turn: 5,
          journal_event_seq: 5,
          conversation_seq: 5,
        },
        items: [{ ...initial.items[0]!, item_seq: 80, content: "New window" }],
      }}
    />,
  );

  await waitFor(() => expect(screen.getByText("New window")).toBeInTheDocument());
  expect(screen.queryByText("Older window")).not.toBeInTheDocument();
});

test("keeps the incoming pagination cursor when a refresh fills an empty page", async () => {
  loadEarlier.mockResolvedValue({
    ok: false,
    status: 503,
    code: "transcript_unavailable",
    retryable: true,
  });
  const refreshedPage = {
    ...emptyPage,
    items: Array.from({ length: 50 }, (_, index) => ({
      ...initial.items[0]!,
      item_seq: 51 + index,
      content: `Transcript item ${51 + index}`,
    })),
    next_before_item_seq: 51,
    has_more: true,
  };
  const { rerender } = render(
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={emptyPage} />,
  );

  rerender(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-1"
      initial={refreshedPage}
    />,
  );

  const earlier = await screen.findByRole("button", { name: "Earlier" });
  fireEvent.click(earlier);
  await waitFor(() =>
    expect(loadEarlier).toHaveBeenCalledWith({
      workId: "work-1",
      branchId: "branch-1",
      beforeItemSeq: 51,
    }),
  );
});

function expectTranscriptOrder(contents: string[]) {
  expect(screen.getAllByRole("article").map((article) => article.textContent))
    .toEqual(contents.map((content) => expect.stringContaining(content)));
}

test("preserves earlier history and its cursor when a refreshed window overlaps it", async () => {
  const item = (item_seq: number, content: string) => ({
    ...initial.items[0]!,
    item_seq,
    content,
    content_truncated: false,
  });

  loadEarlier.mockResolvedValueOnce({
    ok: true,
    page: {
      ...initial,
      items: [item(2, "Earlier question"), item(3, "Earlier answer")],
      next_before_item_seq: 2,
      has_more: true,
    },
  });
  const { rerender } = render(
    <WorkTranscriptCard workId="work-1" branchId="branch-1" initial={initial} />,
  );
  fireEvent.click(screen.getByRole("button", { name: "Earlier" }));
  await screen.findByText("Earlier question");
  expectTranscriptOrder(["Earlier question", "Earlier answer", "Recent answer"]);

  const refreshedHead = { ...head, completed_turn: 3, journal_event_seq: 3, conversation_seq: 3 };
  rerender(
    <WorkTranscriptCard
      workId="work-1"
      branchId="branch-1"
      initial={{
        ...initial,
        sync: "current",
        canonical_head: refreshedHead,
        transcript_cursor: refreshedHead,
        items: [item(4, "Refreshed recent answer"), item(5, "Newest answer")],
      }}
    />,
  );

  await screen.findByText("Newest answer");
  expectTranscriptOrder(["Earlier question", "Earlier answer", "Refreshed recent answer", "Newest answer"]);

  loadEarlier.mockResolvedValueOnce({
    ok: true,
    page: {
      ...initial,
      sync: "current",
      canonical_head: refreshedHead,
      transcript_cursor: refreshedHead,
      items: [item(1, "First question")],
      next_before_item_seq: null,
      has_more: false,
    },
  });
  fireEvent.click(screen.getByRole("button", { name: "Earlier" }));
  await screen.findByText("First question");
  expect(loadEarlier).toHaveBeenLastCalledWith({
    workId: "work-1",
    branchId: "branch-1",
    beforeItemSeq: 2,
  });
  expectTranscriptOrder([
    "First question", "Earlier question", "Earlier answer", "Refreshed recent answer", "Newest answer",
  ]);
  expect(screen.queryByRole("button", { name: "Earlier" })).not.toBeInTheDocument();
});
