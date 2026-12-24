import { readSseFixture } from "./sse-fixture-helpers";
import { readFileSync } from "node:fs";
import {
  ASTRA_WORK_API_MAJOR,
  ASTRA_WORK_API_MAJOR_HEADER,
  AstraApiError,
  AstraClient,
  type WorkApiErrorV1,
  type WorkEventPageV1,
  decodeWorkCatalogPageV1,
  decodeWorkArchivedBranchPageV1,
  decodeWorkBranchAttachmentV1,
  decodeWorkBranchActivityResponseV1,
  decodeWorkBranchControlOperationV2,
  decodeWorkBranchCreationOperationV1,
  decodeWorkBranchDeletionOperationV1,
  decodeWorkBranchRetentionReceiptV1,
  decodeWorkBranchCatalogV1,
  decodeWorkBranchComparisonReportV2,
  decodeWorkDeliverySelectionReceiptV1,
  decodeWorkTranscriptPageV1,
  decodeWorkObservationReportV1,
  decodeWorkCriteriaPageV1,
  decodeWorkCriteriaProposalDetailV1,
  decodeWorkCriteriaProposalListV1,
  decodeWorkEventPageV1,
  decodeWorkTurnStreamEventV2,
  decodeWorkBranchInteractionPageV1,
  decodeWorkBranchInteractionReceiptV1,
  reconcileWorkEventPageV1,
  decodeWorkTaskGraphPageV2,
  decodeWorkSessionBindingV1,
  decodeWorkExecutionViewV1,
  decodeWorkExecutionTargetPageV1,
  decodeWorkExecutionSwitchOperationV1,
} from "../index";

const fixture = JSON.parse(
  readFileSync(
    new URL("../../../../fixtures/contracts/work_observation_v1.json", import.meta.url),
    "utf8",
  ),
) as unknown;

const taskGraphFixture = JSON.parse(
  readFileSync(
    new URL("../../../../fixtures/contracts/work_task_graph_v2.json", import.meta.url),
    "utf8",
  ),
) as unknown;

const criteriaPage = {
  schema_version: 1,
  basis: {
    work_id: "work-1",
    work_revision: 1,
    manifest_hash: `sha256:${"a".repeat(64)}`,
    member_count: 2,
  },
  cursor: { offset: 0 },
  next_cursor: { offset: 1 },
};

const criteriaProposalSummary = {
  work_id: "work-1",
  branch_id: "branch-1",
  proposal_id: "proposal-1",
  proposal_seq: 1,
  payload_hash: `sha256:${"c".repeat(64)}`,
  status: "pending",
  basis: {
    work_revision: 1,
    goal_revision: 1,
    branch_revision: 1,
    graph_revision: 1,
  },
  member_count: 1,
  source_kind: "model",
  proposed_at: "2026-08-01T00:00:00Z",
  expires_at: "2026-08-08T00:00:00Z",
} as const;

const criteriaProposalDetail = {
  schema_version: 1,
  proposal: criteriaProposalSummary,
  members: [
    {
      member_kind: "new",
      criterion_id: "tests-pass",
      definition: {
        kind: "test_check",
        statement: "Relevant tests pass.",
        command: "pnpm test",
      },
    },
  ],
  resolution: null,
} as const;

const criteriaProposalList = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
} as const;

function response(status: number, body: unknown): Response {
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: status === 200 ? "OK" : "Error",
    text: () => Promise.resolve(JSON.stringify(body)),
    json: () => Promise.resolve(body),
    headers: new Headers({ "content-type": "application/json" }),
  } as unknown as Response;
}

function textResponse(data: string, headers: Record<string, string>): Response {
  return {
    ok: true,
    status: 200,
    statusText: "OK",
    text: () => Promise.resolve(data),
    json: () => Promise.resolve(JSON.parse(data)),
    headers: new Headers(headers),
  } as unknown as Response;
}

function streamResponse(events: unknown[], done = false): Response {
  const encoder = new TextEncoder();
  const payload = events
    .map((event) => `data: ${JSON.stringify(event)}\n\n`)
    .join("");
  return {
    ok: true,
    status: 200,
    statusText: "OK",
    body: new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode(done ? payload + "data: [DONE]\n\n" : payload));
        controller.close();
      },
    }),
    headers: new Headers({ "content-type": "text/event-stream" }),
  } as unknown as Response;
}

let originalFetch: typeof globalThis.fetch;

beforeEach(() => {
  originalFetch = globalThis.fetch;
});

afterEach(() => {
  globalThis.fetch = originalFetch;
});

test("shared Rust/TypeScript fixture decodes with coherent causal sources", () => {
  const report = decodeWorkObservationReportV1(fixture);
  expect(report.schema_version).toBe(1);
  expect(report.overview.work_id).toBe("work-1");
  expect(report.source_revisions.map((source) => source.source)).toEqual([
    "work",
    "goal",
    "delivery_branch",
    "graph",
    "work_events",
  ]);
});

test("decoder rejects unknown fields and cross-source revision drift", () => {
  const unknownField = structuredClone(fixture) as Record<string, unknown>;
  unknownField.legacy_session_id = "session-1";
  expect(() => decodeWorkObservationReportV1(unknownField)).toThrow(
    "unsupported field set",
  );

  const drifted = structuredClone(fixture) as {
    as_of: { graph_revision: number };
  };
  drifted.as_of.graph_revision = 2;
  expect(() => decodeWorkObservationReportV1(drifted)).toThrow(
    "disagrees with the causal cursor",
  );

  const vacuousReady = structuredClone(fixture) as {
    overview: { delivery: { status: string } };
  };
  vacuousReady.overview.delivery.status = "ready_for_review";
  expect(() => decodeWorkObservationReportV1(vacuousReady)).toThrow(
    "disagrees",
  );

  const inventedCause = structuredClone(fixture) as {
    finding: { cause_code: string };
  };
  inventedCause.finding.cause_code = "current_subject_available";
  expect(() => decodeWorkObservationReportV1(inventedCause)).toThrow(
    "finding disagrees",
  );
});

const workCatalogPage = {
  schema_version: 1,
  entries: [
    {
      work_id: "work-2",
      goal: "Fix the failing checks.",
      work_revision: 2,
      delivery_branch_id: "branch-2",
      delivery_branch_revision: 2,
      graph_revision: 2,
      graph_item_count: 3,
      event_head: 4,
      delivery_branch_activity: "waiting",
      created_at: "2026-08-01T02:00:00.000002Z",
      last_activity_at: "2026-08-01T02:01:00.000000Z",
    },
    {
      work_id: "work-1",
      goal: "Ship a reliable change.",
      work_revision: 1,
      delivery_branch_id: "branch-1",
      delivery_branch_revision: 1,
      graph_revision: 1,
      graph_item_count: 1,
      event_head: 2,
      delivery_branch_activity: "working",
      created_at: "2026-08-01T02:00:00.000001Z",
      last_activity_at: "2026-08-01T02:00:00.000001Z",
    },
  ],
  next_cursor: {
    created_at: "2026-08-01T02:00:00.000001Z",
    work_id: "work-1",
  },
} as const;

test("listWorks sends a stable keyset cursor and decodes server-owned attention", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, workCatalogPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.listWorks({
      cursor: {
        created_at: "2026-08-01T03:00:00.000000Z",
        work_id: "work-3",
      },
      limit: 2,
    }),
  ).resolves.toEqual(workCatalogPage);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works?before_created_at=2026-08-01T03%3A00%3A00.000000Z&before_work_id=work-3&limit=2",
  );
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
  expect(init.cache).toBe("no-store");
});

test("listWorks binds every page to its exclusive creation cursor", async () => {
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const terminalReplay = { ...workCatalogPage, next_cursor: null };
  const fetchMock = vi.fn().mockImplementation(() => response(200, terminalReplay));
  globalThis.fetch = fetchMock;

  for (const cursor of [
    { created_at: "2026-08-01T02:00:00.0000020000Z", work_id: "work-2" },
    { created_at: "2026-08-01T02:00:00.000002999999Z", work_id: "work-2" },
    { created_at: "2026-08-01T02:00:00.000002Z", work_id: "work-1" },
    workCatalogPage.next_cursor,
  ]) {
    await expect(client.listWorks({ cursor })).rejects.toThrow("requested cursor");
  }
  for (const cursor of [
    { created_at: "2026-08-01T02:00:00.000002000Z", work_id: "work-3" },
    { created_at: "2026-08-01T02:00:00.000003Z", work_id: "work-1" },
  ]) {
    await expect(client.listWorks({ cursor })).resolves.toEqual(terminalReplay);
  }
});

test("listWorks checks the sent limit and cursor even if options are changed in flight", async () => {
  const fetchMock = vi.fn().mockImplementation(() => response(200, workCatalogPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const options = {
    cursor: { created_at: "2026-08-01T03:00:00Z", work_id: "work-3" },
    limit: 1,
  };
  const limited = client.listWorks(options);
  options.limit = 2;
  await expect(limited).rejects.toThrow("requested limit");

  options.cursor = { created_at: "2026-08-01T02:00:00.000002Z", work_id: "work-2" };
  const replay = client.listWorks(options);
  options.cursor.created_at = "2026-08-01T03:00:00Z";
  await expect(replay).rejects.toThrow("requested cursor");
  expect(fetchMock.mock.calls[1]?.[0]).toContain("before_created_at=2026-08-01T02%3A00%3A00.000002Z");

  const valid = client.listWorks(options);
  options.limit = 1;
  options.cursor.created_at = "2026-08-01T02:00:00.000002Z";
  await expect(valid).resolves.toEqual(workCatalogPage);
});

test("Work catalog compares equivalent fractional timestamps and accepts an empty final page", async () => {
  const sameInstant = structuredClone(workCatalogPage);
  sameInstant.entries[0]!.created_at = "2026-08-01T02:00:00.0000010000Z";
  expect(decodeWorkCatalogPageV1(sameInstant)).toEqual(sameInstant);
  sameInstant.entries.reverse();
  expect(() => decodeWorkCatalogPageV1(sameInstant)).toThrow("canonical creation order");

  const empty = { schema_version: 1, entries: [], next_cursor: null };
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, empty));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(client.listWorks({ cursor: workCatalogPage.next_cursor, limit: 1 }))
    .resolves.toEqual(empty);
});

test("Work catalog rejects invalid ordering and unbounded input", async () => {
  const unboundedDecisions = structuredClone(workCatalogPage);
  unboundedDecisions.entries[0]!.pending_decision_count = 9;
  expect(() => decodeWorkCatalogPageV1(unboundedDecisions)).toThrow(
    "unsupported field set",
  );

  const unknownActivity = structuredClone(workCatalogPage) as {
    entries: Array<{ delivery_branch_activity: string }>;
  };
  unknownActivity.entries[0]!.delivery_branch_activity = "probably_working";
  expect(() => decodeWorkCatalogPageV1(unknownActivity)).toThrow(
    "delivery_branch_activity",
  );

  const unsorted = structuredClone(workCatalogPage);
  unsorted.entries.reverse();
  expect(() => decodeWorkCatalogPageV1(unsorted)).toThrow("canonical creation order");

  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(client.listWorks({ limit: 51 })).rejects.toThrow("between 1 and 50");
  await expect(
    client.listWorks({
      cursor: { created_at: "yesterday", work_id: "work-1" },
    }),
  ).rejects.toThrow("RFC 3339 UTC");
  expect(fetchMock).not.toHaveBeenCalled();
});

const workAttachment = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  attachment_id: "attachment-1",
  attachment_epoch: 7,
  branch_revision: 4,
  mode: "read_only",
  sync: "current",
  control_basis: {
    writer_epoch: 8,
    canonical_root_hash: "a".repeat(64),
  },
  head: {
    completed_turn: 3,
    journal_event_seq: 9,
    conversation_seq: 6,
    canonical_root_hash: "a".repeat(64),
    projection_schema: 2,
    compaction_generation: 1,
    config_version_id: null,
  },
  attached_at: "2026-08-01T03:00:00Z",
  expires_at: "2026-08-01T03:15:00Z",
} as const;

test("attachWorkBranch establishes bounded read continuity without session identity", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, workAttachment));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.attachWorkBranch("work-1", "branch-1", {
      requestId: "open-1",
      surface: "web",
    }),
  ).resolves.toEqual(workAttachment);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/attachments",
  );
  expect(init.method).toBe("POST");
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "open-1",
    surface: "web",
  });
  expect(JSON.stringify(workAttachment)).not.toContain("session_id");
});

test("attachWorkBranch carries a stable Web client identity when provided", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, workAttachment));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.attachWorkBranch("work-1", "branch-1", {
      requestId: "open-1",
      clientId: "browser-a",
      surface: "web",
    }),
  ).resolves.toEqual(workAttachment);
  const [, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "open-1",
    client_id: "browser-a",
    surface: "web",
  });
});

test("detachWorkBranch releases only the exact attachment resource", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(204));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.detachWorkBranch("work-1", "branch-1", "attachment-1"),
  ).resolves.toBeUndefined();
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/attachments/attachment-1",
  );
  expect(init.method).toBe("DELETE");

  await expect(
    client.detachWorkBranch("work-1", "branch-1", "bad/attachment"),
  ).rejects.toThrow("canonical Work resource identity");
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

const controlOperation = {
  schema_version: 2,
  operation_id: "operation-1",
  work_id: "work-1",
  branch_id: "branch-1",
  attachment_id: "attachment-1",
  kind: "acquire_branch_control",
  state: "succeeded",
  outcome: "acquired",
  branch_revision: 4,
  control_basis: {
    writer_epoch: 8,
    canonical_root_hash: "a".repeat(64),
  },
  created_at: "2026-08-01T03:01:00Z",
  completed_at: "2026-08-01T03:01:00Z",
} as const;

const forkHead = {
  completed_turn: 2,
  journal_event_seq: 2,
  conversation_seq: 2,
  canonical_root_hash: "b".repeat(64),
  projection_schema: 2,
  compaction_generation: 0,
  config_version_id: null,
} as const;

const forkOperation = {
  schema_version: 1,
  operation_id: "fork-operation-1",
  work_id: "work-1",
  origin_branch_id: "branch-1",
  child_branch_id: "branch-alternative-1",
  fork_cursor: `sha256:${"c".repeat(64)}`,
  state: "succeeded",
  outcome: "created",
  origin_branch_revision: 4,
  created_at: "2026-08-01T03:02:00Z",
  completed_at: "2026-08-01T03:02:01Z",
} as const;

const deletionOperation = {
  schema_version: 1,
  operation_id: "deletion-operation-1",
  work_id: "work-1",
  branch_id: "branch-alternative-1",
  state: "succeeded",
  phase: "complete",
  outcome: "deleted",
  work_revision: 5,
  branch_revision: 2,
  created_at: "2026-08-01T03:03:00Z",
  completed_at: "2026-08-01T03:03:01Z",
} as const;

const forkMaterialization = [
  { dimension: "conversation", disposition: "shared" },
  { dimension: "goal", disposition: "shared" },
  { dimension: "task_graph", disposition: "shared" },
  { dimension: "checkpoint", disposition: "gap" },
  { dimension: "workspace", disposition: "gap" },
  { dimension: "artifacts", disposition: "gap" },
  { dimension: "transient_authority", disposition: "excluded" },
] as const;

const branchCatalog = {
  schema_version: 1,
  work_id: "work-1",
  work_revision: 4,
  delivery_branch_id: "branch-1",
  branches: [
    {
      branch_id: "branch-1",
      branch_revision: 4,
      is_delivery: true,
      origin_branch_id: null,
      fork_cursor: null,
      goal_revision_ref: 2,
      basis_graph_revision: 1,
      current_graph_revision: 5,
      materialization: null,
      created_at: "2026-08-01T03:00:00Z",
    },
    {
      branch_id: "branch-alternative-1",
      branch_revision: 1,
      is_delivery: false,
      origin_branch_id: "branch-1",
      fork_cursor: `sha256:${"c".repeat(64)}`,
      goal_revision_ref: 2,
      basis_graph_revision: 5,
      current_graph_revision: 5,
      materialization: forkMaterialization,
      created_at: "2026-08-01T03:02:01Z",
    },
  ],
} as const;

const branchComparison = {
  schema_version: 2,
  work_id: "work-1",
  work_revision: 4,
  directly_comparable: true,
  blockers: [],
  graph_relation: "same",
  subject_relation: "unavailable",
  left: {
    branch_id: "branch-1",
    branch_revision: 4,
    is_delivery: true,
    goal_revision_ref: 2,
    graph: {
      basis_revision: 1,
      current_revision: 5,
      manifest_hash: `sha256:${"e".repeat(64)}`,
      item_count: 3,
      edge_count: 2,
    },
    subject: null,
  },
  right: {
    branch_id: "branch-alternative-1",
    branch_revision: 1,
    is_delivery: false,
    goal_revision_ref: 2,
    graph: {
      basis_revision: 5,
      current_revision: 5,
      manifest_hash: `sha256:${"e".repeat(64)}`,
      item_count: 3,
      edge_count: 2,
    },
    subject: null,
  },
  coverage_gaps: ["change_details", "risks", "time_cost"],
} as const;

test("controlWorkBranch sends one sealed revision-pinned command", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(201, controlOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.controlWorkBranch("work-1", "branch-1", {
      requestId: "control-1",
      expectedBranchRevision: workAttachment.branch_revision,
      expectedControlBasis: workAttachment.control_basis,
      command: { kind: "acquire_branch_control", attachmentId: "attachment-1" },
    }),
  ).resolves.toEqual(controlOperation);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/control-operations",
  );
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "control-1",
    expected_branch_revision: 4,
    expected_writer_epoch: 8,
    expected_canonical_root_hash: "a".repeat(64),
    command: { kind: "acquire_branch_control", attachment_id: "attachment-1" },
  });
  expect(JSON.stringify(controlOperation)).not.toContain("session_id");
});

test("force takeover sends step-up proof only inside the sealed command", async () => {
  const forced = {
    ...controlOperation,
    operation_id: "operation-force",
    kind: "force_takeover",
    outcome: "taken_over",
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(201, forced));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.controlWorkBranch("work-1", "branch-1", {
      requestId: "control-force-1",
      expectedBranchRevision: workAttachment.branch_revision,
      expectedControlBasis: workAttachment.control_basis,
      command: {
        kind: "force_takeover",
        attachmentId: "attachment-1",
        reauthenticationProof: "step-up-proof",
      },
    }),
  ).resolves.toEqual(forced);
  const body = JSON.parse(String((fetchMock.mock.calls[0]?.[1] as RequestInit).body));
  expect(body.command).toEqual({
    kind: "force_takeover",
    attachment_id: "attachment-1",
    reauthentication_proof: "step-up-proof",
  });
  expect(JSON.stringify(forced)).not.toContain("step-up-proof");
});

test("reauthenticate returns one bounded purpose-bound proof", async () => {
  const proof = {
    proof: "opaque-step-up-proof",
    purpose: "session_forced_takeover",
    expires_in: 300,
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(200, proof));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.reauthenticate("correct horse battery staple", "session_forced_takeover"),
  ).resolves.toEqual(proof);
  expect(fetchMock.mock.calls[0]?.[0]).toBe("https://astra.example/auth/reauthenticate");
  expect(JSON.parse(String((fetchMock.mock.calls[0]?.[1] as RequestInit).body))).toEqual({
    password: "correct horse battery staple",
    purpose: "session_forced_takeover",
  });
});

test("Memoria reauthentication sends fresh evidence without a password", async () => {
  const proof = { proof: "rp_opaque", purpose: "device_trust", expires_in: 300 };
  const fetchMock = vi.fn().mockResolvedValue(response(200, proof));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const fresh = `msu_${"a".repeat(64)}`;
  await expect(client.reauthenticate({ memoriaProof: fresh }, "device_trust")).resolves.toEqual(proof);
  expect(JSON.parse(String(fetchMock.mock.calls[0][1].body))).toEqual({ memoria_proof: fresh, purpose: "device_trust" });
  await expect(client.reauthenticate({ memoriaProof: "stored-connection-key" }, "device_trust")).rejects.toThrow("fresh Memoria");
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

test("reauthentication discovery rejects unsafe verification URLs", async () => {
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  for (const verification_url of ["javascript:alert(1)", "http://remote.example/verify", "https://user:password@example.com/verify"]) {
    globalThis.fetch = vi.fn().mockResolvedValue(response(200, { method: "memoria", verification_url }));
    await expect(client.getReauthenticationOptions()).rejects.toThrow();
  }
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, { method: "memoria", verification_url: "https://thememoria.ai/astra/reauthenticate" }));
  await expect(client.getReauthenticationOptions()).resolves.toMatchObject({ method: "memoria" });
});

test("reauthenticate rejects a proof not bound to the requested purpose", async () => {
  globalThis.fetch = vi.fn().mockResolvedValue(
    response(200, {
      proof: "opaque-step-up-proof",
      purpose: "device_trust",
      expires_in: 300,
    }),
  );
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.reauthenticate("correct horse battery staple", "session_forced_takeover"),
  ).rejects.toThrow("reauthentication response is invalid");
});

test("Work control decoder accepts a bounded durable pending projection", () => {
  const pending = {
    ...controlOperation,
    operation_id: "operation-pending",
    kind: "force_takeover",
    state: "pending",
    outcome: "pending",
    progress: { phase: "awaiting_reauthentication", abortable: true },
    completed_at: null,
  } as const;
  expect(decodeWorkBranchControlOperationV2(pending)).toEqual(pending);

  expect(() =>
    decodeWorkBranchControlOperationV2({ ...pending, completed_at: controlOperation.completed_at }),
  ).toThrow("state and completion time disagree");
  const { progress: _, ...missingProgress } = pending;
  expect(() => decodeWorkBranchControlOperationV2(missingProgress)).toThrow(
    "work_control_operation.progress",
  );

  const aborted = {
    ...controlOperation,
    operation_id: "operation-aborted",
    kind: "force_takeover",
    state: "aborted",
    outcome: "aborted",
  } as const;
  expect(decodeWorkBranchControlOperationV2(aborted)).toEqual(aborted);
  expect(() =>
    decodeWorkBranchControlOperationV2({
      ...aborted,
      progress: { phase: "preparing", abortable: true },
    }),
  ).toThrow("progress is only valid while pending");
});

test("Work control decoder rejects contradictory terminal facts", () => {
  const contradictory = structuredClone(controlOperation);
  contradictory.state = "conflict";
  expect(() => decodeWorkBranchControlOperationV2(contradictory)).toThrow(
    "state and outcome disagree",
  );

  const badBasis = structuredClone(controlOperation);
  badBasis.control_basis.canonical_root_hash = "not-a-root";
  expect(() => decodeWorkBranchControlOperationV2(badBasis)).toThrow(
    "canonical SHA-256 hash",
  );
});

test("getWorkBranchControlOperation reads the exact durable resource", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, controlOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.getWorkBranchControlOperation("work-1", "branch-1", "operation-1"),
  ).resolves.toEqual(controlOperation);
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/control-operations/operation-1",
  );
});

test("abortWorkBranchControlOperation targets only the exact durable resource", async () => {
  const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.abortWorkBranchControlOperation("work-1", "branch-1", "operation-1"),
  ).resolves.toBeUndefined();
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/control-operations/operation-1",
  );
  expect((fetchMock.mock.calls[0]?.[1] as RequestInit).method).toBe("DELETE");
});

test("forkWorkBranch sends one exact committed cursor without internal session identity", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(201, forkOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.forkWorkBranch("work-1", "branch-1", {
      requestId: "fork-request-1",
      expectedBranchRevision: 4,
      committedCursor: forkHead,
    }),
  ).resolves.toEqual(forkOperation);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works/work-1/branches/branch-1/forks");
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "fork-request-1",
    expected_branch_revision: 4,
    committed_cursor: forkHead,
  });
  expect(String(init.body)).not.toContain("session_id");
});

test("Work fork decoder enforces terminal and pending fact consistency", () => {
  expect(decodeWorkBranchCreationOperationV1(forkOperation)).toEqual(forkOperation);
  const pending = {
    ...forkOperation,
    state: "pending",
    outcome: "pending",
    completed_at: null,
  } as const;
  expect(decodeWorkBranchCreationOperationV1(pending)).toEqual(pending);
  expect(() =>
    decodeWorkBranchCreationOperationV1({ ...pending, outcome: "created" }),
  ).toThrow("state and outcome disagree");
  expect(() =>
    decodeWorkBranchCreationOperationV1({ ...forkOperation, session_id: "internal" }),
  ).toThrow("unsupported field set");
});

test("forkWorkBranch rejects a non-canonical cursor before transport", async () => {
  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.forkWorkBranch("work-1", "branch-1", {
      requestId: "fork-request-invalid",
      expectedBranchRevision: 4,
      committedCursor: { ...forkHead, canonical_root_hash: "not-a-root" },
    }),
  ).rejects.toThrow("canonical SHA-256 root");
  expect(fetchMock).not.toHaveBeenCalled();
});

test("Work fork operation GET and DELETE target only the exact durable resource", async () => {
  const fetchMock = vi
    .fn()
    .mockResolvedValueOnce(response(200, forkOperation))
    .mockResolvedValueOnce(new Response(null, { status: 204 }));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.getWorkBranchForkOperation("work-1", "branch-1", "fork-operation-1"),
  ).resolves.toEqual(forkOperation);
  await expect(
    client.abortWorkBranchForkOperation("work-1", "branch-1", "fork-operation-1"),
  ).resolves.toBeUndefined();
  const expected =
    "https://astra.example/v1/works/work-1/branches/branch-1/forks/fork-operation-1";
  expect(fetchMock.mock.calls[0]?.[0]).toBe(expected);
  expect(fetchMock.mock.calls[1]?.[0]).toBe(expected);
  expect((fetchMock.mock.calls[1]?.[1] as RequestInit).method).toBe("DELETE");
});

test("branch deletion uses one revision-pinned durable operation", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, deletionOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.deleteWorkBranch("work-1", "branch-alternative-1", {
      requestId: "delete-request-1",
      expectedWorkRevision: 4,
      expectedBranchRevision: 1,
    }),
  ).resolves.toEqual(deletionOperation);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-alternative-1/deletion-operations",
  );
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "delete-request-1",
    expected_work_revision: 4,
    expected_branch_revision: 1,
  });
  expect(String(init.body)).not.toContain("session_id");
});

test("branch deletion decoder rejects contradictory or widened facts", () => {
  expect(decodeWorkBranchDeletionOperationV1(deletionOperation)).toEqual(
    deletionOperation,
  );
  const pending = {
    ...deletionOperation,
    state: "pending",
    phase: "session_cleanup",
    outcome: "pending",
    completed_at: null,
  } as const;
  expect(decodeWorkBranchDeletionOperationV1(pending)).toEqual(pending);
  expect(() =>
    decodeWorkBranchDeletionOperationV1({ ...pending, outcome: "deleted" }),
  ).toThrow("state, phase, and outcome disagree");
  expect(() =>
    decodeWorkBranchDeletionOperationV1({ ...deletionOperation, session_id: "internal" }),
  ).toThrow("unsupported field set");
  expect(() =>
    decodeWorkBranchDeletionOperationV1({
      ...deletionOperation,
      state: "unknown",
    }),
  ).toThrowError(TypeError);
});

test("getWorkBranchDeletionOperation observes the exact durable resource", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, deletionOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.getWorkBranchDeletionOperation(
      "work-1",
      "branch-alternative-1",
      "deletion-operation-1",
    ),
  ).resolves.toEqual(deletionOperation);
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-alternative-1/deletion-operations/deletion-operation-1",
  );
});

test("listWorkBranches reads the complete bounded active catalog", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, branchCatalog));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.listWorkBranches("work-1")).resolves.toEqual(branchCatalog);
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches",
  );
  expect(JSON.stringify(branchCatalog)).not.toContain("session_id");
});

test("getWorkBranchActivity reads one owner-scoped, identity-checked status", async () => {
  const activity = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    branch_revision: 3,
    event_head: 7,
    activity: "working",
    pause_cursor: null,
    observed_at: "2026-09-15T00:00:00Z",
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(200, activity));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.getWorkBranchActivity("work-1", "branch-1")).resolves.toEqual(activity);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works/work-1/branches/branch-1/activity");
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
  expect(init.cache).toBe("no-store");
  expect(JSON.stringify(activity)).not.toContain("session_id");

  await expect(client.getWorkBranchActivity("work-1", "../branch")).rejects.toThrow(
    "canonical Work resource identity",
  );
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

test("Work branch activity requires an opaque cursor only while paused", () => {
  const idle = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    branch_revision: 1,
    event_head: 1,
    activity: "idle",
    pause_cursor: null,
    observed_at: "2026-09-15T00:00:00Z",
  };
  const pauseCursor = `sha256:${"a".repeat(64)}`;
  const paused = { ...idle, activity: "paused", pause_cursor: pauseCursor };
  expect(decodeWorkBranchActivityResponseV1(paused)).toEqual(paused);
  expect(() =>
    decodeWorkBranchActivityResponseV1({ ...idle, activity: "running" }),
  ).toThrow("activity");
  expect(() =>
    decodeWorkBranchActivityResponseV1({ ...idle, activity: "paused" }),
  ).toThrow("pause_cursor");
  expect(() =>
    decodeWorkBranchActivityResponseV1({ ...idle, pause_cursor: pauseCursor }),
  ).toThrow("pause_cursor");
  expect(() =>
    decodeWorkBranchActivityResponseV1({ ...paused, pause_cursor: "run-1" }),
  ).toThrow("pause_cursor");
  expect(() =>
    decodeWorkBranchActivityResponseV1({ ...idle, session_id: "must-not-leak" }),
  ).toThrow("field set");
});

test("Work branch catalog rejects incomplete lineage and delivery contradictions", () => {
  expect(decodeWorkBranchCatalogV1(branchCatalog)).toEqual(branchCatalog);
  const incomplete = structuredClone(branchCatalog);
  incomplete.branches[1]!.fork_cursor = null;
  expect(() => decodeWorkBranchCatalogV1(incomplete)).toThrow("incomplete fork lineage");
  const contradictory = structuredClone(branchCatalog);
  contradictory.branches[1]!.is_delivery = true;
  expect(() => decodeWorkBranchCatalogV1(contradictory)).toThrow(
    "contradictory delivery branch identity",
  );
  const reordered = structuredClone(branchCatalog);
  reordered.branches[1]!.materialization!.reverse();
  expect(() => decodeWorkBranchCatalogV1(reordered)).toThrow(
    "canonical dimension order",
  );
});

test("compareWorkBranches sends exact identities and preserves explicit coverage gaps", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, branchComparison));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.compareWorkBranches("work-1", "branch-1", "branch-alternative-1"),
  ).resolves.toEqual(branchComparison);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works/work-1/branch-comparisons");
  expect(JSON.parse(String(init.body))).toEqual({
    left_branch_id: "branch-1",
    right_branch_id: "branch-alternative-1",
  });
});

test("Work branch comparison rejects contradictory and non-canonical facts", () => {
  expect(decodeWorkBranchComparisonReportV2(branchComparison)).toEqual(branchComparison);
  expect(() =>
    decodeWorkBranchComparisonReportV2({
      ...branchComparison,
      directly_comparable: false,
    }),
  ).toThrow("contradicts blockers");
  expect(() =>
    decodeWorkBranchComparisonReportV2({
      ...branchComparison,
      coverage_gaps: ["time_cost", "change_details"],
    }),
  ).toThrow("canonically ordered");
  expect(() =>
    decodeWorkBranchComparisonReportV2({
      ...branchComparison,
      graph_relation: "different",
    }),
  ).toThrow("contradicts graph facts");
  expect(() =>
    decodeWorkBranchComparisonReportV2({
      ...branchComparison,
      right: {
        ...branchComparison.right,
        graph: { ...branchComparison.right.graph, item_count: 4 },
      },
    }),
  ).toThrow("contradictory graph manifest counts");
});

test("selectWorkDeliveryBranch sends the complete comparison basis and seals its receipt", async () => {
  const receipt = {
    schema_version: 1,
    work_id: "work-1",
    request_id: "select-result-1",
    delivery_branch_id: "branch-alternative-1",
    work_revision: 5,
    branch_revision: 1,
    graph_revision: 5,
    outcome: "selected",
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(200, receipt));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.selectWorkDeliveryBranch("work-1", {
      requestId: "select-result-1",
      branchId: branchComparison.right.branch_id,
      expectedWorkRevision: branchComparison.work_revision,
      expectedBranchRevision: branchComparison.right.branch_revision,
      expectedGoalRevision: branchComparison.right.goal_revision_ref,
      expectedGraphRevision: branchComparison.right.graph.current_revision,
      expectedSubject: null,
    }),
  ).resolves.toEqual(receipt);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works/work-1/actions");
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "select-result-1",
    expected_work_revision: 4,
    action: {
      kind: "select_delivery_branch",
      branch_id: "branch-alternative-1",
      expected_branch_revision: 1,
      expected_goal_revision: 2,
      expected_graph_revision: 5,
      expected_subject: null,
    },
  });
  expect(decodeWorkDeliverySelectionReceiptV1(receipt)).toEqual(receipt);
  expect(() =>
    decodeWorkDeliverySelectionReceiptV1({ ...receipt, branch_id: "shadow" }),
  ).toThrow("unsupported field set");
});

test("branch retention uses a branch-scoped pinned command and seals transition revisions", async () => {
  const archived = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-alternative-1",
    request_id: "archive-branch-1",
    kind: "archive",
    work_revision: 5,
    branch_revision: 3,
    outcome: "applied",
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(200, archived));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.archiveWorkBranch("work-1", "branch-alternative-1", {
      requestId: "archive-branch-1",
      expectedWorkRevision: 4,
      expectedBranchRevision: 2,
    }),
  ).resolves.toEqual(archived);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-alternative-1/actions",
  );
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "archive-branch-1",
    expected_work_revision: 4,
    expected_branch_revision: 2,
    action: { kind: "archive" },
  });
  expect(decodeWorkBranchRetentionReceiptV1(archived)).toEqual(archived);

  fetchMock.mockResolvedValueOnce(
    response(200, { ...archived, work_revision: 4 }),
  );
  await expect(
    client.archiveWorkBranch("work-1", "branch-alternative-1", {
      requestId: "archive-branch-1",
      expectedWorkRevision: 4,
      expectedBranchRevision: 2,
    }),
  ).rejects.toThrow("receipt disagrees with the request");
  expect(() =>
    decodeWorkBranchRetentionReceiptV1({ ...archived, archived_at: "surprise" }),
  ).toThrow("unsupported field set");
});

const archivedBranchPage = {
  schema_version: 1,
  work_id: "work-1",
  work_revision: 9,
  branches: [
    {
      branch_id: "branch-2",
      branch_revision: 3,
      origin_branch_id: "branch-1",
      archived_at: "2026-08-02T02:00:00.000000Z",
      created_at: "2026-08-01T02:00:00.000000Z",
    },
    {
      branch_id: "branch-1",
      branch_revision: 4,
      origin_branch_id: null,
      archived_at: "2026-08-02T01:00:00.000000Z",
      created_at: "2026-07-31T02:00:00.000000Z",
    },
  ],
  next_cursor: {
    archived_at: "2026-08-02T01:00:00.000000Z",
    branch_id: "branch-1",
  },
} as const;

test("archived branch history is cursor-bounded and canonically ordered", async () => {
  const page = archivedBranchPage;
  const fetchMock = vi.fn().mockResolvedValue(response(200, page));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.listArchivedWorkBranches("work-1", {
      before: {
        archived_at: "2026-08-03T00:00:00.000000Z",
        branch_id: "branch-9",
      },
      limit: 2,
    }),
  ).resolves.toEqual(page);
  expect(fetchMock.mock.calls[0]![0]).toBe(
    "https://astra.example/v1/works/work-1/branches/archived" +
      "?before_archived_at=2026-08-03T00%3A00%3A00.000000Z&before_branch_id=branch-9&limit=2",
  );
  expect(decodeWorkArchivedBranchPageV1(page)).toEqual(page);
  expect(() =>
    decodeWorkArchivedBranchPageV1({
      ...page,
      branches: [...page.branches].reverse(),
    }),
  ).toThrow("canonical archive order");
  expect(() =>
    decodeWorkArchivedBranchPageV1({ ...page, next_cursor: null }),
  ).not.toThrow();
  expect(() =>
    decodeWorkArchivedBranchPageV1({
      ...page,
      next_cursor: { ...page.next_cursor, branch_id: "branch-2" },
    }),
  ).toThrow("does not seal the last branch");
});

test("archived history rejects a repeated terminal page and accepts an empty tail", async () => {
  const terminalReplay = { ...archivedBranchPage, next_cursor: null };
  const empty = { ...archivedBranchPage, branches: [], next_cursor: null };
  globalThis.fetch = vi.fn()
    .mockResolvedValueOnce(response(200, archivedBranchPage))
    .mockResolvedValueOnce(response(200, terminalReplay))
    .mockResolvedValueOnce(response(200, empty));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const first = await client.listArchivedWorkBranches("work-1");
  const options = { before: first.next_cursor!, limit: 2 };
  await expect(client.listArchivedWorkBranches("work-1", options)).rejects.toThrow("requested cursor");
  await expect(client.listArchivedWorkBranches("work-1", options)).resolves.toEqual(empty);
});

test.each([
  ["2026-08-02T01:00:00Z", "branch-2", false],
  ["2026-08-02T01:00:00.0000000000Z", "branch-2", false],
  ["2026-08-02T01:00:00Z", "branch-1", true],
  ["2026-08-02T01:00:00.000001Z", "branch-0", false],
  ["2026-08-02T00:59:59.999999Z", "branch-9", true],
] as const)("archived history binds %s and %s to the sent cursor", async (archived_at, branch_id, valid) => {
  const page = {
    ...archivedBranchPage,
    branches: [{ ...archivedBranchPage.branches[1], archived_at, branch_id }],
    next_cursor: null,
  };
  const fetchMock = vi.fn().mockResolvedValue(response(200, page));
  globalThis.fetch = fetchMock;
  const before = { archived_at: "2026-08-02T01:00:00.0000009999Z", branch_id: "branch-2" };
  const pending = new AstraClient({ baseUrl: "https://astra.example" })
    .listArchivedWorkBranches("work-1", { before, limit: 1 });
  before.archived_at = "2026-08-03T00:00:00Z";
  before.branch_id = "branch-9";
  if (valid) await expect(pending).resolves.toEqual(page);
  else await expect(pending).rejects.toThrow("requested cursor");
  expect(fetchMock.mock.calls[0]?.[0]).toContain("before_branch_id=branch-2");
});

test("archived history enforces the sent limit and canonical fractional ordering", async () => {
  const fetchMock = vi.fn().mockImplementation(() => response(200, archivedBranchPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const options = { limit: 1 };
  const limited = client.listArchivedWorkBranches("work-1", options);
  options.limit = 2;
  await expect(limited).rejects.toThrow("requested limit");
  const valid = client.listArchivedWorkBranches("work-1", options);
  options.limit = 1;
  await expect(valid).resolves.toEqual(archivedBranchPage);

  const sameInstant = {
    ...archivedBranchPage,
    branches: [
      { ...archivedBranchPage.branches[0], archived_at: "2026-08-02T01:00:00.0000000000Z" },
      archivedBranchPage.branches[1],
    ],
    next_cursor: null,
  };
  expect(decodeWorkArchivedBranchPageV1(sameInstant)).toEqual(sameInstant);
  expect(() => decodeWorkArchivedBranchPageV1({
    ...sameInstant, branches: [...sameInstant.branches].reverse(),
  })).toThrow("canonical archive order");
});

const transcriptHead = {
  completed_turn: 2,
  journal_event_seq: 2,
  conversation_seq: 2,
  canonical_root_hash: "b".repeat(64),
  projection_schema: 2,
  compaction_generation: 0,
  config_version_id: null,
} as const;

const transcriptPage = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  sync: "current",
  canonical_head: transcriptHead,
  transcript_cursor: transcriptHead,
  items: [
    {
      item_seq: 7,
      committed_turn: 2,
      role: "user",
      content: "continue",
      content_truncated: false,
      payload: null,
      payload_omitted: false,
      content_hash: "c".repeat(64),
      created_at: "2026-08-01T03:00:00.000000Z",
    },
  ],
  next_before_item_seq: 7,
  has_more: true,
} as const;

test("getWorkBranchTranscript reads one bounded committed page", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, transcriptPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", {
      beforeItemSeq: 9,
      limit: 50,
    }),
  ).resolves.toEqual(transcriptPage);
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/transcript?before_item_seq=9&limit=50",
  );
  expect(JSON.stringify(transcriptPage)).not.toContain("session_id");
});

test("getWorkBranchTranscript rejects a repeated page when loading earlier history", async () => {
  globalThis.fetch = vi.fn().mockImplementation(() => Promise.resolve(response(200, transcriptPage)));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const first = await client.getWorkBranchTranscript("work-1", "branch-1");

  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", {
      beforeItemSeq: first.next_before_item_seq!,
    }),
  ).rejects.toThrow("beforeItemSeq");
});

const finalTranscriptPage = {
  ...transcriptPage,
  items: [...transcriptPage.items, { ...transcriptPage.items[0], item_seq: 9 }],
  next_before_item_seq: null,
  has_more: false,
};

test("getWorkBranchTranscript rejects a final page crossing the exclusive cursor", async () => {
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, finalTranscriptPage));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", { beforeItemSeq: 8 }),
  ).rejects.toThrow("beforeItemSeq");
});

test("getWorkBranchTranscript enforces the caller's page limit", async () => {
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, finalTranscriptPage));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", { limit: 1 }),
  ).rejects.toThrow("limit");
});

test("getWorkBranchTranscript accepts a full page with nonconsecutive sequence numbers", async () => {
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, finalTranscriptPage));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", { beforeItemSeq: 10, limit: 2 }),
  ).resolves.toEqual(finalTranscriptPage);
});

test("getWorkBranchTranscript accepts an empty page at the beginning", async () => {
  const empty = { ...transcriptPage, items: [], next_before_item_seq: null, has_more: false };
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, empty));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.getWorkBranchTranscript("work-1", "branch-1", { beforeItemSeq: 1, limit: 1 }),
  ).resolves.toEqual(empty);
});

test("Work transcript decoder fails closed on incoherent causal or pagination facts", () => {
  const stale = structuredClone(transcriptPage);
  stale.sync = "projection_stale";
  stale.canonical_head = {
    ...stale.canonical_head,
    completed_turn: 3,
    journal_event_seq: 3,
    conversation_seq: 3,
    canonical_root_hash: "d".repeat(64),
  };
  expect(decodeWorkTranscriptPageV1(stale).sync).toBe("projection_stale");

  const falseCurrent = structuredClone(stale);
  falseCurrent.sync = "current";
  expect(() => decodeWorkTranscriptPageV1(falseCurrent)).toThrow("current heads disagree");

  const uncommitted = structuredClone(transcriptPage);
  uncommitted.items[0].committed_turn = 3;
  expect(() => decodeWorkTranscriptPageV1(uncommitted)).toThrow("exceed the transcript cursor");

  const incoherentPage = structuredClone(transcriptPage);
  incoherentPage.next_before_item_seq = 8;
  expect(() => decodeWorkTranscriptPageV1(incoherentPage)).toThrow("pagination cursor");
});

test("Work attachment rejects malformed continuity and request identities", async () => {
  const internalIdentity = structuredClone(workAttachment) as Record<string, unknown>;
  internalIdentity.session_id = "internal-session";
  expect(() => decodeWorkBranchAttachmentV1(internalIdentity)).toThrow(
    "unsupported field set",
  );

  const malformedHead = structuredClone(workAttachment);
  malformedHead.head.canonical_root_hash = "not-a-root";
  expect(() => decodeWorkBranchAttachmentV1(malformedHead)).toThrow(
    "canonical SHA-256 root",
  );

  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.attachWorkBranch("work-1", "branch-1", {
      requestId: "bad\nrequest",
      surface: "web",
    }),
  ).rejects.toThrow("control-free");
  await expect(
    client.attachWorkBranch("work-1", "branch-1", {
      requestId: "open-1",
      clientId: "other browser",
      surface: "web",
    }),
  ).rejects.toThrow("canonical");
  expect(fetchMock).not.toHaveBeenCalled();
});

test("createWork sends one strict idempotent Start Work command", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(201, fixture));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({
    baseUrl: "https://astra.example",
    accessToken: "token",
  });

  const report = await client.createWork({
    requestId: "start-work-1",
    goal: "Ship the typed Work creation boundary.",
  });
  expect(report.overview.work_id).toBe("work-1");
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works");
  expect(init.method).toBe("POST");
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "start-work-1",
    goal: "Ship the typed Work creation boundary.",
  });
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
});

test("createWork rejects ambiguous identity and oversized goals before transport", async () => {
  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.createWork({ requestId: "", goal: "A real goal", }),
  ).rejects.toThrow("requestId");
  await expect(
    client.createWork({ requestId: "bad\u0085request", goal: "A real goal", }),
  ).rejects.toThrow("requestId");
  await expect(
    client.createWork({ requestId: "界".repeat(86), goal: "A real goal", }),
  ).rejects.toThrow("256 UTF-8 bytes");
  await expect(
    client.createWork({ requestId: "start-work-1", goal: "x".repeat(8193), }),
  ).rejects.toThrow("8192 UTF-8 bytes");
  expect(fetchMock).not.toHaveBeenCalled();
});

test("getWorkOverview sends the exact major and returns the strict projection", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, fixture));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({
    baseUrl: "https://astra.example",
    accessToken: "token",
  });

  const report = await client.getWorkOverview("work.a");
  expect(report.overview.work_id).toBe("work-1");
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe("https://astra.example/v1/works/work.a");
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
});

test("getWorkOverview rejects path-ambiguous identity before transport", async () => {
  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.getWorkOverview("work/a")).rejects.toThrow(
    "canonical Work resource identity",
  );
  expect(fetchMock).not.toHaveBeenCalled();
});

test("typed Work API errors survive the generic HTTP boundary", async () => {
  globalThis.fetch = vi.fn().mockResolvedValue(
    response(426, {
      code: "unsupported_client_version",
      category: "version",
      retryable: false,
      action_hints: ["upgrade_client"],
    }),
  );
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.getWorkOverview("work-1")).rejects.toMatchObject({
    status: 426,
    code: "unsupported_client_version",
    category: "version",
    retryable: false,
    actionHints: ["upgrade_client"],
  } satisfies Partial<AstraApiError>);
});

test("listWorkEvents preserves the exact bounded cursor query", async () => {
  const page = {
    schema_version: 1,
    work_id: "work-1",
    requested_after_event_seq: 1,
    next_after_event_seq: 2,
    event_head: 2,
    retained_from_event_seq: 1,
    coverage: "complete",
    has_more: false,
    events: [
      {
        event_seq: 2,
        branch_id: "branch-1",
        kind: "graph_replaced",
        work_revision: null,
        goal_revision: null,
        branch_revision: null,
        graph_revision: 1,
        source_ref: "proposal-2",
        created_at: "2026-08-01T01:02:03Z",
      },
    ],
  };
  const fetchMock = vi.fn().mockResolvedValue(response(200, page));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(
    client.listWorkEvents("work-1", { afterEventSeq: 1, limit: 10 }),
  ).resolves.toEqual(page);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/events?after_event_seq=1&limit=10",
  );
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
});

test("event-page decoder rejects gaps and client rejects unbounded limits", async () => {
  const malformed = {
    schema_version: 1,
    work_id: "work-1",
    requested_after_event_seq: null,
    next_after_event_seq: 2,
    event_head: 2,
    retained_from_event_seq: 1,
    coverage: "complete",
    has_more: false,
    events: [
      {
        event_seq: 2,
        branch_id: null,
        kind: "work_created",
        work_revision: 1,
        goal_revision: 1,
        branch_revision: 1,
        graph_revision: 1,
        source_ref: "intent-1",
        created_at: "2026-08-01T01:02:03Z",
      },
    ],
  };
  expect(() => decodeWorkEventPageV1(malformed)).toThrow("sequence gap");

  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(client.listWorkEvents("work-1", { limit: 101 })).rejects.toThrow(
    "between 1 and 100",
  );
  expect(fetchMock).not.toHaveBeenCalled();
});

test("Work event reconciliation is contiguous, duplicate-safe, and fail-closed", () => {
  const event = (event_seq: number) => ({
    event_seq,
    branch_id: "branch-1",
    kind: "graph_replaced" as const,
    work_revision: null,
    goal_revision: null,
    branch_revision: null,
    graph_revision: 1,
    source_ref: `proposal-${event_seq}`,
    created_at: "2026-08-01T01:02:03Z",
  });
  const page = (overrides: Partial<WorkEventPageV1> = {}): WorkEventPageV1 => ({
    schema_version: 1,
    work_id: "work-1",
    requested_after_event_seq: 2,
    next_after_event_seq: 4,
    event_head: 4,
    retained_from_event_seq: 1,
    coverage: "complete",
    has_more: false,
    events: [event(3), event(4)],
    ...overrides,
  });
  const cursor = {
    work_id: "work-1",
    applied_through_event_seq: 2,
  };

  expect(reconcileWorkEventPageV1(cursor, page())).toEqual({
    kind: "applied",
    cursor: { work_id: "work-1", applied_through_event_seq: 4 },
    events: [event(3), event(4)],
    at_head: true,
  });
  expect(
    reconcileWorkEventPageV1(
      { work_id: "work-1", applied_through_event_seq: 4 },
      page(),
    ),
  ).toEqual({
    kind: "duplicate",
    cursor: { work_id: "work-1", applied_through_event_seq: 4 },
    at_head: true,
  });

  expect(
    reconcileWorkEventPageV1(
      cursor,
      page({
        requested_after_event_seq: 3,
        next_after_event_seq: 4,
        events: [event(4)],
      }),
    ),
  ).toEqual({
    kind: "gap",
    cursor,
    expected_after_event_seq: 2,
    observed_after_event_seq: 3,
  });

  expect(
    reconcileWorkEventPageV1(
      cursor,
      page({
        requested_after_event_seq: 2,
        retained_from_event_seq: 4,
        coverage: "expired",
        next_after_event_seq: 4,
        events: [event(4)],
      }),
    ),
  ).toEqual({
    kind: "expired",
    cursor,
    retained_from_event_seq: 4,
    event_head: 4,
  });

  expect(() =>
    reconcileWorkEventPageV1(
      { work_id: "work-2", applied_through_event_seq: 2 },
      page(),
    ),
  ).toThrow("different reconcile cursor");
});

function pagedWorkEventResponse(
  requested: number,
  head: number,
  retained: number,
  sequences: number[],
): WorkEventPageV1 {
  const next = sequences.at(-1) ?? requested;
  return {
    schema_version: 1,
    work_id: "work-1",
    requested_after_event_seq: requested,
    next_after_event_seq: next,
    event_head: head,
    retained_from_event_seq: retained,
    coverage: requested < retained - 1 ? "expired" : "complete",
    has_more: next < head,
    events: sequences.map((event_seq) => ({
      event_seq,
      branch_id: "branch-1",
      kind: "graph_replaced",
      work_revision: null,
      goal_revision: null,
      branch_revision: null,
      graph_revision: 1,
      source_ref: `proposal-${event_seq}`,
      created_at: "2026-08-01T01:02:03Z",
    })),
  };
}

test.each([
  { reason: "stalls the cursor", sequences: [] },
  { reason: "reaches the head", sequences: [3] },
  { reason: "exceeds the head", sequences: [3, 4] },
])("listWorkEvents rejects a non-final page that $reason", async ({ sequences }) => {
  const page = { ...pagedWorkEventResponse(2, 3, 1, sequences), has_more: true };
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, page));
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.listWorkEvents("work-1", { afterEventSeq: 2 })).rejects.toThrow(
    "cursor and event tail disagree",
  );
});

test("listWorkEvents accepts an empty final poll at the event head", async () => {
  const page = pagedWorkEventResponse(3, 3, 1, []);
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, page));
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.listWorkEvents("work-1", { afterEventSeq: 3 })).resolves.toEqual(page);
});

test("listWorkEvents enforces the limit actually sent, not a later mutation", async () => {
  const page = pagedWorkEventResponse(2, 4, 1, [3, 4]);
  const fetchMock = vi.fn().mockImplementation(() => response(200, page));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const options = { afterEventSeq: 2, limit: 1 };
  const limited = client.listWorkEvents("work-1", options);
  options.limit = 2;
  options.afterEventSeq = 3;
  await expect(limited).rejects.toThrow("requested limit");
  expect(fetchMock.mock.calls[0]?.[0]).toContain("after_event_seq=2&limit=1");

  options.afterEventSeq = 2;
  const valid = client.listWorkEvents("work-1", options);
  options.limit = 1;
  options.afterEventSeq = 3;
  await expect(valid).resolves.toEqual(page);
});

test("listWorkEvents rejects a stale page returned for the next poll", async () => {
  const page = pagedWorkEventResponse(2, 4, 1, [3]);
  const fetchMock = vi.fn()
    .mockResolvedValueOnce(response(200, page))
    .mockResolvedValueOnce(response(200, page));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  const first = await client.listWorkEvents("work-1", { afterEventSeq: 2 });
  expect(first.next_after_event_seq).toBe(3);
  await expect(client.listWorkEvents("work-1", { afterEventSeq: 3 })).rejects.toThrow(
    "cursor does not match the request",
  );
  expect(fetchMock).toHaveBeenNthCalledWith(
    2, expect.stringContaining("after_event_seq=3"), expect.anything(),
  );
});

test("listWorkEvents rejects a retention floor above the event head", async () => {
  const page = pagedWorkEventResponse(3, 3, 5, []);
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, page));
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.listWorkEvents("work-1", { afterEventSeq: 3 })).rejects.toThrow(
    "retained_from_event_seq must not exceed event_head",
  );
});

test("overlapping Work polls apply only fresh events and do not regress on late replies", async () => {
  const first = pagedWorkEventResponse(2, 4, 1, [3, 4]);
  const overlap = pagedWorkEventResponse(2, 6, 1, [3, 4, 5]);
  const final = pagedWorkEventResponse(5, 6, 1, [6]);
  globalThis.fetch = vi.fn()
    .mockResolvedValueOnce(response(200, first))
    .mockResolvedValueOnce(response(200, overlap))
    .mockResolvedValueOnce(response(200, final));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const poll = (afterEventSeq: number) => client.listWorkEvents("work-1", { afterEventSeq });

  const start = { work_id: "work-1", applied_through_event_seq: 2 };
  const firstPage = await poll(2);
  const firstResult = reconcileWorkEventPageV1(start, firstPage);
  expect(firstResult).toMatchObject({ kind: "applied", at_head: true });

  const overlapping = reconcileWorkEventPageV1(firstResult.cursor, await poll(2));
  expect(overlapping).toEqual({
    kind: "applied",
    cursor: { work_id: "work-1", applied_through_event_seq: 5 },
    events: overlap.events.slice(2),
    at_head: false,
  });

  expect(reconcileWorkEventPageV1(overlapping.cursor, firstPage)).toEqual({
    kind: "duplicate",
    cursor: overlapping.cursor,
    at_head: false,
  });
  expect(reconcileWorkEventPageV1(overlapping.cursor, await poll(5))).toEqual({
    kind: "applied",
    cursor: { work_id: "work-1", applied_through_event_seq: 6 },
    events: final.events,
    at_head: true,
  });
});

test("an expired request only prevents resume when the consumer missed retained events", async () => {
  const page = pagedWorkEventResponse(1, 6, 4, [4, 5, 6]);
  globalThis.fetch = vi.fn().mockResolvedValue(response(200, page));
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const decoded = await client.listWorkEvents("work-1", { afterEventSeq: 1 });
  const stale = { work_id: "work-1", applied_through_event_seq: 2 };

  expect(reconcileWorkEventPageV1(stale, decoded)).toEqual({
    kind: "expired",
    cursor: stale,
    retained_from_event_seq: 4,
    event_head: 6,
  });
  expect(reconcileWorkEventPageV1({ ...stale, applied_through_event_seq: 3 }, decoded)).toEqual({
    kind: "applied",
    cursor: { work_id: "work-1", applied_through_event_seq: 6 },
    events: page.events,
    at_head: true,
  });
});

const taskGraphPage = {
  schema_version: 2,
  scope: "declared_work",
  basis: {
    work_id: "work-1",
    work_revision: 1,
    goal_revision: 1,
    goal: "Ship a proven feature.",
    branch_id: "branch-1",
    branch_revision: 2,
    branch_goal_revision: 1,
    branch_basis_graph_revision: 1,
    graph_revision: 2,
    graph_item_count: 2,
    graph_edge_count: 1,
    graph_manifest_hash: `sha256:${"b".repeat(64)}`,
  },
  cursor: { graph_revision: 2, item_offset: 0, dependency_offset: 0 },
  next_cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
  items: {
    offset: 0,
    limit: 1,
    total: 2,
    entries: [
      {
        item_id: "root",
        revision: 1,
        kind: "milestone",
        objective: "Ship a proven feature.",
        expected_result: "The result is reviewable.",
        declaration_state: "active",
        execution: { status: "not_started", terminal: false, run: null },
        delivery: {
          status: "unreported",
          summary: null,
          blocker_kind: null,
          unavailable_capabilities: [],
        },
      },
    ],
  },
  dependencies: {
    offset: 0,
    limit: 1,
    total: 1,
    entries: [
      {
        predecessor_item_id: "root",
        successor_item_id: "implementation",
        kind: "dependency",
      },
    ],
  },
};

test("getWorkSessionBinding bootstraps exact public Work identity", async () => {
  const binding = {
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    graph_revision: 2,
  } as const;
  const fetchMock = vi.fn().mockResolvedValue(response(200, binding));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.getWorkSessionBinding("session-1")).resolves.toEqual(binding);
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/session-bindings/session-1",
  );
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );

  await expect(client.getWorkSessionBinding("../session")).rejects.toThrow(
    "canonical Work binding identity",
  );
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

test("Work session binding decoder rejects drift instead of guessing", () => {
  expect(() =>
    decodeWorkSessionBindingV1({
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-1",
      graph_revision: 0,
    }),
  ).toThrow("graph_revision");
  expect(() =>
    decodeWorkSessionBindingV1({
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-1",
      graph_revision: 1,
      session_id: "must-not-leak",
    }),
  ).toThrow("field set");
});

test("getWorkTaskGraph reads one revision-pinned bounded branch page", async () => {
  const fetchMock = vi.fn().mockResolvedValue(response(200, taskGraphPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  const page = await client.getWorkTaskGraph("work-1", "branch-1", {
    itemLimit: 1,
    dependencyLimit: 1,
  });

  expect(page.next_cursor).toEqual({
    graph_revision: 2,
    item_offset: 1,
    dependency_offset: 1,
  });
  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/task-graph?item_limit=1&dependency_limit=1",
  );
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
  expect(JSON.stringify(page)).not.toContain("session");
});

test.each([
  { itemLimit: 1, dependencyLimit: 2 },
  { itemLimit: 2, dependencyLimit: 1 },
])("getWorkTaskGraph enforces the independent sent limits %o", async (limits) => {
  const page = structuredClone(taskGraphPage);
  page.items.total = page.basis.graph_item_count = 3;
  page.dependencies.total = page.basis.graph_edge_count = 2;
  page.items.limit = page.dependencies.limit = 2;
  page.items.entries.unshift({ ...page.items.entries[0]!, item_id: "implementation" });
  page.dependencies.entries.push({ ...page.dependencies.entries[0]!, successor_item_id: "second" });
  page.next_cursor = { graph_revision: 2, item_offset: 2, dependency_offset: 2 };
  const fetchMock = vi.fn().mockImplementation(() => response(200, page));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const options = { ...limits };
  const limited = client.getWorkTaskGraph("work-1", "branch-1", options);
  options.itemLimit = options.dependencyLimit = 2;
  await expect(limited).rejects.toThrow("limit");
  await expect(client.getWorkTaskGraph("work-1", "branch-1", options)).resolves.toEqual(page);
});

test("getWorkTaskGraph snapshots its pinned cursor", async () => {
  const fetchMock = vi.fn().mockImplementation(() => response(200, taskGraphPage));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const cursor = { ...taskGraphPage.cursor };
  const pending = client.getWorkTaskGraph("work-1", "branch-1", { cursor });
  Object.assign(cursor, taskGraphPage.next_cursor);
  await expect(pending).resolves.toEqual(taskGraphPage);
  expect(fetchMock.mock.calls[0]?.[0]).toContain("graph_revision=2&item_offset=0&dependency_offset=0");
});

test("shared Rust/TypeScript Task Graph v2 fixture preserves typed delivery", () => {
  const page = decodeWorkTaskGraphPageV2(taskGraphFixture);
  expect(page.items.entries[0]?.delivery).toEqual({
    status: "delivered",
    summary: "migration applied",
    blocker_kind: null,
    unavailable_capabilities: [],
  });
  expect(page.items.entries[0]?.execution.run).toMatchObject({
    run_id: "run-1",
    attempt_id: "attempt-1",
  });
});

test("getWorkTaskGraph forwards the complete pinned continuation cursor", async () => {
  const terminal = {
    ...structuredClone(taskGraphPage),
    cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
    next_cursor: null,
    items: {
      ...structuredClone(taskGraphPage.items),
      offset: 1,
      entries: [
        {
          item_id: "implementation",
          revision: 1,
          kind: "task",
          objective: "Implement the feature.",
          expected_result: "The implementation is reviewable.",
          declaration_state: "active",
          execution: {
            status: "completed",
            terminal: true,
            run: {
              run_id: "run-1",
              attempt_id: "run-1",
              graph_revision: 2,
              run_generation: 1,
              last_event_idx: 3,
              updated_at: "2026-08-01T12:00:00.000000Z",
            },
          },
          delivery: {
            status: "delivered",
            summary: "The implementation is ready for verification.",
            blocker_kind: null,
            unavailable_capabilities: [],
          },
        },
      ],
    },
    dependencies: {
      ...structuredClone(taskGraphPage.dependencies),
      offset: 1,
      entries: [],
    },
  };
  const fetchMock = vi.fn().mockResolvedValue(response(200, terminal));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  const page = await client.getWorkTaskGraph("work-1", "branch-1", {
    cursor: { graph_revision: 2, item_offset: 1, dependency_offset: 1 },
  });

  expect(page.next_cursor).toBeNull();
  expect(fetchMock.mock.calls[0]?.[0]).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/task-graph?graph_revision=2&item_offset=1&dependency_offset=1",
  );
});

test("Task Graph boundary rejects torn cursors and malformed pages before use", async () => {
  const blocked = structuredClone(taskGraphPage);
  blocked.items.entries[0].delivery = {
    status: "blocked",
    summary: "The remote capability is unavailable.",
    blocker_kind: "capability_unavailable",
    unavailable_capabilities: ["web_fetch"],
  };
  expect(decodeWorkTaskGraphPageV2(blocked).items.entries[0]?.delivery).toEqual(
    blocked.items.entries[0].delivery,
  );

  const missingDelivery = structuredClone(taskGraphPage);
  delete (missingDelivery.items.entries[0] as { delivery?: unknown }).delivery;
  expect(() => decodeWorkTaskGraphPageV2(missingDelivery)).toThrow("field set");

  const wrongNext = structuredClone(taskGraphPage);
  wrongNext.next_cursor.item_offset = 2;
  expect(() => decodeWorkTaskGraphPageV2(wrongNext)).toThrow("next_cursor");

  const unknown = structuredClone(taskGraphPage) as Record<string, unknown>;
  unknown.execution_summary = { status: "completed" };
  expect(() => decodeWorkTaskGraphPageV2(unknown)).toThrow("field set");

  const oversized = structuredClone(taskGraphPage);
  oversized.items.limit = 9;
  expect(() => decodeWorkTaskGraphPageV2(oversized)).toThrow("between 0 and 8");

  const falseCompletion = structuredClone(taskGraphPage);
  (falseCompletion.items.entries[0] as { execution: unknown }).execution = {
    status: "completed",
    terminal: true,
    run: null,
  };
  expect(() => decodeWorkTaskGraphPageV2(falseCompletion)).toThrow("run presence");

  const mismatchedAttempt = structuredClone(taskGraphPage);
  (mismatchedAttempt.items.entries[0] as { execution: unknown }).execution = {
    status: "running",
    terminal: false,
    run: {
      run_id: "run-1",
      attempt_id: "attempt-2",
      graph_revision: 3,
      run_generation: 0,
      last_event_idx: -1,
      updated_at: "2026-08-01T12:00:00Z",
    },
  };
  expect(() => decodeWorkTaskGraphPageV2(mismatchedAttempt)).toThrow("root item attempt");

  const inferredVerification = structuredClone(taskGraphPage);
  (inferredVerification.items.entries[0] as { verification: unknown }).verification = {
    status: "evidence_available",
    latest_check: null,
  };
  expect(() => decodeWorkTaskGraphPageV2(inferredVerification)).toThrow(
    "unsupported field set",
  );

  const incoherentDelivery = structuredClone(taskGraphPage);
  (incoherentDelivery.items.entries[0] as { delivery: unknown }).delivery = {
    status: "blocked",
    summary: "The required capability is unavailable.",
    blocker_kind: "capability_unavailable",
    unavailable_capabilities: [],
  };
  expect(() => decodeWorkTaskGraphPageV2(incoherentDelivery)).toThrow(
    "delivery facts are incoherent",
  );

  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  await expect(
    client.getWorkTaskGraph("work-1", "branch-1", {
      cursor: { graph_revision: 0, item_offset: 0, dependency_offset: 0 },
    }),
  ).rejects.toThrow("cursor");
  await expect(
    client.getWorkTaskGraph("work-1", "branch-1", { itemLimit: 9 }),
  ).rejects.toThrow("between 1 and 8");
  expect(fetchMock).not.toHaveBeenCalled();
});

test("Work receipts require the requested identity and an explicit completion contract", () => {
  const expected = { workId: "work-1", branchId: "branch-1" };
  const start = { type: "work_turn_started", schema_version: 2, work_id: "work-1", branch_id: "branch-1", run_id: "run-1" };
  expect(() => decodeWorkTurnStreamEventV2(start, expected)).toThrow(TypeError);
  const receipt = { ...start, requires_turn_complete: true };
  expect(decodeWorkTurnStreamEventV2(receipt, expected)).toEqual(receipt);
  expect(() => decodeWorkTurnStreamEventV2(receipt, { ...expected, branchId: "other" })).toThrow("identity");
});

test("continueWorkBranch sends one Work-only turn and validates its stream", async () => {
  const fetchMock = vi.fn().mockResolvedValue(
    streamResponse([
      {
        type: "work_turn_started",
        requires_turn_complete: true,
        schema_version: 2,
        work_id: "work-1",
        branch_id: "branch-1",
        run_id: "run-1",
      },
      {
        type: "context_meta",
        system_prompt_tokens: 42,
        system_prompt_breakdown: { total_tokens: 42 },
      },
      {
        type: "work_task_graph_changed",
        schema_version: 1,
        graph_revision: 2,
        branch_revision: 3,
      },
      { type: "text_delta", content: "working" },
      { type: "run_finished", run_id: "run-1", status: "completed" },
    ], true),
  );
  globalThis.fetch = fetchMock;
  const client = new AstraClient({
    baseUrl: "https://astra.example",
    accessToken: "token",
    headers: { "x-product": "web" },
  });
  const events: unknown[] = [];

  client.continueWorkBranch(
    "work-1",
    "branch-1",
    {
      requestId: "continue-1",
      attachmentId: "attachment-1",
      message: "Continue from the current Work facts.",
    },
    { onEvent: (event) => events.push(event) },
  );
  await vi.waitFor(() => expect(events).toHaveLength(5));

  const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
  expect(url).toBe(
    "https://astra.example/v1/works/work-1/branches/branch-1/turns",
  );
  expect(init.method).toBe("POST");
  expect(JSON.parse(String(init.body))).toEqual({
    request_id: "continue-1",
    attachment_id: "attachment-1",
    message: "Continue from the current Work facts.",
  });
  expect((init.headers as Record<string, string>)[ASTRA_WORK_API_MAJOR_HEADER]).toBe(
    ASTRA_WORK_API_MAJOR,
  );
  expect(String(init.body)).not.toContain("session");
  expect(JSON.stringify(events)).not.toContain("session_id");
});

test("continueWorkBranch preserves typed admission errors without retrying", async () => {
  const fetchMock = vi.fn().mockResolvedValue(
    response(409, {
      detail: "The submitted command conflicts with its durable identity.",
      code: "idempotency_mismatch",
      category: "conflict",
      retryable: false,
      action_hints: ["use_a_new_request_id"],
    }),
  );
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const events: unknown[] = [];

  client.continueWorkBranch(
    "work-1",
    "branch-1",
    { requestId: "continue-1", attachmentId: "attachment-1", message: "Continue." },
    { onEvent: (event) => events.push(event) },
  );
  await vi.waitFor(() => expect(events).toHaveLength(1));

  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(events).toEqual([
    {
      type: "error",
      code: "idempotency_mismatch",
      error_code: "idempotency_mismatch",
      message: "The submitted command conflicts with its durable identity.",
      retryable: false,
      http_status: 409,
      category: "conflict",
      action_hints: ["use_a_new_request_id"],
    },
  ]);
});

test("Work interaction client binds answers to the discovered Run", async () => {
  const fetchMock = vi
    .fn()
    .mockResolvedValueOnce(
      response(200, {
        schema_version: 1,
        work_id: "work-1",
        branch_id: "branch-1",
        interactions: [
          {
            schema_version: 1,
            work_id: "work-1",
            branch_id: "branch-1",
            run_id: "run-1",
            request_id: "approval-1",
            kind: "approval",
            tool: "bash",
            approval_kind: "protected_bash_write",
          },
        ],
      }),
    )
    .mockResolvedValueOnce(
      response(200, {
        schema_version: 1,
        work_id: "work-1",
        branch_id: "branch-1",
        run_id: "run-1",
        request_id: "approval-1",
        outcome: "resolved",
      }),
    );
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const page = await client.getWorkBranchInteractions("work-1", "branch-1");
  expect(page.interactions[0].run_id).toBe("run-1");
  const receipt = await client.respondWorkBranchInteraction("work-1", "branch-1", {
    attachmentId: "attachment-1",
    runId: page.interactions[0].run_id,
    requestId: page.interactions[0].request_id,
    response: { kind: "approval", decision: "allow", approvalKind: "protected_bash_write" },
  });
  expect(receipt.outcome).toBe("resolved");
  expect(JSON.parse(String((fetchMock.mock.calls[1] as [string, RequestInit])[1].body))).toEqual({
    attachment_id: "attachment-1",
    run_id: "run-1",
    request_id: "approval-1",
    kind: "approval",
    decision: "allow",
    approval_kind: "protected_bash_write",
  });
});

test("Work turn boundary rejects ambiguous input and session-bearing events", () => {
  const fetchMock = vi.fn();
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });
  const callbacks = { onEvent: () => {} };

  expect(() =>
    client.continueWorkBranch(
      "work-1",
      "branch/1",
      { requestId: "continue-1", attachmentId: "attachment-1", message: "Continue." },
      callbacks,
    ),
  ).toThrow("branchId");
  expect(() =>
    client.continueWorkBranch(
      "work-1",
      "branch-1",
      { requestId: "continue-1", attachmentId: "attachment-1", message: " \n " },
      callbacks,
    ),
  ).toThrow("message");
  expect(() =>
    client.continueWorkBranch(
      "work-1",
      "branch-1",
      { requestId: "continue-1", attachmentId: "bad/attachment", message: "Continue." },
      callbacks,
    ),
  ).toThrow("attachmentId");
  expect(fetchMock).not.toHaveBeenCalled();

  expect(() =>
    decodeWorkTurnStreamEventV2({
      type: "run_started",
      run_id: "run-1",
      session_id: "internal-session",
    }),
  ).toThrow("internal session identity");
  expect(
    decodeWorkTurnStreamEventV2({
      type: "context_meta",
      system_prompt_tokens: 42,
      context_manifest_trace: { source: "canonical" },
    }),
  ).toMatchObject({ type: "context_meta", system_prompt_tokens: 42 });
  expect(
    decodeWorkTurnStreamEventV2({
      type: "approval_required",
      request_id: "approval-1",
      run_id: "run-1",
      tool: "bash",
      approval_kind: "explicit",
      display_label: "Run the migration",
    }),
  ).toMatchObject({
    type: "approval_required",
    request_id: "approval-1",
    approval_kind: "explicit",
  });
  expect(
    decodeWorkTurnStreamEventV2({
      type: "user_prompt_required",
      request_id: "prompt-1",
      run_id: "run-1",
      prompt: { questions: [] },
    }),
  ).toMatchObject({ type: "user_prompt_required", request_id: "prompt-1" });
  expect(() =>
    decodeWorkTurnStreamEventV2({
      type: "warning",
      details: { session_id: "internal-session" },
    }),
  ).toThrow("internal session identity");
  const future = { type: "future_event", status: "completed", evidence: { observed: true } };
  expect(decodeWorkTurnStreamEventV2(future)).toBe(future);
  expect(() => decodeWorkTurnStreamEventV2({ type: "session_info" })).toThrow("internal session event");
});

test("Work interaction contracts preserve exact run identity and reject drift", () => {
  const page = decodeWorkBranchInteractionPageV1({
    schema_version: 1,
    work_id: "work-1",
    branch_id: "branch-1",
    interactions: [
      {
        schema_version: 1,
        work_id: "work-1",
        branch_id: "branch-1",
        run_id: "run-1",
        request_id: "prompt-1",
        kind: "user_prompt",
        prompt: { questions: [] },
      },
    ],
  });
  expect(page.interactions[0]).toMatchObject({ run_id: "run-1", kind: "user_prompt" });
  expect(() =>
    decodeWorkBranchInteractionPageV1({
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-1",
      interactions: [{ ...page.interactions[0], session_id: "private" }],
    }),
  ).toThrow("unsupported field set");
  expect(
    decodeWorkBranchInteractionReceiptV1({
      schema_version: 1,
      work_id: "work-1",
      branch_id: "branch-1",
      run_id: "run-1",
      request_id: "prompt-1",
      outcome: "idempotent",
    }),
  ).toMatchObject({ outcome: "idempotent" });
});

const executionView = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  initialized: true,
  generation: 3,
  state: "ready",
  placement: "edge",
  executor_id: "edge-laptop",
  executor_name: "Laptop",
  operation_id: null,
  attempt: null,
  failure_code: null,
} as const;

const executionTargets = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  targets: [
    {
    executor_id: "edge-laptop",
      display_name: "My Work Laptop",
      hostname: "my work laptop",
      capabilities: ["runtime_process_authorization_v1"],
      connected: true,
    },
    {
      executor_id: "edge-desktop",
      display_name: "Desktop",
      hostname: null,
      capabilities: [],
      connected: true,
    },
  ],
} as const;

const executionOperation = {
  schema_version: 1,
  work_id: "work-1",
  branch_id: "branch-1",
  operation_id: "switch-operation-1",
  request_id: "switch-request-1",
  state: "succeeded",
  expected_generation: 3,
  switching_generation: 4,
  completed_generation: 5,
  attempt: 1,
  target: { kind: "edge", executor_id: "edge-desktop" },
  failure_code: null,
} as const;

test("execution decoders enforce identity, bounded targets, and terminal generations", () => {
  expect(decodeWorkExecutionViewV1(executionView).generation).toBe(3);
  expect(
    decodeWorkExecutionViewV1({ ...executionView, executor_name: "My Work Laptop" }).executor_name,
  ).toBe("My Work Laptop");
  expect(decodeWorkExecutionViewV1({ ...executionView, initialized: false }).initialized).toBe(false);
  expect(decodeWorkExecutionTargetPageV1(executionTargets).targets).toHaveLength(2);
  expect(() =>
    decodeWorkExecutionTargetPageV1({
      ...executionTargets,
      targets: [{ ...executionTargets.targets[0], display_name: "bad\nname" }],
    }),
  ).toThrow("bounded control-free display name");
  expect(decodeWorkExecutionSwitchOperationV1(executionOperation).state).toBe("succeeded");

  const duplicate = structuredClone(executionTargets);
  duplicate.targets[1].executor_id = duplicate.targets[0].executor_id;
  // Duplicate target identities make selection ambiguous and are rejected by
  // the client before a user can submit a move.
  expect(() => decodeWorkExecutionTargetPageV1(duplicate)).toThrow(
    "duplicate executor_id",
  );

  const inconsistent = { ...executionOperation, completed_generation: null };
  expect(() => decodeWorkExecutionSwitchOperationV1(inconsistent)).toThrow(
    "terminal state and completed_generation disagree",
  );
});

test("execution client methods use no-store reads and sealed mutation bodies", async () => {
  const fetchMock = vi
    .fn()
    .mockResolvedValueOnce(response(200, executionView))
    .mockResolvedValueOnce(response(200, executionTargets))
    .mockResolvedValueOnce(response(201, executionOperation))
    .mockResolvedValueOnce(response(200, executionOperation))
    .mockResolvedValueOnce(response(200, executionOperation));
  globalThis.fetch = fetchMock;
  const client = new AstraClient({ baseUrl: "https://astra.example" });

  await expect(client.getWorkBranchExecution("work-1", "branch-1")).resolves.toEqual(executionView);
  await expect(
    client.listWorkBranchExecutionTargets("work-1", "branch-1"),
  ).resolves.toEqual(executionTargets);
  await expect(
    client.switchWorkBranchExecution("work-1", "branch-1", {
      requestId: "switch-request-1",
      attachmentId: "attachment-1",
      expectedGeneration: 3,
      target: { kind: "edge", executorId: "edge-desktop" },
    }),
  ).resolves.toEqual(executionOperation);
  await expect(
    client.getWorkBranchExecutionSwitch("work-1", "branch-1", "switch-operation-1"),
  ).resolves.toEqual(executionOperation);
  await expect(
    client.retryWorkBranchExecutionSwitch(
      "work-1",
      "branch-1",
      "switch-operation-1",
      "attachment-1",
    ),
  ).resolves.toEqual(executionOperation);

  const calls = fetchMock.mock.calls as Array<[string, RequestInit]>;
  expect(calls[0]?.[1].cache).toBe("no-store");
  expect(JSON.parse(String(calls[2]?.[1].body))).toEqual({
    request_id: "switch-request-1",
    attachment_id: "attachment-1",
    expected_generation: 3,
    target: { kind: "edge", executor_id: "edge-desktop" },
  });
  expect(JSON.parse(String(calls[4]?.[1].body))).toEqual({
    attachment_id: "attachment-1",
  });
});

test("public Work continuation accepts the canonical projector fixture without losing its receipt", async () => {
  const fixture = JSON.parse(readSseFixture("work-turn-projection.json"));
  const projected = fixture.events as Array<Record<string, unknown>>;
  const started = { type: "work_turn_started", requires_turn_complete: false, schema_version: 2, work_id: "work-1", branch_id: "branch-1", run_id: "run-1" };
  const fetch = vi.fn().mockResolvedValue(streamResponse([started, ...projected], true));
  globalThis.fetch = fetch;
  const received: unknown[] = [];
  const client = new AstraClient({ baseUrl: "https://example.test" });
  const stream = client.continueWorkBranch("work-1", "branch-1",
    { requestId: "request-1", attachmentId: "attachment-1", message: "Continue" },
    { onEvent: event => received.push(event), onDone: () => received.push("[DONE]") });
  try {
    await vi.waitFor(() => expect(received).toEqual([started, ...projected, "[DONE]"]));
    expect(received.at(-2)).toMatchObject({ type: "run_finished", index: 4, status: "completed" });
    expect(JSON.stringify(received)).not.toContain("session_id");
    expect(fetch).toHaveBeenCalledTimes(1);
  } finally {
    stream.close();
  }
});

test("a Work consumer exception does not turn a valid stream into a protocol error", async () => {
  const start = { type: "work_turn_started", schema_version: 2, work_id: "work-1",
    branch_id: "branch-1", run_id: "root", requires_turn_complete: false };
  const events = [start, { type: "text_delta", content: "draft" },
    { type: "text_done", full_text: "final" }, { type: "run_finished", run_id: "root", status: "completed" }];
  globalThis.fetch = vi.fn().mockResolvedValue(streamResponse(events, true));
  const received: unknown[] = [];
  const stream = new AstraClient({ baseUrl: "https://example.test" }).continueWorkBranch(
    "work-1", "branch-1", { requestId: "request-1", attachmentId: "attachment-1", message: "Continue" },
    {
      onEvent(event) {
        received.push(event);
        if (event.type === "text_delta") throw new Error("consumer failed");
      },
      onDone: () => received.push("[DONE]"),
    });
  try {
    await vi.waitFor(() => expect(received).toEqual([...events, "[DONE]"]));
  } finally {
    stream.close();
  }
});

test("public Work continuation stops on a second admission in the same SSE chunk", async () => {
  const start = { type: "work_turn_started", schema_version: 2, work_id: "work-1",
    branch_id: "branch-1", run_id: "root", requires_turn_complete: true };
  globalThis.fetch = vi.fn().mockResolvedValue(streamResponse([
    start, { ...start, run_id: "other" }, { type: "text_done", full_text: "foreign" },
  ]));
  const received: unknown[] = [];
  const client = new AstraClient({ baseUrl: "https://example.test" });
  const stream = client.continueWorkBranch("work-1", "branch-1",
    { requestId: "request-1", attachmentId: "attachment-1", message: "Continue" },
    { onEvent: event => received.push(event) });
  try {
    await vi.waitFor(() => expect(received).toEqual([
      start, expect.objectContaining({ type: "error", code: "WORK_PROTOCOL_ERROR" }),
    ]));
  } finally {
    stream.close();
  }
});

test("Work reports premature EOF and keeps only the run identity across explicit reconnects", async () => {
  const start = { type: "work_turn_started", schema_version: 2, work_id: "work-1",
    branch_id: "branch-1", run_id: "root", requires_turn_complete: false };
  const delta = { type: "text_delta", content: "replayed" };
  const receipt = { type: "run_finished", run_id: "root", owner_generation: 1, status: "completed" };
  const fetchMock = vi.fn()
    .mockResolvedValueOnce(streamResponse([start, { type: "text_done", full_text: "preview" }, receipt]))
    .mockResolvedValueOnce(streamResponse([start, delta, receipt], true))
    .mockResolvedValueOnce(streamResponse([{ ...start, run_id: "other" }, delta], true));
  globalThis.fetch = fetchMock;
  const received: unknown[] = [];
  const onDone = vi.fn();
  const stream = new AstraClient({ baseUrl: "https://example.test" }).continueWorkBranch(
    "work-1", "branch-1",
    { requestId: "request-1", attachmentId: "attachment-1", message: "Continue" },
    { onEvent: event => received.push(event), onDone },
  );
  await vi.waitFor(() => expect(received.at(-1)).toMatchObject({ code: "stream_observation_interrupted" }));
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(onDone).not.toHaveBeenCalled();
  received.length = 0;
  await stream.connect();
  expect(received).toEqual([start, delta, receipt]);
  expect(onDone).toHaveBeenCalledOnce();
  received.length = 0;
  await stream.connect();
  expect(received).toEqual([expect.objectContaining({ code: "WORK_PROTOCOL_ERROR" })]);
  expect(onDone).toHaveBeenCalledOnce();
});
