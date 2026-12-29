"use client";

import type {
  WorkBranchAttachmentV1,
  WorkBranchActivityResponseV1,
  WorkArchivedBranchEntryV1,
  WorkArchivedBranchPageV1,
  WorkBranchCatalogEntryV1,
  WorkBranchCatalogV1,
  WorkBranchCreationOperationV1,
  WorkBranchControlOperationV2,
  WorkBranchDeletionOperationV1,
  WorkBranchComparisonReportV2,
  WorkObservationFactCodeV1,
  WorkTranscriptPageV1,
  WorkExecutionViewV1,
  WorkBranchInteractionPageV1,
} from "@astra/sdk";
import {
  Archive,
  ArchiveRestore,
  ArrowRight,
  Check,
  ChevronDown,
  ChevronRight,
  CircleDot,
  GitBranch,
  GitFork,
  ListChecks,
  Trash2,
  X,
} from "lucide-react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useCallback, useEffect, useLayoutEffect, useRef, useState, useTransition } from "react";
import {
  abortWorkBranchCreationAction,
  attachWorkBranchAction,
  changeWorkBranchRetentionAction,
  compareWorkBranchesAction,
  createWorkBranchAction,
  deleteWorkBranchAction,
  loadArchivedWorkBranchesAction,
  selectWorkDeliveryAction,
  refreshWorkBranchActivityAction,
} from "@/app/(workspace)/works/[workId]/actions";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { useToast } from "@/components/ui/toast";
import { WorkTurnComposer } from "@/components/app/work-turn-composer";
import { WorkActivityCard } from "@/components/app/work-activity-card";
import { WorkTranscriptCard } from "@/components/app/work-transcript-card";
import { WorkTaskGraph } from "@/components/app/work-task-graph";
import { WorkExecutionCard } from "@/components/app/work-execution-card";
import type { WorkOverviewSnapshot } from "@/lib/work-overview";
import type { WorkActionError } from "@/lib/work-action-error";
import { useBranchProgress } from "@/hooks/use-branch-progress";
import { usePageVisit } from "@/hooks/use-page-visit";
import { cn } from "@/lib/utils/cn";
import { useVisiblePoll } from "@/lib/use-visible-poll";

const deliveryLabels: Record<
  WorkObservationFactCodeV1,
  { label: string; detail: string; tone: string }
> = {
  branch_basis_out_of_date: {
    label: "Needs review",
    detail: "This branch is behind the current goal.",
    tone: "bg-warning",
  },
  subject_unavailable: {
    label: "Result pending",
    detail: "There is no current result revision to verify yet.",
    tone: "bg-warning",
  },
  ready_for_review: {
    label: "Ready for review",
    detail: "The current result is available for review.",
    tone: "bg-success",
  },
};

const ARCHIVE_DATE_FORMATTER = new Intl.DateTimeFormat("en", {
  dateStyle: "medium",
  timeZone: "UTC",
});
const ACTIVE_WORK_OBSERVATION_INTERVAL_MS = 2_000;
const WORK_RECONCILIATION_INTERVAL_MS = 10_000;
const IDLE_WORK_OBSERVATION_INTERVAL_MS = 30_000;

function deletionProgressLabel(
  phase: WorkBranchDeletionOperationV1["phase"],
): string {
  switch (phase) {
    case "fence":
      return "Stopping active turns…";
    case "session_cleanup":
      return "Removing session history…";
    case "lineage_gc":
      return "Checking shared history…";
    case "branch_cleanup":
      return "Removing approach…";
    case "complete":
      return "Deletion complete";
    default:
      return "Deleting approach…";
  }
}

function branchActivityLabel(activity: WorkBranchActivityResponseV1["activity"]): string {
  switch (activity) {
    case "working":
      return "Astra is working";
    case "waiting":
      return "Astra is waiting";
    case "paused":
      return "Run paused";
    case "idle":
      return "Ready to continue";
    default:
      return "Activity status unavailable";
  }
}

// Reads and stops address the operation. Only the original request can
// reclaim creation after its executor leaves, even if the branch has advanced.
type ForkCreation = {
  request?: Parameters<typeof createWorkBranchAction>[0];
  pending?: { operation: WorkBranchCreationOperationV1; isCurrent: () => boolean };
  busy?: "create" | "stop";
  error?: string;
  notice?: string;
};

function branchHref(workId: string, branchId: string) {
  return `/works/${encodeURIComponent(workId)}?branch=${encodeURIComponent(branchId)}`;
}

const FORK_STOPPED = { notice: "Alternative creation stopped." };
const FORK_UNCONFIRMED = { error: "Alternative creation could not be confirmed. Review the current approaches." };
const FORK_DELAYED = "The alternative is taking longer than expected. Check progress or resume creation from the same saved turn.";

// Retry advice applies to the failed request. Only a matching resource error
// establishes that a previously accepted operation can no longer be observed.
function operationMissing(kind: "fork" | "deletion", error: WorkActionError | null) {
  if (!error || error.status !== 404 || error.retryable) return false;
  if (kind === "deletion") return error.code === "work_branch_deletion_not_found";
  return error.code === "work_fork_not_found" || error.code === "branch_not_found";
}

function forkRejected(error: WorkActionError, resuming: boolean) {
  if (error.retryable) return false;
  if (operationMissing("fork", error)) return true;
  if (error.status === 409 && (error.code === "work_archived" || error.code === "work_branch_deleting")) return true;
  // Only the Web action's own validation proves this POST never reached
  // admission. The Session coordinator can return 400 or 409 after admission.
  return !resuming && error.status === 400 && error.code === "invalid_work_branch_creation_request";
}

function retentionRejected(error: WorkActionError) {
  if (error.retryable || !error.code) return false;
  if (error.status === 404) return error.code === "work_branch_not_found" || operationMissing("deletion", error);
  return error.status === 409 && [
    "work_branch_active", "work_branch_deleting", "work_delivery_branch_protected",
    "work_branch_retention_conflict", "idempotency_mismatch",
  ].includes(error.code);
}

export function WorkOverviewPage({
  initial,
  attachment: initialAttachment,
  initialActivity,
  initialExecution,
  transcript,
  branchCatalog,
  selectedBranch,
  archivedBranches,
  initialInteractions,
}: {
  initial: WorkOverviewSnapshot;
  attachment?: WorkBranchAttachmentV1 | null;
  initialActivity?: WorkBranchActivityResponseV1 | null;
  initialExecution?: WorkExecutionViewV1 | null;
  transcript?: WorkTranscriptPageV1 | null;
  branchCatalog: WorkBranchCatalogV1;
  selectedBranch: WorkBranchCatalogEntryV1;
  archivedBranches?: WorkArchivedBranchPageV1 | null;
  initialInteractions?: WorkBranchInteractionPageV1 | null;
}) {
  const [snapshot, setSnapshot] = useState(initial);
  const [attachment, setAttachment] = useState(initialAttachment);
  const [connecting, setConnecting] = useState(false);
  const [connectionError, setConnectionError] = useState<string | null>(null);
  const [turnActive, setTurnActive] = useState(false);
  const [branchActivity, setBranchActivity] = useState(initialActivity ?? null);
  const [workEventsHealth, setWorkEventsHealth] = useState<
    "live" | "delayed" | "refreshing" | "unavailable"
  >("live");
  const retentionRequests = useRef(new Map<string, Parameters<typeof deleteWorkBranchAction>[0]>());
  const [fork, setFork] = useState<ForkCreation>({});
  const captureVisit = usePageVisit(selectedBranch.branch_id);
  const [comparison, setComparison] =
    useState<WorkBranchComparisonReportV2 | null>(null);
  const [comparisonLoading, setComparisonLoading] = useState(false);
  const [comparisonError, setComparisonError] = useState<string | null>(null);
  const [selectionError, setSelectionError] = useState<string | null>(null);
  const [selectionPending, setSelectionPending] = useState(false);
  const selectionRequestId = useRef<string | null>(null);
  const [retentionPending, setRetentionPending] = useState<string | null>(null);
  const [retentionError, setRetentionError] = useState<string | null>(null);
  const [archivePage, setArchivePage] = useState(archivedBranches ?? null);
  const [archivePageLoading, setArchivePageLoading] = useState(false);
  const archiveGeneration = useRef(0);
  const [deletionConfirmation, setDeletionConfirmation] = useState<WorkArchivedBranchEntryV1 | null>(null);
  const [deletionOperation, setDeletionOperation] =
    useState<WorkBranchDeletionOperationV1 | null>(null);
  const [deletionCheckError, setDeletionCheckError] = useState<string | null>(null);
  const comparisonGeneration = useRef(0);
  const eventHeadRef = useRef(initial.report.overview.event_head);
  const initialEventHeadRef = useRef(initial.report.overview.event_head);
  const pendingProjectionHead = useRef<number | null>(null);
  const observationGeneration = useRef(0);
  const [projectionRefreshing, startProjectionRefresh] = useTransition();
  const router = useRouter();
  const toast = useToast();

  const workId = initial.report.overview.work_id;
  const selectedBranchId = selectedBranch.branch_id;

  useEffect(() => {
    observationGeneration.current += 1;
    setBranchActivity(initialActivity ?? null);
  }, [initialActivity, workId, selectedBranchId]);

  useEffect(() => {
    const incomingHead = initial.report.overview.event_head;
    if (incomingHead >= eventHeadRef.current) {
      eventHeadRef.current = incomingHead;
    }
    const pendingHead = pendingProjectionHead.current;
    if (pendingHead !== null) {
      if (incomingHead >= pendingHead) {
        pendingProjectionHead.current = null;
        setWorkEventsHealth("live");
      } else {
        setWorkEventsHealth("refreshing");
      }
    } else {
      setWorkEventsHealth("live");
    }
  }, [initial.report.overview.event_head]);

  useEffect(() => {
    initialEventHeadRef.current = initial.report.overview.event_head;
  }, [initial.report.overview.event_head]);

  useEffect(() => {
    // A route change can reuse this client component. Never carry the prior
    // Work's cursor into the new identity; the next bounded read establishes
    // the new Work's current head.
    eventHeadRef.current = initialEventHeadRef.current;
    pendingProjectionHead.current = null;
    setWorkEventsHealth("live");
    observationGeneration.current += 1;
    return () => {
      observationGeneration.current += 1;
    };
  }, [selectedBranchId, workId]);

  useEffect(() => {
    setSnapshot((current) => {
      if (
        current.report.overview.work_id !== initial.report.overview.work_id ||
        current.taskGraph.basis.branch_id !== initial.taskGraph.basis.branch_id
      ) {
        return initial;
      }
      return initial.report.overview.event_head > current.report.overview.event_head
        ? initial
        : current;
    });
  }, [initial]);

  const overview = snapshot.report.overview;
  const branchId = selectedBranch.branch_id;
  const currentTranscript =
    transcript?.work_id === workId &&
    transcript.branch_id === branchId &&
    transcript.sync === "current"
      ? transcript
      : null;
  const committedHead = currentTranscript?.canonical_head;
  const canFork = Boolean(fork.request) || (committedHead?.completed_turn ?? 0) > 0;
  const currentObservation =
    branchActivity?.work_id === overview.work_id && branchActivity.branch_id === branchId
      ? branchActivity
      : null;
  const currentActivity = currentObservation?.activity ?? null;
  const activityNeedsGraphRefresh =
    currentActivity === "working" || currentActivity === "waiting";
  const refreshWorkObservation = useCallback(async () => {
    const generation = ++observationGeneration.current;
    const markDelayed = () => {
      setWorkEventsHealth("delayed");
      return false;
    };
    try {
      const result = await refreshWorkBranchActivityAction({
        workId,
        branchId: selectedBranchId,
      });
      if (generation !== observationGeneration.current) return true;
      if (!result.ok) {
        if (result.status === 404 && result.code === "work_not_found" && !result.retryable) {
          setBranchActivity(null);
          setWorkEventsHealth("unavailable");
          router.refresh();
          return true;
        }
        return markDelayed();
      }
      if (result.activity.work_id !== workId || result.activity.branch_id !== selectedBranchId) {
        return markDelayed();
      }
      setBranchActivity(result.activity);
      const eventHead = result.activity.event_head;
      if (eventHead > eventHeadRef.current) {
        eventHeadRef.current = eventHead;
        pendingProjectionHead.current = eventHead;
      }
      if (pendingProjectionHead.current !== null) {
        // Reconcile until the snapshot covers the observed head. One route
        // refresh already fetching the projections is enough.
        setWorkEventsHealth("refreshing");
        if (!projectionRefreshing) startProjectionRefresh(() => router.refresh());
      } else {
        setWorkEventsHealth("live");
      }
      return true;
    } catch {
      return generation !== observationGeneration.current || markDelayed();
    }
  }, [projectionRefreshing, router, selectedBranchId, workId]);

  useVisiblePoll({
    enabled: workEventsHealth !== "unavailable",
    intervalMs: turnActive || activityNeedsGraphRefresh
      ? ACTIVE_WORK_OBSERVATION_INTERVAL_MS
      : currentActivity === null || workEventsHealth === "refreshing"
        ? WORK_RECONCILIATION_INTERVAL_MS
        : IDLE_WORK_OBSERVATION_INTERVAL_MS,
    maximumIntervalMs: 60_000,
    refresh: refreshWorkObservation,
  });
  const branchLabel = workBranchLabel(branchCatalog, selectedBranch);
  const isDeliveryBranch = selectedBranch.is_delivery;
  const deliveryBranch = branchCatalog.branches.find((branch) => branch.is_delivery)!;
  const delivery = deliveryLabels[snapshot.report.finding.fact_code];

  useEffect(() => {
    setArchivePage(archivedBranches ?? null);
  }, [archivedBranches]);

  // A later archive/restore cycle requires a new intent. A Work-only refresh
  // does not. Deletion has its own durable operation and advances the branch
  // revision on admission, so it must retain its request until resolved.
  useLayoutEffect(() => {
    const requests = retentionRequests.current;
    if (!requests.size) return;
    const expire = (key: string, revision: number) => {
      const request = requests.get(key);
      if (request && revision > request.expectedBranchRevision) requests.delete(key);
    };
    expire(`archive:${branchId}`, selectedBranch.branch_revision);
    for (const branch of archivePage?.branches ?? []) {
      expire(`restore:${branch.branch_id}`, branch.branch_revision);
    }
  }, [archivePage, branchId, selectedBranch.branch_revision]);

  // Pending and completed deletion can share a Work revision. Invalidate
  // reads whenever their displayed page is replaced, even at that revision.
  useLayoutEffect(() => {
    setArchivePageLoading(false);
    return () => {
      archiveGeneration.current += 1;
    };
  }, [archivePage]);

  function acceptDeletionOperation(operation: WorkBranchDeletionOperationV1) {
    setDeletionCheckError(null);
    if (operation.state === "pending") {
      setDeletionConfirmation(null);
      setDeletionOperation(operation);
      setArchivePage((current) =>
        current && current.work_revision < operation.work_revision
          ? { ...current, work_revision: operation.work_revision }
          : current,
      );
      return;
    }
    setDeletionOperation(null);
    setDeletionConfirmation(null);
    if (operation.state === "succeeded" && operation.outcome === "deleted") {
      setArchivePage((current) =>
        current
          ? {
              ...current,
              work_revision: Math.max(current.work_revision, operation.work_revision),
              branches: current.branches.filter(
                (branch) => branch.branch_id !== operation.branch_id,
              ),
            }
          : current,
      );
      toast.addToast("Archived approach permanently deleted.", "info");
      router.refresh();
      return;
    }
    setRetentionError(
      operation.outcome === "delivery_branch_protected"
        ? "The Main result cannot be deleted. Loading the current approaches."
        : "The Work changed before deletion began. Loading the current approaches.",
    );
    router.refresh();
  }

  const deletionCheck = useBranchProgress(deletionOperation, {
    onProgress: acceptDeletionOperation,
    onFailure(error) {
      if (!operationMissing("deletion", error)) {
        setDeletionCheckError("Could not load deletion progress. It is safe to check again.");
        return;
      }
      setDeletionOperation(null);
      setDeletionCheckError(null);
      setRetentionError("Deletion could not be confirmed. Refreshing archived approaches.");
      router.refresh();
    },
  });

  function finishFork(operation: WorkBranchCreationOperationV1, isCurrent: () => boolean) {
    if (operation.state === "succeeded" && operation.outcome === "created") {
      setFork({});
      const href = branchHref(operation.work_id, operation.child_branch_id);
      if (isCurrent()) {
        router.push(href);
      } else {
        toast.addToast(
          <Link href={href} prefetch={false} className="underline">Open the new approach</Link>,
          "info",
        );
      }
      return;
    }
    if (operation.outcome === "branch_revision_conflict" || operation.outcome === "cursor_conflict") {
      setFork({ error: "This approach advanced before the alternative was created. Review the latest saved turn." });
      if (isCurrent()) router.refresh();
      return;
    }
    setFork(operation.outcome === "aborted"
      ? FORK_STOPPED
      : { error: "This Work already has the maximum number of active alternatives." });
  }

  function reportForkDelay(message: Pick<ForkCreation, "error" | "notice">) {
    setFork(current => current.pending && current.pending === fork.pending
      ? { request: current.request, pending: current.pending, busy: current.busy, ...message }
      : current);
  }

  const forkCheck = useBranchProgress(fork.pending?.operation ?? null, {
    onProgress(operation) {
      if (fork.pending && operation.state !== "pending") {
        finishFork(operation, fork.pending.isCurrent);
      }
    },
    onFailure(error) {
      if (operationMissing("fork", error)) {
        setFork(FORK_UNCONFIRMED);
        router.refresh();
        return;
      }
      reportForkDelay({ error: "Could not load creation progress. Check again to see the result." });
    },
    onExhausted() {
      reportForkDelay({ notice: FORK_DELAYED });
    },
  });

  useEffect(() => {
    comparisonGeneration.current += 1;
    setComparison(null);
    setComparisonError(null);
    setComparisonLoading(false);
    setSelectionError(null);
    setSelectionPending(false);
    selectionRequestId.current = null;
  }, [branchId, deliveryBranch.branch_id]);

  async function compareWithMainResult() {
    if (isDeliveryBranch || comparisonLoading) return;
    const generation = comparisonGeneration.current + 1;
    comparisonGeneration.current = generation;
    setComparisonError(null);
    setComparisonLoading(true);
    try {
      const result = await compareWorkBranchesAction({
        workId: overview.work_id,
        leftBranchId: branchId,
        rightBranchId: deliveryBranch.branch_id,
      });
      if (comparisonGeneration.current !== generation) return;
      if (!result.ok) {
        if (result.status === 404) {
          setComparisonError(
            "One of these approaches is no longer available. Loading the current Work.",
          );
          router.refresh();
        } else {
          setComparisonError(
            result.retryable
              ? "The comparison is temporarily unavailable. You can safely try again."
              : "These approaches cannot be compared in their current state.",
          );
        }
        return;
      }
      selectionRequestId.current = null;
      setSelectionError(null);
      setComparison(result.comparison);
    } catch {
      if (comparisonGeneration.current === generation) {
        setComparisonError(
          "The comparison is temporarily unavailable. You can safely try again.",
        );
      }
    } finally {
      if (comparisonGeneration.current === generation) {
        setComparisonLoading(false);
      }
    }
  }

  async function selectComparedResult() {
    if (!comparison?.directly_comparable || selectionPending) return;
    const generation = comparisonGeneration.current;
    const requestId =
      selectionRequestId.current ?? `work-delivery:${crypto.randomUUID()}`;
    selectionRequestId.current = requestId;
    setSelectionError(null);
    setSelectionPending(true);
    try {
      const result = await selectWorkDeliveryAction({
        workId: overview.work_id,
        requestId,
        comparison,
      });
      if (comparisonGeneration.current !== generation) return;
      if (!result.ok) {
        if (
          result.status === 409 &&
          result.code === "work_delivery_selection_conflict"
        ) {
          selectionRequestId.current = null;
          setComparison(null);
          setSelectionError(
            "This approach changed after it was compared. Review the refreshed facts before using it.",
          );
          router.refresh();
        } else if (result.status === 404) {
          selectionRequestId.current = null;
          setComparison(null);
          setSelectionError(
            "This approach is no longer available. Loading the current Work.",
          );
          router.refresh();
        } else {
          setSelectionError(
            result.retryable
              ? "The result was not changed. You can safely try the same request again."
              : "This result could not be used in the current Work state.",
          );
        }
        return;
      }
      selectionRequestId.current = null;
      setComparison(null);
      toast.addToast("This approach is now the Main result.", "info");
      router.refresh();
    } catch {
      if (comparisonGeneration.current === generation) {
        setSelectionError(
          "The result was not confirmed. You can safely try the same request again.",
        );
      }
    } finally {
      if (comparisonGeneration.current === generation) {
        setSelectionPending(false);
      }
    }
  }

  async function changeBranchRetention(
    kind: "archive" | "restore" | "delete",
    branch: Pick<WorkArchivedBranchEntryV1, "branch_id" | "branch_revision">,
    expectedWorkRevision: number,
  ) {
    if (retentionPending || (kind !== "archive" && deletionOperation?.state === "pending")) return;
    const isCurrent = captureVisit();
    const key = `${kind}:${branch.branch_id}`;
    const request = retentionRequests.current.get(key) ?? {
      workId,
      branchId: branch.branch_id,
      requestId: `work-branch:${kind}:${crypto.randomUUID()}`,
      expectedWorkRevision,
      expectedBranchRevision: branch.branch_revision,
    };
    retentionRequests.current.set(key, request);
    setRetentionPending(branch.branch_id);
    setRetentionError(null);
    try {
      const result = await (kind === "delete"
        ? deleteWorkBranchAction(request)
        : changeWorkBranchRetentionAction({ ...request, kind })).catch(() => null);
      if (retentionRequests.current.get(key) !== request) return;
      if (!result || (!result.ok && !retentionRejected(result))) {
        setRetentionError("The change was not confirmed. You can safely try the same action again.");
        return;
      }
      retentionRequests.current.delete(key);
      if (!result.ok) {
        setDeletionConfirmation(null);
        if (result.code === "work_branch_active") {
          setRetentionError("This approach still has a running turn. Let it finish or stop it before archiving.");
        } else {
          setRetentionError("The Work changed before this action completed. Review the current approaches.");
          if (isCurrent()) router.refresh();
        }
        return;
      }
      if ("operation" in result) {
        acceptDeletionOperation(result.operation);
        return;
      }
      if (!isCurrent()) return;
      toast.addToast(kind === "archive" ? "Approach archived." : "Approach restored.", "info");
      router.push(branchHref(workId, kind === "archive" ? deliveryBranch.branch_id : branch.branch_id));
      router.refresh();
    } finally {
      setRetentionPending(null);
    }
  }

  async function loadMoreArchivedBranches() {
    const cursor = archivePage?.next_cursor;
    if (!archivePage || !cursor || archivePageLoading) return;
    const basis = archivePage;
    const generation = archiveGeneration.current;
    setArchivePageLoading(true);
    setRetentionError(null);
    try {
      const result = await loadArchivedWorkBranchesAction({
        workId: overview.work_id,
        before: cursor,
      });
      if (generation !== archiveGeneration.current) return;
      if (!result.ok) {
        setRetentionError(
          result.retryable
            ? "Archived approaches are temporarily unavailable. You can safely try again."
            : "Archived approaches changed. Loading the current Work.",
        );
        if (!result.retryable) router.refresh();
        return;
      }
      if (result.page.work_revision !== basis.work_revision) {
        setRetentionError(
          "The Work changed while archived approaches were loading. Loading the current Work.",
        );
        router.refresh();
        return;
      }
      setArchivePage((current) =>
        current === basis
          ? { ...result.page, branches: [...basis.branches, ...result.page.branches] }
          : current,
      );
    } catch {
      if (generation !== archiveGeneration.current) return;
      setRetentionError(
        "Archived approaches are temporarily unavailable. You can safely try again.",
      );
    } finally {
      if (generation === archiveGeneration.current) setArchivePageLoading(false);
    }
  }

  async function createAlternative() {
    if (fork.busy || forkCheck.checking) return;
    let request = fork.request;
    if (!request) {
      if (fork.pending || !committedHead || committedHead.completed_turn === 0) return;
      request = {
        workId,
        originBranchId: branchId,
        requestId: `work-alternative:${crypto.randomUUID()}`,
        expectedBranchRevision: selectedBranch.branch_revision,
        committedCursor: committedHead,
      };
    }
    const isCurrent = captureVisit();
    // Keep the pending operation mounted. A resume must not restart polling.
    setFork({ request, pending: fork.pending, busy: "create" });
    const result = await createWorkBranchAction(request).catch(() => null);
    if (result?.ok) {
      const { operation } = result;
      if (operation.state === "pending") {
        setFork({ request, pending: { operation, isCurrent }, notice: fork.pending ? FORK_DELAYED : undefined });
      } else {
        finishFork(operation, isCurrent);
      }
    } else if (result && forkRejected(result, Boolean(fork.pending))) {
      setFork(fork.pending ? FORK_UNCONFIRMED : { error: "An alternative cannot be created from the current saved turn." });
      if (fork.pending && isCurrent()) router.refresh();
    } else if (fork.pending) {
      setFork({ request, pending: fork.pending, error: "Resume was not confirmed. Check progress before trying again." });
    } else {
      setFork({ request, error: "Alternative creation was not confirmed. Retrying uses the same request and saved turn." });
    }
  }

  async function stopAlternativeCreation() {
    const { pending } = fork;
    if (!pending || fork.busy) return;
    const isCurrent = captureVisit();
    setFork({ request: fork.request, pending, busy: "stop" });
    const result = await abortWorkBranchCreationAction({
      workId,
      originBranchId: branchId,
      operationId: pending.operation.operation_id,
    }).catch(() => null);
    const missing = result?.ok === false && operationMissing("fork", result);
    if (missing && isCurrent()) router.refresh();
    setFork(current => {
      // A progress read can settle this operation before the stop reply arrives.
      if (current.pending !== pending) return current;
      if (result?.ok) return FORK_STOPPED;
      if (missing) return FORK_UNCONFIRMED;
      return { request: current.request, pending, error: "The stop was not confirmed. Check progress before trying again." };
    });
  }

  function observeControlResult(operation: WorkBranchControlOperationV2) {
    const basis = operation.control_basis;
    if (!attachment || !basis ||
        operation.work_id !== workId || operation.branch_id !== branchId ||
        operation.attachment_id !== attachment.attachment_id) {
      return;
    }
    setAttachment(current => {
      // A reconnect or another observation may have replaced the snapshot.
      if (current !== attachment ||
          operation.branch_revision < current.branch_revision ||
          basis.writer_epoch < current.control_basis.writer_epoch) {
        return current;
      }
      return {
        ...current,
        branch_revision: operation.branch_revision,
        control_basis: basis,
      };
    });
  }

  async function connect() {
    setConnecting(true);
    setConnectionError(null);
    try {
      const result = await attachWorkBranchAction({ workId, branchId });
      if (!result.ok) {
        setConnectionError("Could not connect to this branch. Try again.");
        return;
      }
      setAttachment(result.attachment);
    } catch {
      setConnectionError("Could not connect to this branch. Try again.");
    } finally {
      setConnecting(false);
    }
  }

  // A route refresh replaces the archive with its first page, but the pending
  // operation can outlive its row and still needs a manual check after polling.
  const deletionProgress = deletionOperation?.state === "pending" ? (
    <div className="flex items-center justify-between gap-3">
      <span className="min-w-0 truncate text-xs text-text-secondary">
        {deletionProgressLabel(deletionOperation.phase)}
      </span>
      <Button size="sm" variant="ghost" disabled={deletionCheck.checking} onClick={deletionCheck.check}>
        {deletionCheck.checking ? "Checking…" : "Check progress"}
      </Button>
    </div>
  ) : null;

  return (
    <div className="h-full overflow-y-auto">
      <main className="mx-auto w-full max-w-6xl px-5 py-8 sm:px-8 lg:py-12">
        <header className="flex flex-col gap-5 border-b border-border/80 pb-8 sm:flex-row sm:items-start sm:justify-between">
          <div className="min-w-0">
            <p className="text-xs font-semibold uppercase tracking-[0.12em] text-text-muted">
              Work · {branchLabel}
            </p>
            <h1 className="mt-2 max-w-3xl text-2xl font-semibold leading-tight tracking-[-0.025em] text-text sm:text-3xl">
              {overview.goal.goal}
            </h1>
            <p className="mt-3 text-xs tabular-nums text-text-muted">
              {currentTranscript
                ? committedHead?.completed_turn
                  ? `Synced · ${committedHead.completed_turn} committed ${committedHead.completed_turn === 1 ? "turn" : "turns"}`
                  : "Synced · no committed turns yet"
                : "Viewing this branch"}
            </p>
            <p
              className="mt-2 text-xs font-medium text-text-secondary"
              role="status"
              aria-live="polite"
            >
              {workEventsHealth === "unavailable"
                ? "Branch unavailable · refreshing"
                : workEventsHealth === "delayed"
                  ? currentActivity
                    ? `Connection delayed · last confirmed ${branchActivityLabel(currentActivity)}`
                    : "Activity unavailable · reconnecting"
                  : currentActivity
                    ? `${branchActivityLabel(currentActivity)} · ${workEventsHealth === "refreshing" ? "new update received" : "Live"}`
                    : "Waiting for the first live update"}
            </p>
          </div>
          <div className="flex shrink-0 flex-col items-end gap-2">
            <div className="flex items-center gap-2 rounded-full bg-surface-muted px-3 py-1.5 text-sm font-medium text-text-secondary">
              <span className={cn("size-2 rounded-full", delivery.tone)} />
              {isDeliveryBranch ? delivery.label : `Main result · ${delivery.label}`}
            </div>
            {branchCatalog.branches.length > 1 ? (
              <label className="flex items-center gap-2 text-xs text-text-muted">
                View approach
                <select
                  aria-label="Work approach"
                  className="rounded-control border border-border bg-surface px-2 py-1 text-sm font-medium text-text outline-none focus:border-accent"
                  value={branchId}
                  onChange={(event) => router.push(branchHref(workId, event.target.value))}
                >
                  {branchCatalog.branches.map((branch) => (
                    <option key={branch.branch_id} value={branch.branch_id}>
                      {workBranchLabel(branchCatalog, branch)}
                    </option>
                  ))}
                </select>
              </label>
            ) : null}
          </div>
        </header>

        <Button
          type="button"
          size="sm"
          variant="secondary"
          className="mt-5"
          disabled={connecting}
          onClick={() => void connect()}
        >
          {connecting ? "Connecting…" : attachment ? "Reconnect to Work" : "Connect to continue"}
        </Button>

        {connectionError ? (
          <div
            role="alert"
            className="mt-5 rounded-control border border-warning/40 bg-warning/10 px-4 py-3 text-sm leading-6 text-text-secondary"
          >
            {connectionError}
          </div>
        ) : null}

        <div className="mt-8 grid gap-8 lg:grid-cols-[minmax(0,1fr)_320px]">
          <div className="min-w-0 space-y-6">
            <WorkTaskGraph
              key={JSON.stringify([overview.work_id, snapshot.taskGraph.basis.branch_id])}
              id="work-plan"
              initial={snapshot.taskGraph}
              live={turnActive || activityNeedsGraphRefresh}
              pauseCursor={currentObservation?.pause_cursor}
              pollWhileIdle={false}
            />

            <WorkActivityCard
              id="work-activity"
              events={snapshot.activity}
            />


            <Card id="work-approach" className="space-y-4">
              <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
                <div>
                  <p className="text-sm font-semibold text-text">
                    {isDeliveryBranch ? "Main result" : `Alternative · ${branchLabel}`}
                  </p>
                  <p className="mt-1 text-xs leading-5 text-text-muted">
                    {canFork
                      ? "Start a separate approach from a saved turn. The current approach can keep running."
                      : currentTranscript
                        ? "Save the first turn before starting a separate approach."
                        : "The saved turn is unavailable. Refresh to try again."}
                  </p>
                  {selectedBranch.materialization ? (
                    <ForkMaterializationSummary
                      materialization={selectedBranch.materialization}
                    />
                  ) : null}
                  {fork.notice && <p role="status" className="mt-2 text-xs text-text-muted">{fork.notice}</p>}
                  {fork.error ? (
                    <p role="alert" className="mt-2 text-xs leading-5 text-danger">
                      {fork.error}
                    </p>
                  ) : null}
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  {!isDeliveryBranch ? (
                    <Button
                      size="sm"
                      variant="ghost"
                      leadingIcon={Archive}
                      disabled={retentionPending !== null}
                      onClick={() =>
                        void changeBranchRetention(
                          "archive",
                          selectedBranch,
                          branchCatalog.work_revision,
                        )
                      }
                    >
                      {retentionPending === branchId ? "Archiving…" : "Archive this approach"}
                    </Button>
                  ) : null}
                  {!isDeliveryBranch ? (
                    <Button
                      size="sm"
                      variant="ghost"
                      leadingIcon={GitBranch}
                      disabled={comparisonLoading}
                      onClick={() => void compareWithMainResult()}
                    >
                      {comparisonLoading ? "Comparing…" : "Compare with Main result"}
                    </Button>
                  ) : null}
                  {fork.pending && fork.busy !== "create" ? (
                    <>
                      {(fork.error || fork.notice) && (
                        <Button size="sm" variant="ghost" disabled={forkCheck.checking} onClick={forkCheck.check}>
                          {forkCheck.checking ? "Checking…" : "Check progress"}
                        </Button>
                      )}
                      {fork.notice && (
                        <Button size="sm" disabled={forkCheck.checking || Boolean(fork.busy)} onClick={createAlternative}>
                          Resume creation
                        </Button>
                      )}
                      <Button size="sm" variant="ghost" disabled={Boolean(fork.busy)} onClick={stopAlternativeCreation}>
                        {fork.busy ? "Stopping…" : "Stop creating"}
                      </Button>
                    </>
                  ) : (
                    <Button
                      size="sm"
                      variant="secondary"
                      leadingIcon={GitFork}
                      disabled={!canFork || Boolean(fork.busy)}
                      onClick={() => void createAlternative()}
                    >
                      {fork.pending ? "Resuming…" : fork.busy ? "Creating…" : "Start a separate approach"}
                    </Button>
                  )}
                </div>
              </div>
              {comparisonError ? (
                <p role="alert" className="text-xs leading-5 text-danger">
                  {comparisonError}
                </p>
              ) : null}
              {selectionError ? (
                <p role="alert" className="text-xs leading-5 text-danger">
                  {selectionError}
                </p>
              ) : null}
              {retentionError ? (
                <p role="alert" className="text-xs leading-5 text-danger">
                  {retentionError}
                </p>
              ) : null}
              {comparison ? (
                <BranchComparisonSummary
                  comparison={comparison}
                  selectionPending={selectionPending}
                  onSelect={() => void selectComparedResult()}
                />
              ) : null}
              {deletionCheckError && deletionProgress && !deletionCheck.checking ? (
                <p role="alert" className="mt-2 text-xs leading-5 text-danger">
                  {deletionCheckError}
                </p>
              ) : null}
              {deletionProgress}
              {archivePage && archivePage.branches.length > 0 ? (
                <section
                  aria-label="Archived approaches"
                  className="border-t border-border/70 pt-4"
                >
                  <p className="text-xs font-semibold uppercase tracking-[0.1em] text-text-muted">
                    Archived approaches
                  </p>
                  <ul className="mt-2 space-y-1">
                    {archivePage.branches.map((branch) => {
                      if (deletionProgress && deletionOperation?.branch_id === branch.branch_id) {
                        return null;
                      }
                      const confirming = deletionConfirmation?.branch_id === branch.branch_id &&
                        deletionConfirmation.branch_revision === branch.branch_revision;
                      return (
                        <li
                          key={branch.branch_id}
                          className="rounded-control px-2 py-1.5 hover:bg-surface-muted/60"
                        >
                          <div className="flex items-center justify-between gap-3">
                            <span className="min-w-0 truncate text-xs text-text-secondary">
                              Archived {ARCHIVE_DATE_FORMATTER.format(new Date(branch.archived_at))}
                            </span>
                            {confirming ? (
                              <div className="flex shrink-0 items-center gap-1">
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  disabled={retentionPending !== null}
                                  onClick={() => setDeletionConfirmation(null)}
                                >
                                  Cancel
                                </Button>
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  leadingIcon={Trash2}
                                  disabled={retentionPending !== null}
                                  onClick={() => void changeBranchRetention("delete", branch, archivePage.work_revision)}
                                >
                                  {retentionPending === branch.branch_id
                                    ? "Deleting…"
                                    : "Delete permanently"}
                                </Button>
                              </div>
                            ) : (
                              <div className="flex shrink-0 items-center gap-1">
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  leadingIcon={ArchiveRestore}
                                  disabled={
                                    retentionPending !== null ||
                                    deletionOperation?.state === "pending"
                                  }
                                  onClick={() =>
                                    void changeBranchRetention(
                                      "restore",
                                      branch,
                                      archivePage.work_revision,
                                    )
                                  }
                                >
                                  {retentionPending === branch.branch_id
                                    ? "Restoring…"
                                    : "Restore"}
                                </Button>
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  leadingIcon={Trash2}
                                  disabled={
                                    retentionPending !== null ||
                                    deletionOperation?.state === "pending"
                                  }
                                  onClick={() =>
                                    setDeletionConfirmation(branch)
                                  }
                                >
                                  Delete
                                </Button>
                              </div>
                            )}
                          </div>
                          {confirming ? (
                            <p className="mt-1 text-xs leading-5 text-danger">
                              Permanently remove this approach, its session, and retained history.
                            </p>
                          ) : null}
                        </li>
                      );
                    })}
                  </ul>
                  {archivePage.next_cursor ? (
                    <Button
                      size="sm"
                      variant="ghost"
                      disabled={archivePageLoading || retentionPending !== null}
                      onClick={() => void loadMoreArchivedBranches()}
                    >
                      {archivePageLoading ? "Loading…" : "Show more archived"}
                    </Button>
                  ) : null}
                </section>
              ) : null}
            </Card>

            <WorkTranscriptCard
              id="work-conversation"
              workId={overview.work_id}
              branchId={branchId}
              initial={transcript}
            />

            <WorkTurnComposer
              key={`${overview.work_id}:${branchId}`}
              workId={overview.work_id}
              branchId={branchId}
              attachmentId={attachment?.attachment_id}
              branchRevision={attachment?.branch_revision}
              controlBasis={attachment?.control_basis}
              onControlResult={observeControlResult}
              initialDraft={overview.goal.goal}
              initialInteractions={initialInteractions}
              pollInteractions={activityNeedsGraphRefresh}
              onActivityChange={setTurnActive}
            />

          </div>

          <aside className="space-y-5">
            <WorkExecutionCard
              key={branchId}
              workId={overview.work_id}
              branchId={branchId}
              initialExecution={initialExecution}
              attachment={attachment}
              onControlResult={observeControlResult}
            />

            <Card>
              <p className="text-xs font-semibold uppercase tracking-[0.1em] text-text-muted">
                Main result status
              </p>
              <p className="mt-3 text-sm font-semibold text-text">{delivery.label}</p>
              <p className="mt-1 text-sm leading-6 text-text-secondary">
                {delivery.detail}
              </p>
              <dl className="mt-5 space-y-3 border-t border-border/70 pt-4 text-sm">
                <SummaryRow
                  icon={<ListChecks className="size-4" />}
                  label="Plan items"
                  value={overview.graph.item_count}
                />
                <SummaryRow
                  icon={<GitBranch className="size-4" />}
                  label="Branch"
                  value={branchLabel}
                />
              </dl>
            </Card>
          </aside>
        </div>
      </main>
    </div>
  );
}

function BranchComparisonSummary({
  comparison,
  selectionPending,
  onSelect,
}: {
  comparison: WorkBranchComparisonReportV2;
  selectionPending: boolean;
  onSelect: () => void;
}) {
  const relationLabel = {
    same: "Same",
    different: "Different",
    unavailable: "Not available",
  } as const;
  const gapLabel = {
    change_details: "change details",
    risks: "risks",
    time_cost: "time and cost",
  } as const;
  return (
    <section
      aria-label="Approach comparison"
      className="border-t border-border/70 pt-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <p className="text-sm font-semibold text-text">
            {comparison.directly_comparable
              ? "Comparable foundation"
              : "Not directly comparable"}
          </p>
          <p className="mt-1 text-xs leading-5 text-text-muted">
            Exact saved facts only. Astra has not chosen a preferred approach.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <span
            className={cn(
              "rounded-full px-2.5 py-1 text-xs font-medium",
              comparison.directly_comparable
                ? "bg-success/10 text-success"
                : "bg-warning/10 text-warning",
            )}
          >
            {comparison.directly_comparable ? "Same basis" : "Basis changed"}
          </span>
          {comparison.directly_comparable ? (
            <Button
              size="sm"
              leadingIcon={Check}
              disabled={selectionPending}
              onClick={onSelect}
            >
              {selectionPending ? "Using…" : "Use this result"}
            </Button>
          ) : null}
        </div>
      </div>
      <dl className="mt-4 grid gap-2 text-xs sm:grid-cols-2">
        <ComparisonFact
          label="Goal"
          value={
            comparison.blockers.includes("goal_revision_differs")
              ? "Different revision"
              : "Same revision"
          }
        />
        <ComparisonFact
          label="Plan"
          value={`${relationLabel[comparison.graph_relation]} · ${comparison.left.graph.item_count} vs ${comparison.right.graph.item_count} items`}
        />
        <ComparisonFact
          label="Current result"
          value={relationLabel[comparison.subject_relation]}
        />
      </dl>
      {comparison.coverage_gaps.length > 0 ? (
        <p className="mt-4 text-xs leading-5 text-text-muted">
          Not compared yet: {comparison.coverage_gaps.map((gap) => gapLabel[gap]).join(", ")}.
        </p>
      ) : null}
    </section>
  );
}

function ComparisonFact({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex items-baseline justify-between gap-3 rounded-control bg-surface-muted/60 px-3 py-2">
      <dt className="text-text-muted">{label}</dt>
      <dd className="text-right font-medium text-text-secondary">{value}</dd>
    </div>
  );
}

function workBranchLabel(
  catalog: WorkBranchCatalogV1,
  branch: WorkBranchCatalogEntryV1,
): string {
  if (branch.is_delivery) return "Main result";
  const alternativeIndex = catalog.branches
    .filter((candidate) => !candidate.is_delivery)
    .findIndex((candidate) => candidate.branch_id === branch.branch_id);
  return alternativeIndex >= 0 ? `Alternative ${alternativeIndex + 1}` : "Alternative";
}

function ForkMaterializationSummary({
  materialization,
}: {
  materialization: NonNullable<WorkBranchCatalogEntryV1["materialization"]>;
}) {
  const dimensionLabels: Record<
    (typeof materialization)[number]["dimension"],
    string
  > = {
    conversation: "conversation",
    goal: "goal",
    task_graph: "plan",
    checkpoint: "checkpoint",
    workspace: "workspace",
    artifacts: "artifacts",
    transient_authority: "active runs and approvals",
  };
  const dispositionLabels: Record<
    (typeof materialization)[number]["disposition"],
    string
  > = {
    shared: "Kept",
    copied: "Copied",
    rebased: "Rebased",
    gap: "Needs setup",
    excluded: "Not carried",
  };
  const groups = new Map<string, string[]>();
  for (const item of materialization) {
    const label = dispositionLabels[item.disposition];
    groups.set(label, [...(groups.get(label) ?? []), dimensionLabels[item.dimension]]);
  }
  return (
    <dl className="mt-2 space-y-0.5 text-[11px] leading-5 text-text-muted">
      {[...groups].map(([label, dimensions]) => (
        <div key={label} className="flex gap-1.5">
          <dt className="font-medium text-text-secondary">{label}</dt>
          <dd>{dimensions.join(", ")}</dd>
        </div>
      ))}
    </dl>
  );
}

function SummaryRow({
  icon,
  label,
  value,
}: {
  icon: React.ReactNode;
  label: string;
  value: string | number;
}) {
  return (
    <div className="flex items-center gap-2 text-text-secondary">
      <span className="text-text-muted">{icon}</span>
      <dt className="min-w-0 flex-1">{label}</dt>
      <dd className="font-medium tabular-nums text-text">{value}</dd>
    </div>
  );
}
