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
  observeWorkBranchCreationAction,
  observeWorkBranchDeletionAction,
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

const FORK_POLL_DELAYS_MS = [500, 1_000, 2_000, 4_000, 4_000, 4_000] as const;
const DELETION_POLL_DELAYS_MS = [500, 1_000, 2_000, 4_000, 4_000, 4_000] as const;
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
  const actionIds = useRef(new Map<string, string>());
  const [forkRequest, setForkRequest] =
    useState<Parameters<typeof createWorkBranchAction>[0] | null>(null);
  const forkPollAttempt = useRef(0);
  const [forkOperation, setForkOperation] =
    useState<WorkBranchCreationOperationV1 | null>(null);
  const [forkStarting, setForkStarting] = useState(false);
  const [forkStopping, setForkStopping] = useState(false);
  const [forkError, setForkError] = useState<string | null>(null);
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
  const [deletionConfirmation, setDeletionConfirmation] = useState<string | null>(null);
  const [deletionOperation, setDeletionOperation] =
    useState<WorkBranchDeletionOperationV1 | null>(null);
  const [deletionCheckError, setDeletionCheckError] = useState<string | null>(null);
  const deletionPollAttempt = useRef(0);
  const checkingDeletion = useRef(false);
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
  const canFork = forkRequest !== null || (committedHead?.completed_turn ?? 0) > 0;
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

  // Pending and completed deletion can share a Work revision. Invalidate
  // reads whenever their displayed page is replaced, even at that revision.
  useLayoutEffect(() => {
    setArchivePageLoading(false);
    return () => {
      archiveGeneration.current += 1;
    };
  }, [archivePage]);

  const acceptDeletionOperation = useCallback(
    (operation: WorkBranchDeletionOperationV1) => {
      setDeletionCheckError(null);
      if (operation.state === "pending") {
        setDeletionConfirmation(null);
        setDeletionOperation({ ...operation });
        setArchivePage((current) =>
          current && current.work_revision < operation.work_revision
            ? { ...current, work_revision: operation.work_revision }
            : current,
        );
        return;
      }
      setDeletionOperation(null);
      setDeletionConfirmation(null);
      actionIds.current.delete(`delete:${operation.branch_id}`);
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
    },
    [router, toast],
  );

  const observeDeletion = useCallback(async () => {
    if (deletionOperation?.state !== "pending" || checkingDeletion.current) return;
    // The timer and the manual button observe the same operation.
    checkingDeletion.current = true;
    try {
      const result = await observeWorkBranchDeletionAction({
        workId: overview.work_id,
        branchId: deletionOperation.branch_id,
        operationId: deletionOperation.operation_id,
      });
      if (result.ok) {
        acceptDeletionOperation(result.operation);
        return;
      }
      if (!result.retryable) {
        // A router refresh preserves client state. Release the stale operation
        // without treating a missing receipt as successful deletion.
        setDeletionOperation(null);
        setDeletionCheckError(null);
        setRetentionError("Deletion could not be confirmed. Refreshing archived approaches.");
        router.refresh();
        return;
      }
    } catch {
      // A lost observation leaves the same durable operation safe to check.
    } finally {
      checkingDeletion.current = false;
    }
    setDeletionCheckError("Could not load deletion progress. It is safe to check again.");
  }, [acceptDeletionOperation, deletionOperation, overview.work_id, router]);

  useEffect(() => {
    if (deletionOperation?.state !== "pending") return;
    const delay = DELETION_POLL_DELAYS_MS[deletionPollAttempt.current];
    if (delay === undefined) return;
    const timer = window.setTimeout(() => {
      deletionPollAttempt.current += 1;
      void observeDeletion();
    }, delay);
    return () => window.clearTimeout(timer);
  }, [deletionOperation, observeDeletion]);

  const acceptForkOperation = useCallback(
    (operation: WorkBranchCreationOperationV1) => {
      if (operation.state === "pending") {
        // Observation may return referentially identical data; each durable
        // observation still advances the bounded polling schedule.
        setForkOperation({ ...operation });
        return;
      }
      setForkOperation(null);
      setForkRequest(null);
      if (operation.state === "succeeded" && operation.outcome === "created") {
        router.push(
          `/works/${encodeURIComponent(overview.work_id)}?branch=${encodeURIComponent(operation.child_branch_id)}`,
        );
        return;
      }
      if (
        operation.outcome === "branch_revision_conflict" ||
        operation.outcome === "cursor_conflict"
      ) {
        setForkError(
          "This approach advanced before the alternative was created. Loading its latest saved turn.",
        );
        router.refresh();
        return;
      }
      setForkError(
        operation.outcome === "capacity_exceeded"
          ? "This Work already has the maximum number of active alternatives."
          : "Alternative creation stopped before it became visible.",
      );
    },
    [overview.work_id, router],
  );

  useEffect(() => {
    if (forkOperation?.state !== "pending") return;
    const pollDelay = FORK_POLL_DELAYS_MS[forkPollAttempt.current];
    if (pollDelay === undefined) {
      setForkOperation(null);
      setForkError(
        "The alternative is taking longer than expected. Try again to check the same durable request.",
      );
      return;
    }
    let cancelled = false;
    const timer = window.setTimeout(async () => {
      try {
        forkPollAttempt.current += 1;
        const result = await observeWorkBranchCreationAction({
          workId: overview.work_id,
          originBranchId: branchId,
          operationId: forkOperation.operation_id,
        });
        if (cancelled) return;
        if (!result.ok) {
          setForkOperation(null);
          setForkError(
            result.retryable
              ? "The alternative is still being created. Try again to check its durable result."
              : "The alternative could not be observed.",
          );
          return;
        }
        acceptForkOperation(result.operation);
      } catch {
        if (!cancelled) {
          setForkOperation(null);
          setForkError(
            "The alternative is still being created. Try again to check its durable result.",
          );
        }
      }
    }, pollDelay);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [acceptForkOperation, branchId, forkOperation, overview.work_id]);

  useEffect(() => {
    setForkRequest(null);
    forkPollAttempt.current = 0;
    setForkOperation(null);
    setForkError(null);
  }, [branchId]);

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
    kind: "archive" | "restore",
    branch: Pick<WorkArchivedBranchEntryV1, "branch_id" | "branch_revision">,
    expectedWorkRevision: number,
  ) {
    if (retentionPending) return;
    const actionKey = `${kind}:${branch.branch_id}`;
    const requestId =
      actionIds.current.get(actionKey) ??
      `work-branch:${kind}:${crypto.randomUUID()}`;
    actionIds.current.set(actionKey, requestId);
    setRetentionPending(branch.branch_id);
    setRetentionError(null);
    try {
      const result = await changeWorkBranchRetentionAction({
        workId: overview.work_id,
        branchId: branch.branch_id,
        requestId,
        expectedWorkRevision,
        expectedBranchRevision: branch.branch_revision,
        kind,
      });
      if (!result.ok) {
        if (result.status === 409 && result.code === "work_branch_active") {
          setRetentionError(
            "This approach still has a running turn. Let it finish or stop it before archiving.",
          );
        } else if (result.status === 409 || result.status === 404) {
          actionIds.current.delete(actionKey);
          setRetentionError(
            "The Work changed before this action completed. Loading the current approaches.",
          );
          router.refresh();
        } else {
          setRetentionError(
            result.retryable
              ? "The change was not confirmed. You can safely try the same action again."
              : "This approach cannot be changed in the current Work state.",
          );
        }
        return;
      }
      actionIds.current.delete(actionKey);
      toast.addToast(
        kind === "archive" ? "Approach archived." : "Approach restored.",
        "info",
      );
      const targetBranchId =
        kind === "archive" ? deliveryBranch.branch_id : branch.branch_id;
      router.push(
        `/works/${encodeURIComponent(overview.work_id)}?branch=${encodeURIComponent(targetBranchId)}`,
      );
      router.refresh();
    } catch {
      setRetentionError(
        "The change was not confirmed. You can safely try the same action again.",
      );
    } finally {
      setRetentionPending(null);
    }
  }

  async function deleteArchivedBranch(branch: WorkArchivedBranchEntryV1) {
    if (retentionPending || deletionOperation?.state === "pending") return;
    const actionKey = `delete:${branch.branch_id}`;
    const requestId =
      actionIds.current.get(actionKey) ??
      `work-branch:delete:${crypto.randomUUID()}`;
    actionIds.current.set(actionKey, requestId);
    deletionPollAttempt.current = 0;
    setRetentionPending(branch.branch_id);
    setRetentionError(null);
    try {
      const result = await deleteWorkBranchAction({
        workId: overview.work_id,
        branchId: branch.branch_id,
        requestId,
        expectedWorkRevision: archivePage?.work_revision ?? branchCatalog.work_revision,
        expectedBranchRevision: branch.branch_revision,
      });
      if (!result.ok) {
        if (result.status === 409 || result.status === 404) {
          actionIds.current.delete(actionKey);
          setDeletionConfirmation(null);
          setRetentionError(
            "The Work changed before deletion began. Loading the current approaches.",
          );
          router.refresh();
        } else {
          setRetentionError(
            result.retryable
              ? "Deletion was not confirmed. You can safely retry the same durable request."
              : "This archived approach cannot be deleted in its current state.",
          );
        }
        return;
      }
      acceptDeletionOperation(result.operation);
    } catch {
      setRetentionError(
        "Deletion was not confirmed. You can safely retry the same durable request.",
      );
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
    if (forkStarting || forkOperation?.state === "pending") return;
    let request = forkRequest;
    if (!request) {
      if (!committedHead || committedHead.completed_turn === 0) return;
      request = {
        workId,
        originBranchId: branchId,
        requestId: `work-alternative:${crypto.randomUUID()}`,
        expectedBranchRevision: selectedBranch.branch_revision,
        committedCursor: committedHead,
      };
      setForkRequest(request);
    }
    setForkError(null);
    setForkStarting(true);
    forkPollAttempt.current = 0;
    try {
      const result = await createWorkBranchAction(request);
      if (!result.ok) {
        if (!result.retryable) setForkRequest(null);
        setForkError(
          result.retryable
            ? "Alternative creation did not finish. It is safe to try again."
            : "An alternative cannot be created from the current saved turn.",
        );
        return;
      }
      acceptForkOperation(result.operation);
    } catch {
      setForkError("Alternative creation did not finish. It is safe to try again.");
    } finally {
      setForkStarting(false);
    }
  }

  async function stopAlternativeCreation() {
    if (forkOperation?.state !== "pending" || forkStopping) return;
    setForkStopping(true);
    try {
      const result = await abortWorkBranchCreationAction({
        workId: overview.work_id,
        originBranchId: branchId,
        operationId: forkOperation.operation_id,
      });
      if (!result.ok) {
        setForkError(
          result.retryable
            ? "The stop request did not finish. The operation remains safe to observe."
            : "The alternative already reached a durable result.",
        );
        return;
      }
      setForkRequest(null);
      forkPollAttempt.current = 0;
      setForkOperation(null);
      setForkError("Alternative creation stopped before it became visible.");
    } catch {
      setForkError("The stop request did not finish. The operation remains safe to observe.");
    } finally {
      setForkStopping(false);
    }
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
      <Button size="sm" variant="ghost" onClick={() => void observeDeletion()}>
        Check progress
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
                  onChange={(event) =>
                    router.push(
                      `/works/${encodeURIComponent(overview.work_id)}?branch=${encodeURIComponent(event.target.value)}`,
                    )
                  }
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
                  {forkError ? (
                    <p role="alert" className="mt-2 text-xs leading-5 text-danger">
                      {forkError}
                    </p>
                  ) : null}
                </div>
                <div className="flex shrink-0 items-center gap-2">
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
                  {forkOperation?.state === "pending" ? (
                    <Button
                      size="sm"
                      variant="ghost"
                      disabled={forkStopping}
                      onClick={() => void stopAlternativeCreation()}
                    >
                      {forkStopping ? "Stopping…" : "Stop creating"}
                    </Button>
                  ) : (
                    <Button
                      size="sm"
                      variant="secondary"
                      leadingIcon={GitFork}
                      disabled={!canFork || forkStarting}
                      onClick={() => void createAlternative()}
                    >
                      {forkStarting ? "Creating…" : "Start a separate approach"}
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
              {deletionCheckError && deletionProgress ? (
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
                      const confirming = deletionConfirmation === branch.branch_id;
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
                                  onClick={() => void deleteArchivedBranch(branch)}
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
                                    setDeletionConfirmation(branch.branch_id)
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
