"use client";

import type { WorkBranchCreationOperationV1, WorkBranchDeletionOperationV1 } from "@astra/sdk";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import type { WorkActionError } from "@/lib/work-action-error";

const BRANCH_POLL_DELAYS_MS = [500, 1_000, 2_000, 4_000, 4_000, 4_000] as const;

type BranchOperation = WorkBranchCreationOperationV1 | WorkBranchDeletionOperationV1;
type Progress<T> = { ok: true; operation: T } | WorkActionError;

function progressPath(operation: BranchOperation) {
  const fork = "origin_branch_id" in operation;
  const parts = [
    "works", operation.work_id, "branches", fork ? operation.origin_branch_id : operation.branch_id,
    "operations", fork ? "fork" : "deletion", operation.operation_id,
  ];
  return "/api/" + parts.map(encodeURIComponent).join("/");
}

async function readBranchProgress<T extends BranchOperation>(operation: T, signal: AbortSignal) {
  const path = progressPath(operation);
  const response = await fetch(path, {
    cache: "no-store",
    signal: AbortSignal.any([signal, AbortSignal.timeout(20_000)]),
  });
  const result: Progress<T> = await response.json();
  if (response.ok && result.ok === true && progressPath(result.operation) === path) return result;
  if (!response.ok && result.ok === false && result.status === response.status &&
      typeof result.retryable === "boolean") return result;
  throw new Error("Invalid Work progress response.");
}

// Manual and scheduled checks share one read. Ordinary renders must not
// restart it or consume additional attempts.
export function useBranchProgress<T extends BranchOperation>(
  operation: T | null,
  callbacks: {
    onProgress: (next: T) => void;
    onFailure: (retryable: boolean) => void;
    onExhausted?: () => void;
  },
) {
  const attempt = useRef(0);
  const [checking, setChecking] = useState(false);
  const settle = useEffectEvent((result: Progress<T> | null) => {
    setChecking(false);
    if (result?.ok) {
      callbacks.onProgress(result.operation);
      if (result.operation.state === "pending" && attempt.current >= BRANCH_POLL_DELAYS_MS.length) {
        callbacks.onExhausted?.();
      }
    } else {
      // Leave a failed observation to the user. Never retry the mutation here.
      attempt.current = BRANCH_POLL_DELAYS_MS.length;
      callbacks.onFailure(result?.retryable ?? true);
    }
  });

  useEffect(() => {
    if (operation?.state !== "pending") {
      attempt.current = 0;
      setChecking(false);
      return;
    }
    if (!checking) {
      const delay = BRANCH_POLL_DELAYS_MS[attempt.current];
      if (delay === undefined) return;
      const timer = window.setTimeout(() => {
        attempt.current++;
        setChecking(true);
      }, delay);
      return () => window.clearTimeout(timer);
    }

    const controller = new AbortController();
    void readBranchProgress(operation, controller.signal).catch(() => null).then((result) => {
      if (!controller.signal.aborted) settle(result);
    });
    return () => controller.abort();
  }, [checking, operation]);

  return { checking, check: () => setChecking(true) };
}
