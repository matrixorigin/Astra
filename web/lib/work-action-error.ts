import { AstraApiError } from "@astra/sdk";
import { RuntimeClientError } from "@/lib/runtime-client";

export type WorkActionError = {
  ok: false;
  status: number;
  code: string | null;
  retryable: boolean;
};

export function classifyWorkActionError(error: unknown): WorkActionError | null {
  if (error instanceof DOMException && error.name === "TimeoutError") {
    return { ok: false, status: 504, code: "work_observation_timeout", retryable: true };
  }
  if (!(error instanceof RuntimeClientError || error instanceof AstraApiError)) return null;
  const status = error.status ?? 500;
  // The SDK includes the original HTTP status even when decoding a success
  // body fails. That response cannot confirm the outcome of a write.
  if (status < 400 || status > 599) {
    return { ok: false, status: 502, code: "invalid_work_response", retryable: true };
  }
  const retryable = error instanceof AstraApiError ? error.retryable : undefined;
  return {
    ok: false,
    status,
    code: error.code ?? null,
    retryable: retryable ?? (status === 408 || status === 429 || status >= 500),
  };
}
