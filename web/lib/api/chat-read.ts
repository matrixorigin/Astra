import { AstraApiError } from "@astra/sdk";
import { NextResponse } from "next/server";
import { WebApiError } from "@/lib/api/errors";
import { authErrorResponse } from "@/lib/auth/http-error";

export const WEB_SESSION_READ_TIMEOUT_MS = 15_000;

export function beginChatRead(
  requestSignal: AbortSignal,
  chatId: string,
  observation?: { runId?: string; sessionId?: string },
) {
  const deadline = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS);
  const signal = requestSignal ? AbortSignal.any([requestSignal, deadline]) : deadline;
  return {
    signal,
    failure(phase: "authentication" | "conversation", error: unknown) {
      const cause = error instanceof Error ? error.cause ?? error : error;
      const upstream = cause instanceof AstraApiError ? cause : undefined;
      const timedOut = deadline.aborted && signal.reason === deadline.reason;
      const interrupted = observation && phase === "conversation";
      const local = error instanceof WebApiError ? error : undefined;
      const code = timedOut ? "chat_read_timeout"
        : local?.code ?? (interrupted ? "stream_observation_interrupted" : upstream?.code ?? "chat_read_unavailable");
      const diagnostics = {
        phase, code, http_status: upstream?.status, request_id: upstream?.requestId,
        ...(observation && { error_code: upstream?.code }),
      };
      if (!requestSignal?.aborted) {
        if (observation) {
          console.warn("astra_web_stream_projection_recovery_failed",
            { chat_id: chatId, run_id: observation.runId, session_id: observation.sessionId, ...diagnostics });
        } else {
          console.warn("astra_web_chat_read_failed", { chat_id: chatId, ...diagnostics });
        }
      }
      if (!timedOut && phase === "authentication") return authErrorResponse(error, diagnostics);
      return NextResponse.json({
        error: timedOut ? "Reading the chat timed out."
          : local?.detail ?? (interrupted ? "The run projection could not be recovered." : "Chat details could not be refreshed."),
        ...diagnostics,
      }, { status: timedOut ? 504 : local?.status ?? 502 });
    },
  };
}
