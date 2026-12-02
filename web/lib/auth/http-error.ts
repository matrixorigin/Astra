import { NextResponse } from "next/server";
import { RuntimeClientError } from "@/lib/runtime-client/errors";

export function authRequiredResponse(): NextResponse {
  return NextResponse.json({ error: "AUTH_REQUIRED" }, { status: 401 });
}

export function authErrorResponse(error: unknown, diagnostics?: Record<string, unknown>): NextResponse {
  return NextResponse.json(
    {
      ...diagnostics,
      error:
        error instanceof Error ? error.message : "Authentication unavailable.",
    },
    {
      status: error instanceof RuntimeClientError ? (error.status ?? 503) : 503,
    },
  );
}
