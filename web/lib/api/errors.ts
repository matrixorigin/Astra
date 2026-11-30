export class WebApiError extends Error {
  readonly status: number;
  readonly detail: string;
  readonly code?: string;
  readonly requestId?: string;
  readonly phase?: string;

  constructor(status: number, detail: string, code?: string, options?: ErrorOptions & { requestId?: string; phase?: string }) {
    super(detail, options);
    this.name = "WebApiError";
    this.status = status;
    this.detail = detail;
    this.code = code;
    this.requestId = options?.requestId;
    this.phase = options?.phase;
  }
}

export const WEB_CHAT_NOT_FOUND = "web_chat_not_found";

export function readHttpErrorStatus(value: unknown): number | undefined {
  return typeof value === "number" && Number.isInteger(value) && value >= 400 && value <= 599 ? value : undefined;
}

export function streamObservationInterrupted(diagnostic?: string, cause?: WebApiError) {
  if (cause?.code === "stream_observation_interrupted") return cause;
  return new WebApiError(502,
    [diagnostic, "The run stream was interrupted. Reconnect to continue observing this run."].filter(Boolean).join("\n"),
    "stream_observation_interrupted", cause && { cause, requestId: cause.requestId });
}

export function isAuthRequiredError(error: unknown) {
  return error instanceof Error && error.message === "AUTH_REQUIRED";
}

export function isNotFoundError(error: unknown): error is WebApiError {
  return error instanceof WebApiError && error.status === 404;
}

export function isWebChatNotFoundError(error: unknown) {
  return isNotFoundError(error) && error.code === WEB_CHAT_NOT_FOUND;
}
