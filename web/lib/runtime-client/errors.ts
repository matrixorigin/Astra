import { AstraApiError, readAstraError, readAstraErrorDetail } from '@astra/sdk';

export type RuntimeErrorContext = {
  operation: string;
  path: string;
  status?: number;
  detail: string;
  code?: string;
  cause?: unknown;
};

export class RuntimeClientError extends Error {
  readonly operation: string;
  readonly path: string;
  readonly status?: number;
  readonly detail: string;
  readonly code?: string;
  override readonly cause?: unknown;

  constructor(context: RuntimeErrorContext) {
    super(context.detail, { cause: context.cause });
    this.name = 'RuntimeClientError';
    this.operation = context.operation;
    this.path = context.path;
    this.status = context.status === undefined ? undefined
      : Number.isInteger(context.status) && context.status >= 400 && context.status <= 599
        ? context.status : 502;
    this.detail = context.detail;
    this.code = context.code;
    this.cause = context.cause;
  }
}

export const readRuntimeErrorDetail = readAstraErrorDetail;

export async function runtimeHttpError(response: Response, operation: string, path: string): Promise<RuntimeClientError> {
  const { detail, code, category, retryable, actionHints, requestId } = await readAstraError(response);
  return new RuntimeClientError({
    operation, path, status: response.status, detail, code,
    cause: new AstraApiError(response.status, detail, path, code, category, retryable, actionHints, requestId),
  });
}

export function runtimeErrorDetail(error: unknown, fallback = 'Astra runtime request failed.'): string {
  if (error instanceof RuntimeClientError) {
    return error.detail;
  }
  if (error instanceof AstraApiError) {
    return error.body || error.message;
  }
  if (error instanceof Error) {
    return error.message;
  }
  return fallback;
}
