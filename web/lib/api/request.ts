import { WebApiError, readHttpErrorStatus } from '@/lib/api/errors';

export async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
  });

  if (!response.ok) {
    let detail = `${response.status} ${response.statusText}`.trim();
    let code: string | undefined;
    let requestId = response.headers?.get('x-request-id') ?? undefined;
    let upstreamStatus: number | undefined;
    try {
      const body = await response.json() as {
        error?: string; detail?: string; code?: string; request_id?: string; http_status?: unknown;
      };
      detail = body.error ?? body.detail ?? detail;
      code = body.code;
      requestId ??= body.request_id;
      upstreamStatus = readHttpErrorStatus(body.http_status);
    } catch {
      // Gateway and transport failures can lack a JSON envelope.
    }
    const cause = upstreamStatus && upstreamStatus !== response.status
      ? new WebApiError(upstreamStatus, detail, code, { requestId })
      : undefined;
    throw new WebApiError(response.status, detail, code, { requestId, cause });
  }

  return (await response.json()) as T;
}

export function toQuery(params: Record<string, string | number | boolean | null | undefined>) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && `${value}`.length > 0) {
      query.set(key, `${value}`);
    }
  }
  const text = query.toString();
  return text ? `?${text}` : '';
}
