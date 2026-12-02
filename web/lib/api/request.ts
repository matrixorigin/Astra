import { WebApiError, readHttpErrorStatus } from '@/lib/api/errors';

export async function readWebResponseError(response: Response): Promise<WebApiError> {
  let body: Record<string, unknown> | null = null;
  try {
    body = await response.json() as Record<string, unknown> | null;
  } catch {
    // Gateways can return an empty or non-JSON error body.
  }
  const detail = typeof body?.error === 'string' ? body.error
    : typeof body?.detail === 'string' ? body.detail : `${response.status} ${response.statusText}`.trim();
  const code = typeof body?.code === 'string' ? body.code : undefined;
  const upstreamCode = typeof body?.error_code === 'string' ? body.error_code : undefined;
  const requestId = response.headers?.get('x-request-id') ??
    (typeof body?.request_id === 'string' ? body.request_id : undefined);
  const upstreamStatus = readHttpErrorStatus(body?.http_status);
  const cause = upstreamStatus !== undefined || (code && upstreamCode && code !== upstreamCode)
    ? new WebApiError(upstreamStatus ?? response.status, detail, upstreamCode, { requestId })
    : undefined;
  const phase = typeof body?.phase === 'string' ? body.phase : undefined;
  return new WebApiError(response.status, detail, code ?? upstreamCode, { requestId, cause, phase });
}

export async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
  });

  if (!response.ok) throw await readWebResponseError(response);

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
