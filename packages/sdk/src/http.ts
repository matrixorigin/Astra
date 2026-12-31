type AstraErrorBody = {
  detail?: unknown;
  error?: unknown;
  message?: unknown;
  code?: unknown;
  error_code?: unknown;
  request_id?: unknown;
  category?: unknown;
  retryable?: unknown;
  action_hints?: unknown;
};

export type DecodedAstraError = {
  detail: string;
  code?: string;
  requestId?: string;
  category?: string;
  retryable?: boolean;
  actionHints?: string[];
};

function stringField(...values: unknown[]): string | undefined {
  return values.find((value): value is string => typeof value === 'string' && value.trim() !== '');
}

/** `Headers` or undici/VM instances where `instanceof Headers` is unreliable. */
export function isHeadersLike(headers: unknown): headers is Headers {
  if (!headers || typeof headers !== 'object' || Array.isArray(headers)) {
    return false;
  }
  return (
    headers instanceof Headers ||
    (
      'forEach' in headers &&
      typeof (headers as Headers).forEach === 'function'
    )
  );
}

/**
 * Map a Unicode string to a Fetch/undici ByteString that preserves UTF-8 wire
 * bytes. `Headers` encodes values as Latin-1, so passing a decoded JS string
 * such as "café" would send 0xe9 instead of UTF-8 0xc3 0xa9, and Chinese or
 * emoji subjects would throw. This is a header encoding helper, not a second
 * identity decoder: callers still use extractJwtSubject as the identity owner.
 */
export function utf8HeaderByteString(value: string): string {
  const bytes = new TextEncoder().encode(value);
  let encoded = "";
  for (const byte of bytes) {
    encoded += String.fromCharCode(byte);
  }
  return encoded;
}

/** Merge headers case-insensitively; later values replace earlier values. */
export function headersInitToRecord(
  base: Record<string, string>,
  initHeaders?: HeadersInit,
): Record<string, string> {
  const out: Record<string, string> = {};
  const names = new Map<string, string>();
  const set = (key: string, value: string) => {
    const name = key.toLowerCase();
    const previous = names.get(name);
    if (previous !== undefined) delete out[previous];
    out[key] = value;
    names.set(name, key);
  };
  Object.entries(base).forEach(([key, value]) => set(key, value));
  if (!initHeaders) return out;
  if (Array.isArray(initHeaders)) {
    for (const [key, value] of initHeaders) {
      set(key, value);
    }
    return out;
  }
  if (isHeadersLike(initHeaders)) {
    initHeaders.forEach((value, key) => set(key, value));
    return out;
  }
  Object.entries(initHeaders).forEach(([key, value]) => set(key, value));
  return out;
}

export function methodCanHaveJson(method: string): boolean {
  const normalized = method.toUpperCase();
  return normalized !== 'GET' && normalized !== 'HEAD';
}

async function readErrorBody(response: Response): Promise<string> {
  try {
    return await response.text();
  } catch {
    return '';
  }
}

export async function readAstraError(response: Response): Promise<DecodedAstraError> {
  return decodeAstraError(response, await readErrorBody(response));
}

/** Stream errors can include plain text or JSON sent without a content type. */
export async function readHttpErrorMessage(response: Response): Promise<string> {
  return decodeAstraError(response, await readErrorBody(response), 'stream').detail;
}

export function decodeAstraError(
  response: Response,
  text: string,
  source: 'rest' | 'stream' = 'rest',
): DecodedAstraError {
  const statusLine = `${response.status} ${response.statusText}`.trim();
  const requestId = stringField(response.headers?.get('x-request-id'));
  const transport = requestId ? { requestId } : {};
  if (!text?.trim()) {
    return { detail: statusLine, ...transport };
  }

  const stream = source === 'stream';
  if (!stream && !response.headers?.get('content-type')?.includes('application/json')) {
    return { detail: text.trim(), ...transport };
  }
  const fallback = stream ? text : statusLine;
  try {
    const body = JSON.parse(text) as AstraErrorBody;
    const nested = stream && body.error && typeof body.error === 'object'
      ? body.error as AstraErrorBody : undefined;
    const code = stringField(body.code, body.error_code, nested?.code, nested?.error_code);
    const traceId = requestId ?? stringField(body.request_id, nested?.request_id);
    const category = stringField(body.category);
    const fields = stream
      ? [body.detail, body.message, body.error, nested?.message]
      : [body.detail, body.error, body.message];
    // Preserve unrecognized gateway payloads, but never show a blank diagnostic.
    const noMessage = fields.some(value => typeof value === 'string') ? statusLine : fallback;
    const actionHints = Array.isArray(body.action_hints)
      ? body.action_hints.filter((value): value is string => typeof value === 'string')
      : undefined;
    return {
      detail: stringField(...fields) ?? code ?? noMessage,
      ...(code ? { code } : {}),
      ...(traceId ? { requestId: traceId } : {}),
      ...(category ? { category } : {}),
      ...(typeof body.retryable === 'boolean' ? { retryable: body.retryable } : {}),
      ...(actionHints ? { actionHints } : {}),
    };
  } catch {
    return { detail: fallback, ...transport };
  }
}

export async function readAstraErrorDetail(response: Response): Promise<string> {
  return (await readAstraError(response)).detail;
}

function decodeBase64UrlSegment(segment: string): string {
  const normalized = segment.replace(/-/g, '+').replace(/_/g, '/');
  const padded = normalized.padEnd(normalized.length + ((4 - (normalized.length % 4)) % 4), '=');
  const bytes = typeof atob === 'function'
    ? Uint8Array.from(atob(padded), (character) => character.charCodeAt(0))
    : Buffer.from(padded, 'base64');
  return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
}

function isBase64UrlSegment(segment: string, allowEmpty = false): boolean {
  if (!segment) {
    return allowEmpty;
  }
  return segment.length % 4 !== 1 && /^[A-Za-z0-9_-]+$/.test(segment);
}

export function extractJwtSubject(token: string): string | null {
  try {
    // RFC 7519 section 3.1: a JWT is exactly three base64url segments
    // (header.payload.signature) and the first segment is the encoded JOSE
    // header JSON object. Strings with any other shape are not JWTs and must
    // not report a subject.
    const segments = token.split('.');
    if (segments.length !== 3) {
      return null;
    }
    const [headerSegment, payloadSegment, signatureSegment] = segments;
    if (
      !isBase64UrlSegment(headerSegment) ||
      !isBase64UrlSegment(payloadSegment) ||
      !isBase64UrlSegment(signatureSegment, true)
    ) {
      return null;
    }
    const header = JSON.parse(decodeBase64UrlSegment(headerSegment)) as unknown;
    // RFC 7519 section 3.1: the JOSE header is a single JSON object.
    // JSON.parse yields typeof 'object' for arrays too, so reject them
    // explicitly to keep the fail-closed contract.
    if (typeof header !== 'object' || header === null || Array.isArray(header)) {
      return null;
    }
    const payload = JSON.parse(decodeBase64UrlSegment(payloadSegment)) as {
      sub?: unknown;
    };
    return typeof payload.sub === 'string' && payload.sub ? payload.sub : null;
  } catch {
    return null;
  }
}
