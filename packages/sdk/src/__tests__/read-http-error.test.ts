import { readAstraError, readHttpErrorMessage, SSEClient } from '../index';

function responseOf(
  status: number,
  body: string,
  statusText = 'Error',
  textError?: Error,
): Response {
  return {
    status,
    statusText,
    text: textError
      ? () => Promise.reject(textError)
      : () => Promise.resolve(body),
  } as unknown as Response;
}

describe('readHttpErrorMessage', () => {
  it.each([
    {
      name: 'Axum-style detail',
      res: responseOf(500, JSON.stringify({ detail: 'Resource limit' })),
      want: 'Resource limit',
    },
    {
      name: 'message field',
      res: responseOf(400, JSON.stringify({ message: 'bad input' })),
      want: 'bad input',
    },
    {
      name: 'error as string',
      res: responseOf(502, JSON.stringify({ error: 'upstream' })),
      want: 'upstream',
    },
    {
      name: 'error as object with message',
      res: responseOf(503, JSON.stringify({ error: { message: 'nested' } })),
      want: 'nested',
    },
    {
      name: 'blank detail falls through to a usable message without trimming it',
      res: responseOf(400, JSON.stringify({ detail: '  \n', message: '  Try again  ' })),
      want: '  Try again  ',
    },
    {
      name: 'blank message falls through to a nested error',
      res: responseOf(503, JSON.stringify({ message: '\t', error: { message: 'Busy' } })),
      want: 'Busy',
    },
    {
      name: 'only blank error fields fall back to the HTTP status',
      res: responseOf(503, JSON.stringify({ detail: '  ', error: { message: '\t' } }), 'Unavailable'),
      want: '503 Unavailable',
    },
    {
      name: 'a machine-readable code remains useful when the message is blank',
      res: responseOf(403, JSON.stringify({ error: ' ', code: 'access_denied' })),
      want: 'access_denied',
    },
    {
      name: 'an Astra error code can be the only diagnostic',
      res: responseOf(403, JSON.stringify({ error_code: 'permission_denied' })),
      want: 'permission_denied',
    },
    {
      name: 'a nested gateway code survives an empty message',
      res: responseOf(503, JSON.stringify({ message: '', error: { code: 'overloaded' } })),
      want: 'overloaded',
    },
    {
      name: 'detail wins over message when both set',
      res: responseOf(400, JSON.stringify({ detail: 'd', message: 'm' })),
      want: 'd',
    },
  ])('$name', async ({ res, want }) => {
    await expect(readHttpErrorMessage(res)).resolves.toBe(want);
  });

  it('returns raw text when not JSON', async () => {
    const res = responseOf(500, 'plain text error');
    await expect(readHttpErrorMessage(res)).resolves.toBe('plain text error');
  });

  it('returns raw text when JSON without known keys', async () => {
    const res = responseOf(500, JSON.stringify({ other: 1 }));
    await expect(readHttpErrorMessage(res)).resolves.toBe('{"other":1}');
  });

  it('returns status line when body empty', async () => {
    const res = responseOf(404, '   ', 'Not Found');
    await expect(readHttpErrorMessage(res)).resolves.toBe('404 Not Found');
  });

  it('returns status line when .text() rejects (outer catch)', async () => {
    const res = responseOf(500, '', 'Error', new Error('read failed'));
    await expect(readHttpErrorMessage(res)).resolves.toBe('500 Error');
  });

  it('trims status line (no trailing space issue)', async () => {
    const res = { status: 401, statusText: '', text: () => Promise.resolve('') } as unknown as Response;
    await expect(readHttpErrorMessage(res)).resolves.toBe('401');
  });
});

it('preserves the same cause on REST and rejected chat requests without replaying a POST', async () => {
  const response = Response.json({
    detail: ' ', code: '', error_code: 'quota_exceeded', request_id: 'r1', retryable: true,
  }, { status: 429, statusText: 'Too Many Requests' });
  await expect(readAstraError(response.clone())).resolves.toMatchObject({
    detail: 'quota_exceeded', code: 'quota_exceeded', requestId: 'r1',
  });
  await expect(readHttpErrorMessage(response.clone())).resolves.toBe('quota_exceeded');

  const onEvent = vi.fn();
  const transport = vi.fn().mockResolvedValue(response);
  await new SSEClient({ url: 'https://example.test/chat', method: 'POST', transport, onEvent }).connect();
  expect(transport).toHaveBeenCalledOnce();
  expect(onEvent).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
    type: 'error', http_status: 429, message: 'quota_exceeded',
    error_code: 'quota_exceeded', request_id: 'r1', retryable: false,
  }));
});
