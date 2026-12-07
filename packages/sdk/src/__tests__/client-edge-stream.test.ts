import { AstraClient, chatRequestToWire } from '../client';
import { ASTRA_EDGE_ID_HEADER, PATH_AGENTS_EDGE, PATH_AGENTS_EDGE_HEARTBEAT, PATH_APPROVAL_RESPOND, PATH_CHAT_STREAM, joinApiPath } from '../paths';
import { SSEClient } from '../sse-client';
import type { ApprovalResolvedEvent, StreamEventType } from '../index';

// ─── Mock stream (same idea as sse-client tests) ──────────────────

function createMockStream(chunks: string[]) {
  const enc = new TextEncoder();
  let i = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (i < chunks.length) {
        controller.enqueue(enc.encode(chunks[i]));
        i++;
      } else {
        controller.close();
      }
    },
  });
}

let originalFetch: typeof globalThis.fetch;

beforeEach(() => {
  originalFetch = globalThis.fetch;
});

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe('AstraClient — streamChat', () => {
  it('exposes an approval settlement as a typed stream event', async () => {
    const type: StreamEventType = 'approval_resolved';
    const receipt: ApprovalResolvedEvent = {
      type, run_id: 'run1', request_id: 'approval1',
      decision: 'allow_session', disposition: 'superseded',
    };
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true, status: 200, headers: new Headers(),
      body: createMockStream([`data: ${JSON.stringify(receipt)}\n\n`]),
    });
    const client = new AstraClient({ baseUrl: 'http://localhost:8000', accessToken: 't' });
    const received: ApprovalResolvedEvent[] = [];
    const stream = client.streamChat({ message: 'hello', modelSelection: { offeringId: 'offer-gpt' } }, {
      onEvent: (event) => {
        if (event.type === 'approval_resolved') received.push(event);
      },
    });
    try {
      await vi.waitFor(() => expect(received).toEqual([receipt]));
    } finally {
      stream.close();
    }
  });

  it('POSTs to /chat/stream with wire body, Bearer token, and yields SSE events', async () => {
    const events: string[] = [];
    const chunks = [
      'data: {"type":"session_info","session_id":"s1"}\n\n',
      'data: {"type":"text_delta","content":"hi"}\n\n',
    ];
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      statusText: 'OK',
      body: createMockStream(chunks),
      headers: new Headers(),
    } as unknown as Response);

    const client = new AstraClient({
      baseUrl: 'http://localhost:8000',
      accessToken: 'tok-1',
    });
    const sse: SSEClient = client.streamChat(
      { message: 'hello', modelSelection: { offeringId: 'offer-gpt' } },
      {
        onEvent: (e) => {
          if (e.type === 'session_info' || e.type === 'text_delta') events.push(e.type);
        },
      },
    );

    await new Promise((r) => setTimeout(r, 80));
    sse.close();

    const [url, init] = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0] as [string, RequestInit];
    expect(String(url).endsWith(PATH_CHAT_STREAM)).toBe(true);
    expect(init.method).toBe('POST');
    const headers = new Headers(init.headers);
    expect(headers.get('Authorization')).toBe('Bearer tok-1');
    expect(init.body).toBe(
      JSON.stringify(
        chatRequestToWire({
          message: 'hello',
          modelSelection: { offeringId: 'offer-gpt' },
        }),
      ),
    );
    expect(events).toEqual(['session_info', 'text_delta']);
  });

  it('applies pathPrefix to stream URL', async () => {
    globalThis.fetch = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      body: createMockStream([]),
      headers: new Headers(),
    } as unknown as Response);

    const client = new AstraClient({
      baseUrl: 'http://localhost:8000',
      pathPrefix: '/api',
      accessToken: 'x',
    });
    const sse = client.streamChat(
      { message: 'a', modelSelection: { offeringId: 'offer-gpt' } },
      { onEvent: () => {} },
    );
    await new Promise((r) => setTimeout(r, 30));
    sse.close();
    const url = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0][0] as string;
    expect(url).toBe('http://localhost:8000' + joinApiPath('/api', PATH_CHAT_STREAM));
  });
});

describe('AstraClient — thin edge / approval', () => {
  function okFetch() {
    return vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      text: () => Promise.resolve('{}'),
      json: () => Promise.resolve({}),
      headers: new Headers(),
    } as unknown as Response);
  }

  it('postApprovalRespond posts to /approval/respond with JSON', async () => {
    globalThis.fetch = okFetch();
    const c = new AstraClient({ baseUrl: 'http://localhost:8000', accessToken: 't' });
    await c.postApprovalRespond({
      request_id: 'r1',
      decision: 'allow',
      session_id: 's1',
      run_id: 'run1',
    });
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(String(call[0]).endsWith(PATH_APPROVAL_RESPOND)).toBe(true);
    expect((call[1] as { method: string }).method).toBe('POST');
    expect(JSON.parse((call[1] as { body: string }).body as string)).toEqual({
      request_id: 'r1',
      decision: 'allow',
      session_id: 's1',
      run_id: 'run1',
    });
  });

  it('passes a protected write approval from the stream to the approval endpoint', async () => {
    const approval = {
      type: 'approval_required', request_id: 'r1', tool: 'bash',
      approval_kind: 'protected_bash_write', detail: '{"command":"touch .claude/a"}',
    };
    globalThis.fetch = vi.fn()
      .mockResolvedValueOnce({
        ok: true, status: 200, statusText: 'OK',
        body: createMockStream([`data: ${JSON.stringify(approval)}\n\n`]), headers: new Headers(),
      } as unknown as Response)
      .mockResolvedValueOnce({
        ok: true, status: 200, text: () => Promise.resolve('{}'), json: () => Promise.resolve({}), headers: new Headers(),
      } as unknown as Response);
    const client = new AstraClient({ baseUrl: 'http://localhost:8000', accessToken: 't' });
    let complete!: () => void;
    const responded = new Promise<void>((resolve) => { complete = resolve; });
    const sse = client.streamChat({ message: 'hello', modelSelection: { offeringId: 'offer' } }, {
      onEvent: (event) => {
        if (event.type === 'approval_required') {
          void client.postApprovalRespond({
            request_id: event.request_id, tool_name: event.tool, approval_kind: event.approval_kind,
            decision: 'allow', session_id: 's1', run_id: 'run1',
          }).then(complete);
        }
      },
    });
    await responded;
    sse.close();
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[1] as [string, RequestInit];
    expect(call[0].endsWith(PATH_APPROVAL_RESPOND)).toBe(true);
    expect(JSON.parse(call[1].body as string)).toMatchObject({
      request_id: 'r1', tool_name: 'bash', approval_kind: 'protected_bash_write', decision: 'allow',
    });
  });

  it('registerEdge POST /agents/edge and optional X-Astra-Edge-Id', async () => {
    globalThis.fetch = okFetch();
    const c = new AstraClient({ baseUrl: 'http://localhost:8000', accessToken: 't' });
    await c.registerEdge(
      { edge_agent_id: 'e1' },
      { edgeTransportId: 'transport-z' },
    );
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(String(call[0]).endsWith(PATH_AGENTS_EDGE)).toBe(true);
    expect((call[1] as { headers: Record<string, string> }).headers[ASTRA_EDGE_ID_HEADER]).toBe('transport-z');
  });

  it('postEdgeHeartbeat POST /agents/edge/heartbeat and optional X-Astra-Edge-Id', async () => {
    globalThis.fetch = okFetch();
    const c = new AstraClient({ baseUrl: 'http://localhost:8000', accessToken: 't' });
    await c.postEdgeHeartbeat({ edge_agent_id: 'e1' }, { edgeTransportId: 'tr' });
    const call = (globalThis.fetch as ReturnType<typeof vi.fn>).mock.calls[0];
    expect(String(call[0]).endsWith(PATH_AGENTS_EDGE_HEARTBEAT)).toBe(true);
    expect((call[1] as { headers: Record<string, string> }).headers[ASTRA_EDGE_ID_HEADER]).toBe('tr');
  });
});
