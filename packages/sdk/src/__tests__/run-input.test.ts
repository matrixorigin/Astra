import { AstraClient } from "../client";

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

function mockJsonResponse(body: unknown) {
  return vi.fn().mockResolvedValue(
    new Response(JSON.stringify(body), {
      status: 200,
      headers: { "content-type": "application/json" },
    }),
  );
}

function createClient() {
  return new AstraClient({
    baseUrl: "http://localhost:8000",
    accessToken: "test-access-token",
  });
}

describe("AstraClient — current run guidance", () => {
  test("submits deferred web input through the guide_current_run intent contract", async () => {
    const fetchMock = mockJsonResponse({
      run_id: "run/with slash",
      intent_id: "web-deferred:run-1:user-1",
      status: "accepted_remote",
      duplicate: true,
      event_index: 7,
    });
    globalThis.fetch = fetchMock;

    const result = await createClient().submitRunInput("run/with slash", {
      idempotencyKey: "web-deferred:run-1:user-1",
      input: {
        content: "Stop task A and investigate task B instead.",
        active_skills: [],
        active_tools: [],
      },
    });

    expect(result).toEqual({
      runId: "run/with slash",
      accepted: true,
      duplicate: true,
    });
    expect(fetchMock).toHaveBeenCalledOnce();
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe(
      "http://localhost:8000/chat/runs/run%2Fwith%20slash/intents",
    );
    expect(init.method).toBe("POST");
    expect(JSON.parse(init.body)).toEqual({
      intent_id: "web-deferred:run-1:user-1",
      delivery: "guide_current_run",
      input: {
        content: "Stop task A and investigate task B instead.",
        active_skills: [],
        active_tools: [],
      },
    });
  });

  test.each([
    ["accepted_local", true],
    ["accepted_remote", true],
    ["applied", true],
    ["returned", false],
  ])("maps intent status %s to accepted=%s", async (status, accepted) => {
    globalThis.fetch = mockJsonResponse({
      run_id: "run-1",
      intent_id: "intent-1",
      status,
      duplicate: false,
      event_index: 1,
    });

    const result = await createClient().submitRunInput("run-1", {
      idempotencyKey: "intent-1",
      input: { content: "Focus on the new requirement." },
    });

    expect(result).toEqual({
      runId: "run-1",
      accepted,
      duplicate: false,
    });
  });
});
