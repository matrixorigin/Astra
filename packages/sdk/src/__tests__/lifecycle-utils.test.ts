import { describe, expect, test } from "vitest";
import { normalizeRunWaitingFor } from "../index";
import {
  extractBlockedReason,
  projectRunWaitingState,
  normalizeToolStatus,
  planStepResultStatus,
  toolTerminalStatus,
} from "../lifecycle-utils";

describe("lifecycle utils", () => {
  test.each([undefined, null, "", " \t ", " WaItInG:  "])(
    "defaults an empty reason (%j) to user_resume only for paused runs",
    (value) => {
      expect(normalizeRunWaitingFor("paused", value)).toBe("user_resume");
      expect(normalizeRunWaitingFor("waiting", value)).toBeUndefined();
    },
  );

  test.each(["paused", "waiting"])("preserves the explicit reason for %s runs", (status) => {
    expect(normalizeRunWaitingFor(status, " WaItInG:  Check Queue ")).toBe("Check Queue");
    expect(normalizeRunWaitingFor(status, " Check Queue ")).toBe("Check Queue");
  });

  test.each([
    [{ waiting_for: "  ", reason: "  Waiting: executor_offline " }, "executor_offline", true],
    [{ waiting_for: "waiting:", reason: "", error_kind: "transport_disconnected" }, "transport_disconnected", true],
    [{ waiting_for: "Model response", reason: "executor_offline" }, "Model response", false],
    [{ waiting_for: null, error_kind: "waiting:  " }, "waiting", false],
  ] as const)("projects the first usable waiting reason from %j", (event, waitingFor, blocked) => {
    expect(projectRunWaitingState(event)).toEqual({
      status: blocked ? "blocked" : "waiting", waitingFor, blocked,
    });
  });

  test("requires a blocked signal and preserves the first usable diagnostic", () => {
    const event = { reason: " ", error_kind: " executor_offline " };
    expect(extractBlockedReason(event)).toBeNull();
    expect(extractBlockedReason({ ...event, type: "run_blocked" })).toBe("executor_offline");
    expect(extractBlockedReason({ blocked: true, reason: " " })).toBe("blocked");
  });

  test("normalizes only known tool statuses", () => {
    expect(normalizeToolStatus("done")).toBe("done");
    expect(normalizeToolStatus("completed")).toBe("done");
    expect(normalizeToolStatus("failed")).toBe("error");
    expect(normalizeToolStatus("timed_out")).toBe("error");
    expect(normalizeToolStatus("cancelled")).toBe("cancelled");
    expect(normalizeToolStatus("skipped")).toBe("skipped");
    expect(normalizeToolStatus("")).toBeUndefined();
    expect(normalizeToolStatus("ok")).toBeUndefined();
  });

  test("projects cancelled tool events before generic failure", () => {
    expect(
      toolTerminalStatus({
        type: "tool_transport_failed",
        success: false,
        error_kind: "cancelled",
      }),
    ).toBe("cancelled");
    expect(toolTerminalStatus({ status: "cancelled", success: false })).toBe(
      "cancelled",
    );
  });

  test("does not treat blank error_kind as failure", () => {
    expect(toolTerminalStatus({ type: "tool_call_end", error_kind: "" })).toBe(
      "done",
    );
  });

  test("does not let skipped flag override explicit done status", () => {
    expect(toolTerminalStatus({ status: "done", skipped: true })).toBe("done");
    expect(toolTerminalStatus({ skipped: true })).toBe("skipped");
    expect(toolTerminalStatus({ status: "skipped", success: false })).toBe(
      "skipped",
    );
  });

  test("projects failed plan step terminal aliases as errors", () => {
    expect(planStepResultStatus("error")).toBe("error");
    expect(planStepResultStatus("failed")).toBe("error");
    expect(planStepResultStatus("timed_out")).toBe("error");
    expect(planStepResultStatus("success")).toBe("done");
  });
});
