import { describe, expect, it } from "vitest";
import { isArtifactPublicationV1 } from "../artifact-publication";
const identity = { type: "artifact_publication", schema_version: 1, run_id: "run-1", turn_id: "turn-1",
  execution_owner_generation: 1, artifact_type: "explain_analyze_snapshot", recorded: true };
describe("artifact publication", () => {
  it("distinguishes readable reports and failures that could not be retained", () => {
    expect(isArtifactPublicationV1({ ...identity, status: "published", handle: `artifact://session/explain-analyze/${"a".repeat(64)}` })).toBe(true);
    expect(isArtifactPublicationV1({ ...identity, recorded: false, status: "unavailable", reason_code: "storage_failed", message: "Report storage failed." })).toBe(true);
    expect(isArtifactPublicationV1({ ...identity, status: "published", handle: "/tmp/report.md" })).toBe(false);
    expect(isArtifactPublicationV1({ ...identity, status: "published" })).toBe(false);
  });
  it.each([
    ["run_id", 256, "界"],
    ["turn_id", 256, "🙂"],
    ["reason_code", 64, "é"],
    ["message", 512, "界"],
  ] as const)("validates %s by UTF-8 bytes", (field, limit, character) => {
    const encoder = new TextEncoder();
    const width = encoder.encode(character).length;
    const atLimit = character.repeat(Math.floor(limit / width)) + "a".repeat(limit % width);
    const notice = { ...identity, status: "unavailable", reason_code: "not_retained", message: "Not retained." };
    expect(encoder.encode(atLimit)).toHaveLength(limit);
    expect(isArtifactPublicationV1({ ...notice, [field]: atLimit })).toBe(true);
    expect(isArtifactPublicationV1({ ...notice, [field]: atLimit + "a" })).toBe(false);
  });
});
