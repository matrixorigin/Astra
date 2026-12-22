import { describe, expect, it } from "vitest";
import { isArtifactPublicationV1 } from "../index";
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
  ] as const)("validates %s by its UTF-8 byte length", (field, limit, character) => {
    const notice = { ...identity, status: "unavailable", reason_code: "not_retained", message: "Not retained." };
    const encoder = new TextEncoder();
    const width = encoder.encode(character).length;
    const atLimit = character.repeat(Math.floor(limit / width)) + "a".repeat(limit % width);
    expect(encoder.encode(atLimit)).toHaveLength(limit);
    expect(isArtifactPublicationV1({ ...notice, [field]: atLimit })).toBe(true);
    expect(isArtifactPublicationV1({ ...notice, [field]: atLimit + "a" })).toBe(false);
    expect(isArtifactPublicationV1({ ...notice, [field]: "a".repeat(limit) })).toBe(true);
    expect(isArtifactPublicationV1({ ...notice, [field]: "a".repeat(limit + 1) })).toBe(false);
    expect(isArtifactPublicationV1({ ...notice, [field]: "" })).toBe(false);
    expect(isArtifactPublicationV1({ ...notice, [field]: 42 })).toBe(false);
  });

  it.each(["run_id", "turn_id"] as const)("applies the byte limit to %s for a published artifact", (field) => {
    const publication = { ...identity, status: "published", handle: `artifact://session/explain-analyze/${"a".repeat(64)}` };
    expect(isArtifactPublicationV1({ ...publication, [field]: "🙂".repeat(64) })).toBe(true);
    expect(isArtifactPublicationV1({ ...publication, [field]: "🙂".repeat(64) + "a" })).toBe(false);
  });

  it("still rejects control characters in unavailable messages", () => {
    const notice = { ...identity, status: "unavailable", reason_code: "not_retained" };
    for (const control of ["\x00", "\x1f", "\x7f", "\x80", "\x9f"]) {
      expect(isArtifactPublicationV1({ ...notice, message: `before${control}after` })).toBe(false);
    }
    for (const printable of [" ", "~", "\u00a0", "🙂"]) {
      expect(isArtifactPublicationV1({ ...notice, message: `before${printable}after` })).toBe(true);
    }
  });
});
