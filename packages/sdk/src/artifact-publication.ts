import type { ArtifactPublicationV1 } from "./types";
const utf8Encoder = new TextEncoder();

function isBoundedWireString(value: unknown, limit: number): value is string {
  // Rust's String::len counts UTF-8 bytes. Avoid encoding clearly oversized strings.
  return typeof value === "string" && value.length > 0 && value.length <= limit &&
    utf8Encoder.encode(value).length <= limit;
}

export function isArtifactPublicationV1(value: unknown): value is ArtifactPublicationV1 {
  if (!value || typeof value !== "object") return false;
  const v = value as Record<string, unknown>;
  if (v.type !== "artifact_publication" || v.schema_version !== 1 ||
      !isBoundedWireString(v.run_id, 256) || !isBoundedWireString(v.turn_id, 256) || typeof v.recorded !== "boolean" ||
      !Number.isSafeInteger(v.execution_owner_generation) || Number(v.execution_owner_generation) < 0 ||
      v.artifact_type !== "explain_analyze_snapshot") return false;
  return v.status === "published"
    ? typeof v.handle === "string" && /^artifact:\/\/session\/explain-analyze\/[a-f0-9]{64}$/i.test(v.handle)
    : v.status === "unavailable" && isBoundedWireString(v.reason_code, 64) &&
      isBoundedWireString(v.message, 512) &&
      !/[\x00-\x1f\x7f-\x9f]/.test(v.message);
}
