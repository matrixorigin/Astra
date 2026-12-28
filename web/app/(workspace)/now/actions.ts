"use server";

import type { WorkCatalogPageV1 } from "@astra/sdk";
import type { WorkActionError } from "@/lib/work-action-error";
import { observeWork } from "@/lib/work-observation";

export type RefreshNowWorkResult =
  | { ok: true; page: WorkCatalogPageV1 }
  | WorkActionError;

/** Refresh only the first bounded Work catalog page for the authenticated owner. */
export async function refreshNowWorkAction(): Promise<RefreshNowWorkResult> {
  return observeWork("refresh Now", async (sdk, signal) => ({
    page: await sdk.listWorks({ limit: 20, signal }),
  }));
}
