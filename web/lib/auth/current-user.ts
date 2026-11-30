import { getRuntimeConfig } from "@/lib/runtime-config";
import { WebRuntimeClient, RuntimeClientError } from "@/lib/runtime-client";
import { isAuthUser, type AuthUser } from "@/lib/auth/runtime-auth-client";

export async function currentUserContext(signal?: AbortSignal): Promise<{
  user: AuthUser;
  client: WebRuntimeClient;
} | null> {
  try {
    const config = await (signal ? getRuntimeConfig(signal) : getRuntimeConfig());
    if (config.mode !== "live" || !config.accessToken) return null;
    // A bounded Web read already exchanged its browser credential with this signal.
    const client = new WebRuntimeClient(signal ? { ...config, refreshToken: undefined } : config);
    const user = await client.get<unknown>("/auth/me", { auth: "required", signal });
    if (!isAuthUser(user)) {
      throw new RuntimeClientError({
        operation: "read current user",
        path: "/auth/me",
        status: 502,
        detail: "Invalid account response from runtime.",
      });
    }
    return { user, client };
  } catch (error) {
    if (error instanceof RuntimeClientError && error.status === 401) return null;
    throw error;
  }
}
