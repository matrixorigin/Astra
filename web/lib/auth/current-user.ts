import { getRuntimeClient, RuntimeClientError, type WebRuntimeClient } from "@/lib/runtime-client";
import { isAuthUser, type AuthUser } from "@/lib/auth/runtime-auth-client";

export async function currentUserContext(signal?: AbortSignal): Promise<{
  user: AuthUser;
  client: WebRuntimeClient;
} | null> {
  try {
    const client = await getRuntimeClient({ auth: "required", signal });
    if (!client) return null;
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
