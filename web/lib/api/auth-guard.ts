import { authErrorResponse, authRequiredResponse } from "@/lib/auth/http-error";
import { currentUserContext } from "@/lib/auth/current-user";

export async function requireRuntimeUser(options?: {
  signal: AbortSignal;
  onError: typeof authErrorResponse;
}) {
  try {
    options?.signal.throwIfAborted();
    const context = await (options ? currentUserContext(options.signal) : currentUserContext());
    options?.signal.throwIfAborted();
    if (!context) {
      return {
        user: null,
        client: null,
        response: authRequiredResponse(),
      };
    }

    return {
      user: context.user,
      client: context.client,
      response: null,
    };
  } catch (error) {
    return { user: null, client: null, response: (options?.onError ?? authErrorResponse)(error) };
  }
}
