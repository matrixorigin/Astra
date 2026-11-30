import { authErrorResponse, authRequiredResponse } from "@/lib/auth/http-error";
import { currentUserContext } from "@/lib/auth/current-user";

export async function requireRuntimeUser() {
  try {
    const context = await currentUserContext();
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
    return { user: null, client: null, response: authErrorResponse(error) };
  }
}
