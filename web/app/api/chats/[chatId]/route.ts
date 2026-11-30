import { NextRequest, NextResponse } from 'next/server';
import { AstraApiError } from '@astra/sdk';
import { requireRuntimeUser } from '@/lib/api/auth-guard';
import { currentUserContext } from '@/lib/auth/current-user';
import { authErrorResponse, authRequiredResponse } from '@/lib/auth/http-error';
import { WEB_CHAT_NOT_FOUND } from '@/lib/api/errors';
import {
  WEB_SESSION_READ_TIMEOUT_MS,
  archiveChat,
  deleteChat,
  getChat,
  getChatHydrated,
  moveChat,
  updateChatModel,
  updateChatWorkspaceSelection,
} from '@/lib/api/web-store';
import type { WorkspaceSelection } from '@/lib/api/types';
import { normalizeWorkspaceSelection } from '@/lib/workspace-authority';
import { RuntimeClientError } from '@/lib/runtime-client';
import { verifyLiveWorkspaceSelection } from '@/lib/workspace-selection-server';

export async function GET(request: NextRequest, context: { params: Promise<{ chatId: string }> }) {
  const { chatId } = await context.params;
  const deadline = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS);
  const signal = AbortSignal.any([request.signal, deadline]);
  let phase = 'authentication';
  try {
    const auth = await currentUserContext(signal);
    signal.throwIfAborted();
    if (!auth) return authRequiredResponse();

    phase = 'conversation';
    const detail = await getChatHydrated(auth.user.user_id, chatId, auth.client, signal);
    return detail ? NextResponse.json(detail)
      : NextResponse.json({ error: 'chat not found', code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  } catch (error) {
    const cause = error instanceof Error ? error.cause ?? error : error;
    const upstream = cause instanceof AstraApiError ? cause : undefined;
    const timedOut = deadline.aborted && signal.reason === deadline.reason;
    const code = timedOut ? 'chat_read_timeout' : upstream?.code ?? 'chat_read_unavailable';
    const diagnostics = { phase, code, http_status: upstream?.status, request_id: upstream?.requestId };
    if (!request.signal.aborted) {
      console.warn('astra_web_chat_read_failed', { chat_id: chatId, ...diagnostics });
    }
    if (!timedOut && phase === 'authentication') return authErrorResponse(error, diagnostics);
    return NextResponse.json({
      error: timedOut ? 'Reading the chat timed out.' : 'Chat details could not be refreshed.',
      ...diagnostics,
    }, { status: timedOut ? 504 : 502 });
  }
}

export async function PATCH(request: NextRequest, context: { params: Promise<{ chatId: string }> }) {
  const auth = await requireRuntimeUser();
  if (auth.response) {
    return auth.response;
  }
  const { chatId } = await context.params;
  const body = (await request.json()) as {
    projectId?: string | null;
    archived?: boolean;
    model?: string;
    workspaceSelection?: WorkspaceSelection | null;
  };
  let detail: Awaited<ReturnType<typeof getChatHydrated>>;
  try {
    detail = getChat(auth.user.user_id, chatId) ??
      await getChatHydrated(auth.user.user_id, chatId, auth.client);
  } catch (error) {
    const message = error instanceof Error ? error.message : 'failed to load chat';
    return NextResponse.json({ error: message }, { status: 502 });
  }
  if (!detail) {
    return NextResponse.json({ error: 'chat not found' }, { status: 404 });
  }
  const selectedChatId = detail.chat.id;

  if (body.archived !== undefined) {
    try {
      detail = await archiveChat(auth.user.user_id, selectedChatId, body.archived, auth.client);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'failed to update archive state';
      return NextResponse.json({ error: message }, { status: 502 });
    }
  }

  if (Object.prototype.hasOwnProperty.call(body, 'projectId')) {
    detail = moveChat(auth.user.user_id, selectedChatId, body.projectId ?? null);
  }

  if (body.model !== undefined) {
    try {
      detail = await updateChatModel(auth.user.user_id, selectedChatId, body.model, auth.client);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'failed to update chat model';
      return NextResponse.json({ error: message }, { status: 502 });
    }
  }

  if (Object.prototype.hasOwnProperty.call(body, 'workspaceSelection')) {
    let workspaceSelection: WorkspaceSelection | null;
    if (body.workspaceSelection === null) {
      workspaceSelection = null;
    } else {
      const normalized = normalizeWorkspaceSelection(body.workspaceSelection);
      if (!normalized) {
        return NextResponse.json(
          { error: 'workspaceSelection must be a valid environment selection' },
          { status: 400 },
        );
      }
      workspaceSelection = normalized;
    }
    try {
      if (workspaceSelection?.kind === 'edge_workspace') {
        const runtime = auth.client;
        workspaceSelection =
          (await verifyLiveWorkspaceSelection(workspaceSelection, runtime)) ??
          null;
      }
      detail = await updateChatWorkspaceSelection(auth.user.user_id, selectedChatId, workspaceSelection, auth.client);
    } catch (error) {
      if (error instanceof RuntimeClientError && error.status) {
        return NextResponse.json(
          { error: error.detail, code: error.code },
          { status: error.status },
        );
      }
      const message = error instanceof Error ? error.message : 'failed to update chat environment';
      return NextResponse.json({ error: message }, { status: 502 });
    }
  }

  if (!detail) {
    return NextResponse.json({ error: 'chat or project not found' }, { status: 404 });
  }
  return NextResponse.json(detail);
}

export async function DELETE(_request: NextRequest, context: { params: Promise<{ chatId: string }> }) {
  const auth = await requireRuntimeUser();
  if (auth.response) {
    return auth.response;
  }
  const { chatId } = await context.params;
  try {
    const detail = getChat(auth.user.user_id, chatId) ??
      await getChatHydrated(auth.user.user_id, chatId, auth.client);
    const deleted = detail && await deleteChat(auth.user.user_id, detail.chat.id, auth.client);
    if (!deleted) {
      return NextResponse.json({ error: 'chat not found' }, { status: 404 });
    }
    return NextResponse.json({ deleted: true });
  } catch (error) {
    const message = error instanceof Error ? error.message : 'failed to delete chat';
    return NextResponse.json({ error: message }, { status: 502 });
  }
}
