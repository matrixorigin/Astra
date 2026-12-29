import { NextRequest, NextResponse } from 'next/server';
import { requireRuntimeUser } from '@/lib/api/auth-guard';
import { beginChatRead, WEB_SESSION_READ_TIMEOUT_MS } from '@/lib/api/chat-read';
import { currentUserContext } from '@/lib/auth/current-user';
import { authErrorResponse, authRequiredResponse } from '@/lib/auth/http-error';
import { WEB_CHAT_NOT_FOUND } from '@/lib/api/errors';
import {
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
import { orderedChatSaves } from '@/lib/chat-metadata';

const saveWorkspace = orderedChatSaves();
const saveModel = orderedChatSaves();

export async function GET(request: NextRequest, context: { params: Promise<{ chatId: string }> }) {
  const { chatId } = await context.params;
  const { signal, failure } = beginChatRead(request.signal, chatId);
  let phase: 'authentication' | 'conversation' = 'authentication';
  try {
    const auth = await currentUserContext(signal);
    signal.throwIfAborted();
    if (!auth) return authRequiredResponse();

    phase = 'conversation';
    const detail = await getChatHydrated(auth.user.user_id, chatId, auth.client, signal);
    signal.throwIfAborted();
    return detail ? NextResponse.json(detail)
      : NextResponse.json({ error: 'chat not found', code: WEB_CHAT_NOT_FOUND }, { status: 404 });
  } catch (error) {
    return failure(phase, error);
  }
}

export async function PATCH(request: NextRequest, context: { params: Promise<{ chatId: string }> }) {
  // One budget from admission through persistence. A cancelled cold read must
  // never come back later and enqueue an obsolete choice behind a newer one.
  const deadline = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS);
  const signal = request.signal ? AbortSignal.any([request.signal, deadline]) : deadline;
  const interrupted = () => NextResponse.json(
    { error: 'The chat update was interrupted. Refresh to check the saved settings.', code: 'chat_update_interrupted' },
    { status: deadline.aborted ? 504 : 408 },
  );
  const auth = await requireRuntimeUser({
    signal, onError: error => signal.aborted ? interrupted() : authErrorResponse(error),
  });
  if (auth.response) return auth.response;

  const { chatId } = await context.params;
  const owner = auth.user.user_id;
  const client = auth.client;
  try {
    const body = (await request.json()) as {
      projectId?: string | null;
      archived?: boolean;
      model?: string;
      workspaceSelection?: WorkspaceSelection | null;
    };
    const selection = body.workspaceSelection == null ? body.workspaceSelection
      : normalizeWorkspaceSelection(body.workspaceSelection);
    if (body.workspaceSelection !== undefined && selection === undefined) {
      return NextResponse.json({ error: 'workspaceSelection must be a valid environment selection' }, { status: 400 });
    }
    signal.throwIfAborted();
    let detail = getChat(owner, chatId) ?? await getChatHydrated(owner, chatId, client, signal);
    signal.throwIfAborted();
    if (!detail) return NextResponse.json({ error: 'chat not found' }, { status: 404 });
    const id = detail.chat.id;
    const key = JSON.stringify([owner, id]);
    if (body.archived !== undefined) detail = await archiveChat(owner, id, body.archived, client, signal);
    if (body.projectId !== undefined) detail = await moveChat(owner, id, body.projectId, client, signal);
    const model = body.model;
    if (model !== undefined) {
      detail = await saveModel(key, () => updateChatModel(owner, id, model, client, signal));
    }
    if (selection !== undefined) {
      detail = await saveWorkspace(key, async () => {
        signal.throwIfAborted();
        const live = await verifyLiveWorkspaceSelection(selection, client, signal);
        return updateChatWorkspaceSelection(owner, id, live ?? null, client, signal);
      });
    }

    return detail ? NextResponse.json(detail)
      : NextResponse.json({ error: 'chat or project not found' }, { status: 404 });
  } catch (error) {
    if (signal.aborted) return interrupted();
    if (error instanceof RuntimeClientError && error.status) {
      return NextResponse.json({ error: error.detail, code: error.code }, { status: error.status });
    }
    const message = error instanceof Error ? error.message : 'failed to update chat';
    return NextResponse.json({ error: message }, { status: 502 });
  }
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
