import { NextRequest, NextResponse } from 'next/server';
import { requireRuntimeUser } from '@/lib/api/auth-guard';
import { beginChatRead, WEB_SESSION_READ_TIMEOUT_MS } from '@/lib/api/chat-read';
import { currentUserContext } from '@/lib/auth/current-user';
import { authRequiredResponse } from '@/lib/auth/http-error';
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
  const owner = auth.user.user_id;
  const key = JSON.stringify([owner, selectedChatId]);

  if (body.archived !== undefined) {
    try {
      detail = await archiveChat(auth.user.user_id, selectedChatId, body.archived, auth.client);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'failed to update archive state';
      return NextResponse.json({ error: message }, { status: 502 });
    }
  }

  if (Object.prototype.hasOwnProperty.call(body, 'projectId')) {
    try {
      detail = await moveChat(auth.user.user_id, selectedChatId, body.projectId ?? null, auth.client);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'failed to move chat';
      return NextResponse.json({ error: message }, { status: 502 });
    }
  }

  const model = body.model;
  if (model !== undefined) {
    try {
      detail = await saveModel(key, () => updateChatModel(owner, selectedChatId, model, auth.client));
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
      const deadline = AbortSignal.timeout(WEB_SESSION_READ_TIMEOUT_MS);
      detail = await saveWorkspace(key, async () => {
        deadline.throwIfAborted();
        const live = await verifyLiveWorkspaceSelection(workspaceSelection, auth.client, deadline);
        return updateChatWorkspaceSelection(owner, selectedChatId, live ?? null, auth.client, deadline);
      });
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
