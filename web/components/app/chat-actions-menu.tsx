'use client';

import { Archive, ArchiveRestore, Download, Edit3, FolderInput, Trash2 } from 'lucide-react';
import type { ReactNode } from 'react';
import { useRef, useState } from 'react';
import { Menu, MenuConfirmPanel, MenuItem } from '@/components/ui/menu';
import { useChatLifecycleActions } from '@/hooks/use-chat-lifecycle-actions';

type ChatActionsMenuProps = {
  chatId: string;
  archived?: boolean;
  active?: boolean;
  afterMutationHref?: string;
  trigger: ReactNode;
  variant?: 'full' | 'compact';
  onMove?: () => void;
};

export function ChatActionsMenu({
  chatId,
  archived = false,
  active = false,
  afterMutationHref,
  trigger,
  variant = 'full',
  onMove,
}: ChatActionsMenuProps) {
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const pendingRef = useRef(false);
  const lifecycle = useChatLifecycleActions({ pageKey: active ? chatId : undefined });
  const busy = lifecycle.busyChatId === chatId;
  const activeRedirect = active ? { redirectHref: afterMutationHref ?? '/chats', replace: true } : undefined;

  async function run(action: 'archive' | 'unarchive' | 'permanentlyDelete') {
    if (pendingRef.current) return;
    pendingRef.current = true;
    try {
      const changed = await lifecycle[action](chatId, action === 'unarchive' ? undefined : activeRedirect);
      if (changed) setConfirmingDelete(false);
    } finally {
      pendingRef.current = false;
    }
  }

  return (
    <Menu
      onOpenChange={(open) => {
        if (!open) {
          setConfirmingDelete(false);
        }
      }}
      trigger={trigger}
    >
      {confirmingDelete ? (
        <MenuConfirmPanel
          destructive
          busy={busy}
          message="Delete this chat permanently? The remote session will also be deleted."
          confirmLabel="Delete"
          onCancel={() => setConfirmingDelete(false)}
          onConfirm={() => void run('permanentlyDelete')}
        />
      ) : (
        <>
          {variant === 'full' ? (
            <>
              <MenuItem icon={Edit3} disabled>Rename</MenuItem>
              <MenuItem icon={FolderInput} disabled={busy || !onMove} onSelect={onMove}>
                Move to another project
              </MenuItem>
            </>
          ) : null}

          {archived ? (
            <MenuItem
              icon={ArchiveRestore}
              disabled={busy}
              onSelect={() => void run('unarchive')}
            >
              Unarchive
            </MenuItem>
          ) : (
            <MenuItem
              icon={Archive}
              disabled={busy}
              onSelect={() => void run('archive')}
            >
              Archive
            </MenuItem>
          )}

          {variant === 'full' ? <MenuItem icon={Download} disabled>Export</MenuItem> : null}

          <MenuItem
            icon={Trash2}
            destructive
            disabled={busy}
            onSelect={(event) => {
              event.preventDefault();
              setConfirmingDelete(true);
            }}
          >
            Delete permanently
          </MenuItem>
        </>
      )}
    </Menu>
  );
}
