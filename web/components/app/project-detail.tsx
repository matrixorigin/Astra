'use client';

import { Edit3, FilePlus2, Plus } from 'lucide-react';
import Link from 'next/link';
import { usePageVisit } from '@/hooks/use-page-visit';
import { useRouter } from 'next/navigation';
import { useCallback, useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { IconButton } from '@/components/ui/icon-button';
import { PageHeader } from '@/components/ui/page-header';
import { Composer } from '@/components/app/composer';
import { InstructionsModal } from '@/components/app/instructions-modal';
import { KnowledgeCard } from '@/components/app/knowledge-card';
import { KnowledgeItem } from '@/components/app/knowledge-item';
import { ChatRow } from '@/components/app/chat-row';
import { createChat, getEdgeStatus } from '@/lib/api/chats';
import { getProject, updateProject, uploadProjectFile } from '@/lib/api/projects';
import type {
  EdgeStatusResponse,
  ProjectDetail as ProjectDetailType,
  WorkspaceSelection,
} from '@/lib/api/types';
import { relativeTime } from '@/lib/utils/time';
import { subscribeChatLifecycleChange } from '@/lib/chat-lifecycle-events';

type FileError = 'unconfirmed' | 'refresh-error';

export function ProjectDetail({ initial }: { initial: ProjectDetailType }) {
  const router = useRouter();
  const captureVisit = usePageVisit(initial.project.id);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const refreshGeneration = useRef(0);
  // A newer project read inherits the outstanding file-list confirmation.
  const fileRefreshError = useRef<FileError | null>(null);
  const instructionRevision = useRef(0);
  const [refreshFailed, setRefreshFailed] = useState(false);
  const [detail, setDetail] = useState(initial);
  const [instructionsAtOpen, setInstructionsAtOpen] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [workspaceSelection, setWorkspaceSelection] =
    useState<WorkspaceSelection | null>(null);
  const [edgeWorkspaces, setEdgeWorkspaces] =
    useState<EdgeStatusResponse['edges']>([]);
  const [edgeWorkspacesLoading, setEdgeWorkspacesLoading] = useState(false);
  const [edgeWorkspacesError, setEdgeWorkspacesError] = useState<string | null>(
    null,
  );
  const [fileStatus, setFileStatus] = useState<'idle' | 'pending' | FileError>('idle');

  const refreshEdgeWorkspaces = useCallback(async () => {
    setEdgeWorkspacesLoading(true);
    setEdgeWorkspacesError(null);
    try {
      const status = await getEdgeStatus();
      setEdgeWorkspaces(status.edges);
    } catch (error) {
      setEdgeWorkspaces([]);
      setEdgeWorkspacesError(
        error instanceof Error ? error.message : 'Failed to load environments.',
      );
    } finally {
      setEdgeWorkspacesLoading(false);
    }
  }, []);

  const refresh = useCallback(async (fileFailure?: FileError) => {
    if (fileFailure) {
      fileRefreshError.current = fileFailure;
      setFileStatus('pending');
    }
    const generation = ++refreshGeneration.current;
    const revision = instructionRevision.current;
    try {
      const next = await getProject(detail.project.id);
      if (generation !== refreshGeneration.current) return;
      // A save owns only instructions. Concurrent reads still own the chat and file lists.
      if (revision === instructionRevision.current) {
        setDetail(next);
      } else {
        setDetail(current => ({
          ...next,
          project: { ...next.project, instructions: current.project.instructions },
        }));
      }
      setRefreshFailed(false);
      if (fileRefreshError.current) setFileStatus('idle');
    } catch {
      if (generation !== refreshGeneration.current) return;
      if (fileRefreshError.current) setFileStatus(fileRefreshError.current);
      else setRefreshFailed(true);
    }
    fileRefreshError.current = null;
  }, [detail.project.id]);

  useEffect(() => {
    void refresh();
    return subscribeChatLifecycleChange(() => { void refresh(); });
  }, [refresh]);

  useEffect(() => {
    void refreshEdgeWorkspaces();
  }, [refreshEdgeWorkspaces]);

  return (
    <div className="grid h-full overflow-y-auto overscroll-contain grid-cols-[minmax(0,1fr)_var(--right-panel-width)] gap-0 max-lg:grid-cols-1">
      <section className="min-w-0 px-8 py-8">
        <Link href="/projects" className="mb-5 inline-block text-sm text-text-secondary hover:text-text">
          ← All projects
        </Link>
        {refreshFailed && (
          <div role="alert" className="mb-4 text-sm text-danger">
            Could not refresh this project. Showing the last available details.
            <Button size="sm" variant="ghost" onClick={() => void refresh()}>Retry</Button>
          </div>
        )}
        <PageHeader
          title={detail.project.name}
          description={detail.project.description ?? undefined}
          action={
            detail.chats[0] ? (
              <Button href={`/projects/${detail.project.id}/chats/${detail.chats[0].id}`} variant="ghost">
                Open latest
              </Button>
            ) : null
          }
        />

        <Composer
          disabled={busy}
          projectContext={{ projectId: detail.project.id }}
          className="mt-8 max-w-composer"
          placeholder={`Ask about ${detail.project.name}...`}
          workspaceSelection={workspaceSelection}
          edgeWorkspaces={edgeWorkspaces}
          edgeWorkspacesLoading={edgeWorkspacesLoading}
          edgeWorkspacesError={edgeWorkspacesError}
          onWorkspaceSelectionChange={setWorkspaceSelection}
          onRefreshEdgeWorkspaces={refreshEdgeWorkspaces}
          onSubmit={async ({ text, options }) => {
            const isCurrent = captureVisit();
            setBusy(true);
            try {
              const result = await createChat({
                message: text,
                model: options.model,
                options: {
                  webSearch: options.webSearch,
                  thinking: options.thinking,
                  activeSkills: options.activeSkills,
                  activeTools: options.activeTools,
                },
                projectId: detail.project.id,
                workspaceSelection,
              });
              if (isCurrent()) router.push(`/projects/${detail.project.id}/chats/${result.chatId}`);
            } finally {
              setBusy(false);
            }
          }}
        />

        <div className="mt-8">
          <h2 className="text-sm font-semibold text-text-secondary">Recent chats</h2>
          <div className="mt-3 space-y-2">
            {detail.chats.length ? (
              detail.chats.map((chat) => (
                <ChatRow
                  key={chat.id}
                  chatId={chat.id}
                  title={chat.title ?? 'Untitled'}
                  subtitle={`Last message ${relativeTime(chat.lastMessageAt)}`}
                  href={`/projects/${detail.project.id}/chats/${chat.id}`}
                  archived={Boolean(chat.archivedAt)}
                  afterMutationHref={`/projects/${detail.project.id}`}
                />
              ))
            ) : (
              <p className="rounded-card border border-border bg-surface px-4 py-6 text-sm text-text-muted">
                No chats in this project yet.
              </p>
            )}
          </div>
        </div>
      </section>

      <aside className="h-full overflow-y-auto border-l border-border bg-surface-muted/40 px-5 py-8 max-lg:border-l-0 max-lg:border-t">
        <div className="space-y-4">
          <KnowledgeCard title="Memory">
            <p className="text-sm text-text-secondary">
              {detail.project.memory ?? 'No memory has been generated for this project yet.'}
            </p>
          </KnowledgeCard>

          <KnowledgeCard
            title="Instructions"
            action={
              <IconButton
                icon={detail.project.instructions ? Edit3 : Plus}
                label={detail.project.instructions ? 'Edit instructions' : 'Add instructions'}
                onClick={() => setInstructionsAtOpen(detail.project.instructions ?? '')}
              />
            }
          >
            <p className="whitespace-pre-wrap text-sm text-text-secondary">
              {detail.project.instructions ?? 'Add stable preferences for this project.'}
            </p>
          </KnowledgeCard>

          <KnowledgeCard
            title="Files"
            action={
              <IconButton
                icon={FilePlus2}
                label="Upload file"
                disabled={fileStatus === 'pending'}
                onClick={() => fileInputRef.current?.click()}
              />
            }
          >
            <input
              ref={fileInputRef}
              type="file"
              className="hidden"
              disabled={fileStatus === 'pending'}
              onChange={async (event) => {
                const file = event.currentTarget.files?.[0];
                if (!file) {
                  return;
                }
                event.currentTarget.value = '';
                setFileStatus('pending');
                try {
                  await uploadProjectFile(detail.project.id, file);
                } catch {
                  setFileStatus('unconfirmed');
                  return;
                }
                await refresh('refresh-error');
              }}
            />
            {fileStatus === 'unconfirmed' || fileStatus === 'refresh-error' ? (
              <div role="alert" className="mb-2 text-sm text-danger">
                {fileStatus === 'unconfirmed'
                  ? 'Could not confirm the upload. Check the file list before trying again.'
                  : 'File uploaded, but the file list could not be refreshed.'}
                <Button size="sm" variant="ghost" onClick={() => void refresh(fileStatus)}>
                  Refresh files
                </Button>
              </div>
            ) : null}
            {detail.files.length ? (
              <div className="space-y-2">
                {detail.files.map((file) => <KnowledgeItem key={file.id} file={file} />)}
              </div>
            ) : (
              <p className="text-sm text-text-muted">Upload files to ground answers in project knowledge.</p>
            )}
          </KnowledgeCard>
        </div>
      </aside>

      <InstructionsModal
        open={instructionsAtOpen !== null}
        initialValue={instructionsAtOpen ?? ''}
        onOpenChange={(open) => {
          if (!open) setInstructionsAtOpen(null);
        }}
        onSave={async (instructions) => {
          const next = await updateProject(detail.project.id, { instructions });
          instructionRevision.current++;
          // A reopened editor is read-only until this save settles. Advance
          // its baseline too, without reopening an editor the user closed.
          setInstructionsAtOpen(open => open === null ? null : next.project.instructions ?? '');
          setDetail(current => ({
            ...current,
            project: { ...current.project, instructions: next.project.instructions },
          }));
        }}
      />
    </div>
  );
}
