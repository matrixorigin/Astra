'use client';

import { FolderKanban, Star } from 'lucide-react';
import Link from 'next/link';
import { useId, useState } from 'react';
import { Card } from '@/components/ui/card';
import { IconButton } from '@/components/ui/icon-button';
import { setProjectStar } from '@/lib/api/projects';
import type { ProjectSummary } from '@/lib/api/types';
import { relativeTime } from '@/lib/utils/time';

export function ProjectCard({ project }: { project: ProjectSummary }) {
  const titleId = useId();
  const [saved, setSaved] = useState<Pick<ProjectSummary, 'starred' | 'updatedAt'> | null>(null);
  const [pending, setPending] = useState<boolean | null>(null);
  const [failed, setFailed] = useState(false);
  // A page read can race the write. Use the server's most recent acknowledgement.
  const current = saved && saved.updatedAt >= project.updatedAt ? saved : project;
  const starred = pending ?? current.starred;

  async function toggleStar() {
    const next = !starred;
    setPending(next);
    setFailed(false);
    try {
      setSaved(await setProjectStar(project.id, next));
    } catch {
      setFailed(true);
    } finally {
      setPending(null);
    }
  }

  return (
    <Card interactive className="flex min-h-[154px] flex-col justify-between pr-12">
      <div className="flex items-start gap-3">
        <span className="flex size-9 shrink-0 items-center justify-center rounded-control bg-accent/10 text-accent">
          <FolderKanban className="size-4" />
        </span>
        <div className="min-w-0">
          <h3 id={titleId} className="line-clamp-2 text-base font-semibold text-text">
            <Link href={`/projects/${project.id}`} className="after:absolute after:inset-0">
              {project.name}
            </Link>
          </h3>
          {project.description ? (
            <p className="mt-1.5 line-clamp-2 text-sm leading-5 text-text-secondary">{project.description}</p>
          ) : null}
        </div>
      </div>
      {failed ? (
        <p role="alert" className="text-sm text-danger">Could not update the project star. Try again.</p>
      ) : null}
      <div className="flex items-center gap-2 text-xs text-text-muted">
        <span className="rounded-full bg-surface-muted px-2 py-1 capitalize">
          {project.visibility}
        </span>
        <span>Updated {relativeTime(current.updatedAt)}</span>
      </div>
      <span className="absolute right-3 top-3">
        <IconButton
          icon={Star}
          label={starred ? 'Unstar project' : 'Star project'}
          aria-describedby={titleId}
          active={starred}
          disabled={pending !== null}
          onClick={toggleStar}
        />
      </span>
    </Card>
  );
}
