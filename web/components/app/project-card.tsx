'use client';

import { FolderKanban, Star } from 'lucide-react';
import Link from 'next/link';
import { useState } from 'react';
import { Card } from '@/components/ui/card';
import { IconButton } from '@/components/ui/icon-button';
import { setProjectStar } from '@/lib/api/projects';
import type { ProjectSummary } from '@/lib/api/types';
import { relativeTime } from '@/lib/utils/time';

export function ProjectCard({ project }: { project: ProjectSummary }) {
  const [starred, setStarred] = useState(project.starred);
  const [saveState, setSaveState] = useState<'idle' | 'saving' | 'failed'>('idle');

  async function toggleStar() {
    const next = !starred;
    setSaveState('saving');
    setStarred(next);
    try {
      await setProjectStar(project.id, next);
      setSaveState('idle');
    } catch {
      setStarred(starred);
      setSaveState('failed');
    }
  }

  return (
    <Card interactive className="flex min-h-[154px] flex-col justify-between pr-12">
      <div className="flex items-start gap-3">
        <span className="flex size-9 shrink-0 items-center justify-center rounded-control bg-accent/10 text-accent">
          <FolderKanban className="size-4" />
        </span>
        <div className="min-w-0">
          <h3 className="line-clamp-2 text-base font-semibold text-text">
            <Link href={`/projects/${project.id}`} className="after:absolute after:inset-0">
              {project.name}
            </Link>
          </h3>
          {project.description ? (
            <p className="mt-1.5 line-clamp-2 text-sm leading-5 text-text-secondary">{project.description}</p>
          ) : null}
        </div>
      </div>
      {saveState === 'failed' ? (
        <p role="alert" className="text-sm text-danger">Could not update the project star. Try again.</p>
      ) : null}
      <div className="flex items-center gap-2 text-xs text-text-muted">
        <span className="rounded-full bg-surface-muted px-2 py-1 capitalize">
          {project.visibility}
        </span>
        <span>Updated {relativeTime(project.updatedAt)}</span>
      </div>
      <span className="absolute right-3 top-3">
        <IconButton
          icon={Star}
          label={starred ? 'Unstar project' : 'Star project'}
          active={starred}
          disabled={saveState === 'saving'}
          onClick={toggleStar}
        />
      </span>
    </Card>
  );
}
