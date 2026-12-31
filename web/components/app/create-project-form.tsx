'use client';

import { useRouter } from 'next/navigation';
import { useEffect, useRef, useState } from 'react';
import { z } from 'zod';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { PageHeader } from '@/components/ui/page-header';
import { Textarea } from '@/components/ui/textarea';
import { createProject } from '@/lib/api/projects';

const schema = z.object({
  name: z.string().trim().min(1, 'Name is required').max(80),
  description: z.string().trim().max(280).optional(),
  instructions: z.string().trim().max(8000).optional(),
});

export function CreateProjectForm() {
  const router = useRouter();
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [instructions, setInstructions] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [created, setCreated] = useState<{ id: string; name: string } | null>(null);
  const cancelled = useRef(false);

  useEffect(() => () => {
    cancelled.current = true;
  }, []);

  function cancel() {
    // Navigation can take longer than the outstanding create request.
    cancelled.current = true;
    if (window.history.length === 1) {
      router.replace('/projects');
    } else {
      router.back();
    }
  }

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (saving) return;
    const parsed = schema.safeParse({ name, description, instructions });
    if (!parsed.success) {
      setError(parsed.error.issues[0]?.message ?? 'Invalid project');
      return;
    }
    cancelled.current = false;
    setCreated(null);
    setSaving(true);
    setError(null);
    let result;
    try {
      result = await createProject(parsed.data);
    } catch (err) {
      if (!cancelled.current) setError(err instanceof Error ? err.message : 'Failed to create project');
      return;
    } finally {
      setSaving(false);
    }

    // A completed write stays visible even if navigation leaves the form mounted.
    setCreated(result.project);
    setName('');
    setDescription('');
    setInstructions('');
    if (!cancelled.current) router.replace(`/projects/${result.project.id}`);
  }

  return (
    <div className="h-full overflow-y-auto overscroll-contain px-8 py-8">
      <div className="mx-auto w-full max-w-3xl">
        <PageHeader title="New project" description="Group related chats and knowledge into a durable workspace." />
        <form onSubmit={submit} className="mt-8 space-y-5">
          {created && (
            <div role="status" className="text-sm">
              Project created. <Button href={`/projects/${created.id}`} variant="ghost">Open {created.name}</Button>
            </div>
          )}
          {error ? <div role="alert" className="rounded-card border border-danger/20 bg-danger/5 px-4 py-3 text-sm text-danger">{error}</div> : null}
          <div>
            <label htmlFor="project-name" className="text-sm font-medium">Name</label>
            <Input readOnly={saving} id="project-name" value={name} onChange={(event) => setName(event.target.value)} maxLength={80} className="mt-2" />
          </div>
          <div>
            <label htmlFor="project-description" className="text-sm font-medium">Description</label>
            <Textarea readOnly={saving} id="project-description" value={description} onChange={(event) => setDescription(event.target.value)} maxLength={280} className="mt-2 min-h-20" />
          </div>
          <div>
            <label htmlFor="project-instructions" className="text-sm font-medium">Instructions</label>
            <Textarea readOnly={saving} id="project-instructions" value={instructions} onChange={(event) => setInstructions(event.target.value)} maxLength={8000} className="mt-2 min-h-44" />
          </div>
          <div className="flex justify-end gap-3">
            <Button type="button" variant="ghost" onClick={cancel}>Cancel</Button>
            <Button type="submit" variant="primary" disabled={saving || !name.trim()}>{saving ? 'Creating...' : 'Create project'}</Button>
          </div>
        </form>
      </div>
    </div>
  );
}
