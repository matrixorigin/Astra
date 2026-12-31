'use client';

import { useEffect, useId, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { Modal } from '@/components/ui/modal';
import { Textarea } from '@/components/ui/textarea';

export function InstructionsModal({
  open,
  initialValue,
  onOpenChange,
  onSave,
}: {
  open: boolean;
  initialValue: string;
  onOpenChange: (open: boolean) => void;
  onSave: (value: string) => Promise<void>;
}) {
  const [value, setValue] = useState(initialValue);
  const [saving, setSaving] = useState(false);
  const [saveFailed, setSaveFailed] = useState(false);
  const dismissed = useRef(false);
  const countId = useId();

  useEffect(() => {
    if (open) {
      setValue(initialValue);
    }
  }, [initialValue, open]);

  function close() {
    if (saving) {
      if (!window.confirm('Saving is still in progress. Close anyway?')) return;
      // A pending request must not dismiss a later visit to the editor.
      dismissed.current = true;
    } else if (value !== initialValue && !window.confirm('Discard?')) {
      return;
    }
    setSaveFailed(false);
    onOpenChange(false);
  }

  return (
    <Modal open={open} onOpenChange={(next) => (next ? onOpenChange(next) : close())} title="Project instructions" width={720}>
      <div className="space-y-4 p-5">
        <Textarea
          aria-label="Project instructions"
          aria-describedby={countId}
          value={value}
          readOnly={saving}
          maxLength={8000}
          onChange={(event) => setValue(event.target.value)}
          className="min-h-72"
          placeholder="Add instructions the agent should follow in this project..."
        />
        {saveFailed && (
          <p role="alert" className="text-sm text-danger">Could not save instructions. Please try again.</p>
        )}
        <div className="flex items-center justify-between">
          <span id={countId} className="text-xs text-text-muted">{value.length}/8000</span>
          <div className="flex gap-3">
            <Button type="button" variant="ghost" onClick={close}>Cancel</Button>
            <Button
              type="button"
              variant="primary"
              disabled={saving}
              onClick={async () => {
                dismissed.current = false;
                setSaveFailed(false);
                setSaving(true);
                try {
                  await onSave(value);
                  if (!dismissed.current) onOpenChange(false);
                } catch {
                  if (!dismissed.current) setSaveFailed(true);
                } finally {
                  setSaving(false);
                }
              }}
            >
              {saving ? 'Saving...' : 'Save'}
            </Button>
          </div>
        </div>
      </div>
    </Modal>
  );
}
