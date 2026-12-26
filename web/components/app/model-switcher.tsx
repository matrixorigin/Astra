'use client';

import { Check, ChevronDown, Circle } from 'lucide-react';
import { useCallback, useEffect, useRef, useState } from 'react';
import { PersonalModels } from '@/components/app/personal-models';
import { Popover } from '@/components/ui/popover';
import { listModels, type ModelCatalogResponse } from '@/lib/api/models';
import type { ModelSummary } from '@/lib/api/types';
import { cn } from '@/lib/utils/cn';

type CatalogLoadState =
  | { kind: 'loading' }
  | { kind: 'loaded'; catalog: ModelCatalogResponse }
  | { kind: 'error' };

const ACCESS_STATUS_PRIORITY = {
  action_required: 0,
  disabled: 1,
  unavailable: 2,
  degraded: 3,
  setting_up: 4,
  ready: 5,
} satisfies Record<ModelCatalogResponse['accesses'][number]['status'], number>;

function primaryUnavailableAccess(catalog: ModelCatalogResponse) {
  return catalog.accesses
    .filter((access) => !access.usable)
    .sort(
      (left, right) =>
        ACCESS_STATUS_PRIORITY[left.status] - ACCESS_STATUS_PRIORITY[right.status],
    )[0];
}

function unavailableMessage(catalog: ModelCatalogResponse) {
  const access = primaryUnavailableAccess(catalog);
  if (!access) return 'No eligible models are available.';

  if (access.status === 'setting_up') {
    return `${access.label} is being set up. Models will appear when it is ready.`;
  }
  if (access.actions.includes('reauthenticate')) {
    return `Reconnect ${access.label} to continue.`;
  }
  if (access.actions.includes('manage_billing')) {
    return `Update billing for ${access.label} to continue.`;
  }
  if (access.actions.includes('configure_device_models')) {
    return 'Add an eligible model on this device.';
  }
  if (access.actions.includes('reconnect_device')) {
    return 'Reconnect this device to use its models.';
  }
  if (access.actions.includes('contact_administrator')) {
    return access.status === 'disabled'
      ? `${access.label} is disabled by policy.`
      : 'Ask an administrator to enable an eligible model.';
  }
  if (access.actions.includes('retry')) {
    return access.retry_after_seconds
      ? `${access.label} is temporarily unavailable. Try again in ${access.retry_after_seconds}s.`
      : `${access.label} is temporarily unavailable. Try again.`;
  }
  return 'No eligible models are available.';
}

function emptyCatalogLabel(catalog: ModelCatalogResponse) {
  const status = primaryUnavailableAccess(catalog)?.status;
  switch (status) {
    case 'setting_up':
      return 'Setting up model access';
    case 'action_required':
      return 'Model access needs attention';
    case 'disabled':
      return 'Model access disabled';
    case 'degraded':
    case 'unavailable':
      return 'Models temporarily unavailable';
    default:
      return 'No models available';
  }
}

export function ModelSwitcher({
  value,
  onChange,
  onDefaultChange,
  onModelAvailabilityChange,
  thinking,
  onThinkingChange,
}: {
  value: string;
  onChange: (value: string) => void;
  onDefaultChange?: (value: string) => void;
  onModelAvailabilityChange?: (available: boolean) => void;
  thinking: boolean;
  onThinkingChange: (value: boolean) => void;
}) {
  const currentValue = useRef(value);
  currentValue.current = value;
  const catalogRead = useRef(0);
  const [manage, setManage] = useState(false);
  const [catalogState, setCatalogState] = useState<CatalogLoadState>({
    kind: 'loading',
  });

  const loadCatalog = useCallback(() => {
    const version = ++catalogRead.current;
    setCatalogState({ kind: 'loading' });
    listModels()
      .then((catalog) => { if (version === catalogRead.current) setCatalogState({ kind: 'loaded', catalog }); })
      .catch(() => {
        if (version === catalogRead.current) setCatalogState({ kind: 'error' });
      });
  }, []);

  useEffect(() => {
    loadCatalog();
  }, [loadCatalog]);

  const catalog = catalogState.kind === 'loaded' ? catalogState.catalog : undefined;
  const models: ModelSummary[] = catalog?.items ?? [];
  const selected = models.find((model) => model.id === value);
  const defaultModel = catalog?.defaultOfferingId
    ? models.find((model) => model.id === catalog.defaultOfferingId)
    : undefined;
  const shouldSelectDefault = Boolean(defaultModel) && !value;
  const visibleSelected = selected ?? (shouldSelectDefault ? defaultModel : undefined);
  const modelUnavailable = Boolean(catalog) && Boolean(value) && !visibleSelected;

  useEffect(() => {
    if (!defaultModel || !shouldSelectDefault || value === defaultModel.id) {
      return;
    }
    (onDefaultChange ?? onChange)(defaultModel.id);
  }, [defaultModel, onChange, onDefaultChange, shouldSelectDefault, value]);

  useEffect(() => {
    onModelAvailabilityChange?.(
      Boolean(catalog) && Boolean(visibleSelected) && !modelUnavailable,
    );
  }, [catalog, modelUnavailable, onModelAvailabilityChange, visibleSelected]);

  return (
    <Popover
      align="end"
      trigger={
        <button
          type="button"
          data-invalid={modelUnavailable || undefined}
          title={modelUnavailable ? value : undefined}
          className="flex max-w-56 items-center gap-2 rounded-control px-2 py-1 text-sm text-text-secondary hover:bg-surface-muted hover:text-text"
        >
          <span className="truncate">
            {visibleSelected?.name ??
              (modelUnavailable
                ? 'Unavailable model'
                : catalogState.kind === 'loading'
                  ? 'Loading models…'
                  : catalogState.kind === 'error'
                    ? 'Model access unavailable'
                  : catalog
                    ? emptyCatalogLabel(catalog)
                    : 'No models available')}
          </span>
          <ChevronDown className="size-4" />
        </button>
      }
      className="w-80 overflow-hidden p-0"
    >
      <div className="flex flex-col">
        <div className="max-h-[25vh] min-h-0 space-y-1 overflow-y-auto overscroll-contain p-2 pr-1">
          {catalogState.kind === 'error' ? (
            <div className="space-y-3 px-3 py-4 text-sm text-text-muted">
              <p>Model Access could not be loaded. Sign in again or retry.</p>
              <button
                type="button"
                onClick={loadCatalog}
                className="font-medium text-text hover:text-accent"
              >
                Retry
              </button>
            </div>
          ) : null}
          {catalogState.kind === 'loading' ? (
            <div className="px-3 py-4 text-sm text-text-muted">
              Loading model access…
            </div>
          ) : null}
          {catalog && models.length === 0 ? (
            <div className="space-y-3 px-3 py-4 text-sm text-text-muted">
              <p>{unavailableMessage(catalog)}</p>
              {primaryUnavailableAccess(catalog)?.actions.includes('retry') ? (
                <button
                  type="button"
                  onClick={loadCatalog}
                  className="font-medium text-text hover:text-accent"
                >
                  Retry
                </button>
              ) : null}
            </div>
          ) : null}
          {models.map((model) => {
            const checked = model.id === (visibleSelected?.id ?? value);
            return (
              <button
                key={model.id}
                aria-current={checked || undefined}
                type="button"
                onClick={() => onChange(model.id)}
                className="flex w-full items-start gap-2.5 rounded-control px-3 py-2 text-left hover:bg-surface-muted"
              >
                <Circle className={cn('mt-1 size-3', checked && 'fill-accent text-accent')} />
                <span className="min-w-0 flex-1">
                  <span className="flex items-center gap-2 text-[13px] font-semibold leading-5">
                    {model.name}
                    {model.tier === 'upgrade' ? (
                      <span className="rounded-full bg-surface-muted px-2 py-0.5 text-xs text-text-muted">
                        Upgrade
                      </span>
                    ) : null}
                  </span>
                  <span className="mt-0.5 block text-[11px] leading-4 text-text-muted">{model.subtitle}</span>
                </span>
                {checked ? <Check className="size-4 text-accent" /> : null}
              </button>
            );
          })}
        </div>

        {(manage || (catalog && !catalog.accesses.some((access) => access.kind === 'astra_cloud'))) ? <>
          <button type="button" className="px-3 py-2 text-left text-sm" onClick={() => { if (manage) loadCatalog(); setManage(!manage); }}>Add or manage my models</button>
          {manage ? <PersonalModels onChanged={(id, refreshed) => {
            if (refreshed === null) { loadCatalog(); return; }
            ++catalogRead.current;
            if (!refreshed) { setCatalogState({ kind: 'loading' }); return; }
            setCatalogState({ kind: 'loaded', catalog: refreshed });
            if (!refreshed.items.some((model) => model.id === currentValue.current) && id && refreshed.items.some((model) => model.id === id)) onChange(id);
          }} /> : null}
        </> : null}
        <div className="border-t border-border" />
        <button
          type="button"
          aria-pressed={thinking}
          onClick={() => onThinkingChange(!thinking)}
          className="m-2 mt-1 flex shrink-0 items-center gap-3 rounded-control px-3 py-3 text-left hover:bg-surface-muted"
        >
          <span className={cn('h-4 w-8 rounded-full p-0.5', thinking ? 'bg-accent' : 'bg-border-strong')}>
            <span
              className={cn(
                'block size-3 rounded-full bg-white',
                thinking && 'translate-x-4',
              )}
            />
          </span>
          <span>
            <span className="block text-sm font-medium">Adaptive thinking</span>
            <span className="block text-xs text-text-muted">Thinks for more complex tasks</span>
          </span>
        </button>
      </div>
    </Popover>
  );
}
