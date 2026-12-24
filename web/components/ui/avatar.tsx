import { cn } from '@/lib/utils/cn';

const graphemeSegmenter = typeof Intl.Segmenter === 'function'
  ? new Intl.Segmenter(undefined, { granularity: 'grapheme' })
  : null;

function firstInitial(part: string) {
  const first = graphemeSegmenter?.segment(part)[Symbol.iterator]().next().value?.segment
    ?? Array.from(part.normalize('NFC'))[0]
    ?? '';
  return first.toUpperCase();
}

export function Avatar({ name, className }: { name: string; className?: string }) {
  const initials = name
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 2)
    .map(firstInitial)
    .join('');
  return (
    <span
      className={cn(
        'inline-flex size-8 shrink-0 items-center justify-center rounded-full bg-accent-soft text-xs font-semibold text-accent',
        className,
      )}
      aria-hidden="true"
    >
      {initials || 'A'}
    </span>
  );
}
