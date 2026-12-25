export function AstraMark({ size = 28 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 32 32" fill="none" aria-hidden="true">
      <path d="M16 2.75 19.1 11l8.15 3.1-8.15 3.1L16 25.5l-3.1-8.3L4.75 14.1 12.9 11 16 2.75Z" fill="currentColor" />
      <path d="m25.2 21.2 1.25 3.3 3.3 1.25-3.3 1.25-1.25 3.3-1.25-3.3-3.3-1.25 3.3-1.25 1.25-3.3Z" fill="currentColor" opacity=".65" />
    </svg>
  )
}
