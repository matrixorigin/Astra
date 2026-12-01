import { useCallback, useEffect, useRef, useState } from 'react'
import type { Workspace } from '@shared/types'

export const DISCOVERY_IDS = ['author-star', 'name-code', 'ignition', 'handshake', 'star-note', 'version-fossil'] as const
export type DiscoveryId = (typeof DISCOVERY_IDS)[number]
export type WycccMomentState =
  | { type: 'ignition'; workspace: Workspace }
  | { type: 'handshake' }
  | { type: 'note'; text: string }
  | { type: 'signature' }

const STORAGE_KEY = 'astra.wyccc.discoveries.v1'
export const AUTHOR_SIGNATURE = 'wyccc'

export const DISCOVERY_DETAILS: Record<DiscoveryId, { title: string; hint: string }> = {
  'author-star': { title: '作者星', hint: '有些答案，藏在名字里。' },
  'name-code': { title: '名字暗号', hint: '有些名字，不必写进输入框。' },
  ignition: { title: '点火', hint: '有些组合，适合点火。' },
  handshake: { title: '握手', hint: '有些合作，会留下光。' },
  'star-note': { title: '星语', hint: '有些标记，也想多说一句；夜深时也许不同。' },
  'version-fossil': { title: '版本化石', hint: '有些版本，不只是数字。' },
}

export const AUTHOR_NOTES = [
  '做得不错，继续保持好奇。',
  '工具应该可靠，也应该有一点可爱。',
  '复杂的事情交给 Astra，奇怪的想法留给自己。',
  '这条消息没有任务，只想说：做得不错。',
]

export const NIGHT_AUTHOR_NOTE = '夜深了，星星不催你，我也不催。wyccc 留'
export const AUTHOR_ECHO = '谢谢你找到这里。愿你也在喜欢的东西里，留下自己的名字。wyccc 留'

export function isWycccQuery(query: string): boolean {
  return query.trim().toLocaleLowerCase() === 'wyccc'
}

export function isIgnitionWorkspace(workspace: Pick<Workspace, 'emoji' | 'color' | 'shape'>): boolean {
  return workspace.emoji === '🚀' && workspace.color === 'blue' && workspace.shape === 'diamond'
}

export function parseDiscoveries(raw: string | null): Set<DiscoveryId> {
  if (!raw) return new Set()
  try {
    const parsed = JSON.parse(raw) as unknown
    if (!Array.isArray(parsed)) return new Set()
    return new Set(parsed.filter((id): id is DiscoveryId => DISCOVERY_IDS.includes(id as DiscoveryId)))
  } catch {
    return new Set()
  }
}

function readDiscoveries(): Set<DiscoveryId> {
  if (typeof localStorage === 'undefined') return new Set()
  return parseDiscoveries(localStorage.getItem(STORAGE_KEY))
}

export function nextClickTimes(times: readonly number[], now: number, required: number, windowMs = 2_000): number[] {
  const recent = [...times.filter((time) => now - time <= windowMs), now]
  return recent.length >= required ? [] : recent
}

export function authorNoteAt(index: number): string {
  return AUTHOR_NOTES[((index % AUTHOR_NOTES.length) + AUTHOR_NOTES.length) % AUTHOR_NOTES.length]
}

export function authorNoteFor(index: number, hour: number): string {
  return Number.isInteger(hour) && hour >= 0 && hour < 6 ? NIGHT_AUTHOR_NOTE : authorNoteAt(index)
}

export function nextSignatureSequence(sequence: string, key: string): string {
  if (key.length !== 1) return ''
  const normalizedKey = key.toLocaleLowerCase()
  const next = `${sequence}${normalizedKey}`
  if (AUTHOR_SIGNATURE.startsWith(next)) return next
  return normalizedKey === AUTHOR_SIGNATURE[0] ? AUTHOR_SIGNATURE[0] : ''
}

function isEditableTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return target.isContentEditable || Boolean(target.closest('input, textarea, select, [contenteditable]:not([contenteditable="false"]), [role="textbox"]'))
}

export function useWycccSecrets() {
  const [discovered, setDiscovered] = useState<Set<DiscoveryId>>(readDiscoveries)
  const [observatoryOpen, setObservatoryOpen] = useState(false)
  const [moment, setMoment] = useState<WycccMomentState | null>(null)
  const [fossilOpen, setFossilOpen] = useState(false)
  const noteIndex = useRef(0)
  const signatureSequence = useRef('')
  const momentTimer = useRef<ReturnType<typeof setTimeout> | null>(null)

  useEffect(() => () => {
    if (momentTimer.current) clearTimeout(momentTimer.current)
  }, [])

  const discover = useCallback((id: DiscoveryId) => {
    setDiscovered((current) => {
      if (current.has(id)) return current
      const next = new Set(current).add(id)
      if (typeof localStorage !== 'undefined') localStorage.setItem(STORAGE_KEY, JSON.stringify([...next]))
      return next
    })
  }, [])

  const clearMomentTimer = useCallback(() => {
    if (momentTimer.current) clearTimeout(momentTimer.current)
    momentTimer.current = null
  }, [])

  const showMoment = useCallback((next: WycccMomentState, duration: number) => {
    clearMomentTimer()
    setMoment(next)
    momentTimer.current = setTimeout(() => {
      setMoment(null)
      momentTimer.current = null
    }, duration)
  }, [clearMomentTimer])

  const openObservatory = useCallback(() => {
    discover('author-star')
    setObservatoryOpen(true)
  }, [discover])

  const ignite = useCallback((workspace: Workspace) => {
    if (!isIgnitionWorkspace(workspace)) return
    discover('ignition')
    showMoment({ type: 'ignition', workspace }, 1_300)
  }, [discover, showMoment])

  const celebrateHandshake = useCallback(() => {
    discover('handshake')
    showMoment({ type: 'handshake' }, 1_400)
  }, [discover, showMoment])

  const showAuthorNote = useCallback(() => {
    discover('star-note')
    showMoment({ type: 'note', text: authorNoteFor(noteIndex.current, new Date().getHours()) }, 2_400)
    noteIndex.current += 1
  }, [discover, showMoment])

  const showNameCode = useCallback(() => {
    discover('name-code')
    showMoment({ type: 'signature' }, 2_400)
  }, [discover, showMoment])

  const showAuthorEcho = useCallback(() => {
    showMoment({ type: 'note', text: AUTHOR_ECHO }, 3_200)
  }, [showMoment])

  useEffect(() => {
    const handleSignature = (event: KeyboardEvent) => {
      if (event.metaKey || event.ctrlKey || event.altKey || event.isComposing || isEditableTarget(event.target)) {
        signatureSequence.current = ''
        return
      }
      if (event.repeat) return
      const next = nextSignatureSequence(signatureSequence.current, event.key)
      if (next === AUTHOR_SIGNATURE) {
        signatureSequence.current = ''
        showNameCode()
        return
      }
      signatureSequence.current = next
    }
    window.addEventListener('keydown', handleSignature)
    return () => window.removeEventListener('keydown', handleSignature)
  }, [showNameCode])

  const showFossil = useCallback(() => {
    discover('version-fossil')
    setFossilOpen(true)
  }, [discover])

  return {
    discovered,
    observatoryOpen,
    openObservatory,
    closeObservatory: () => setObservatoryOpen(false),
    moment,
    ignite,
    celebrateHandshake,
    showAuthorNote,
    showAuthorEcho,
    fossilOpen,
    showFossil,
    closeFossil: () => setFossilOpen(false),
  }
}
