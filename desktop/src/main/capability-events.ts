import { mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import path from 'node:path'
import type { CapabilityOperationEvent } from '@shared/types'

interface EventStoreFile {
  version: 1
  events: CapabilityOperationEvent[]
}

const MAX_EVENT_CHARS = 2000
const MAX_EVENTS = 500

export function sanitizeOperationDetail(value: string): string {
  return value
    .replace(/("(?:[^"\\]|\\.)*?(?:token|secret|password|credential|api[_-]?key|authorization)(?:[^"\\]|\\.)*?"\s*:\s*)"(?:[^"\\]|\\.)*"/gi, '$1"已配置"')
    .replace(/\bBearer\s+\S+/gi, 'Bearer 已配置')
    .slice(0, MAX_EVENT_CHARS)
}

export class CapabilityEventStore {
  private data: EventStoreFile | null = null
  private writeQueue: Promise<void> = Promise.resolve()

  constructor(private readonly file: string) {}

  async list(): Promise<CapabilityOperationEvent[]> {
    const data = await this.load()
    return [...data.events].sort((a, b) => b.createdAt.localeCompare(a.createdAt))
  }

  async append(input: Omit<CapabilityOperationEvent, 'id' | 'createdAt'>): Promise<CapabilityOperationEvent> {
    const data = await this.load()
    const event: CapabilityOperationEvent = {
      ...input,
      detail: sanitizeOperationDetail(input.detail),
      id: crypto.randomUUID(),
      createdAt: new Date().toISOString(),
    }
    data.events.unshift(event)
    data.events = data.events.slice(0, MAX_EVENTS)
    this.writeQueue = this.writeQueue.catch(() => undefined).then(async () => {
      await mkdir(path.dirname(this.file), { recursive: true })
      const temporary = `${this.file}.tmp-${crypto.randomUUID()}`
      await writeFile(temporary, `${JSON.stringify(data, null, 2)}\n`, 'utf8')
      await rename(temporary, this.file)
    })
    await this.writeQueue
    return event
  }

  private async load(): Promise<EventStoreFile> {
    if (this.data) return this.data
    try {
      const stored = JSON.parse(await readFile(this.file, 'utf8')) as Partial<EventStoreFile>
      this.data = {
        version: 1,
        events: Array.isArray(stored.events) ? stored.events.filter(isCapabilityEvent) : [],
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      this.data = { version: 1, events: [] }
    }
    return this.data
  }
}

function isCapabilityEvent(value: unknown): value is CapabilityOperationEvent {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const event = value as Partial<CapabilityOperationEvent>
  return typeof event.id === 'string' && typeof event.source === 'string' && typeof event.action === 'string'
    && (event.status === 'success' || event.status === 'failed' || event.status === 'running')
    && typeof event.detail === 'string' && typeof event.createdAt === 'string'
}
