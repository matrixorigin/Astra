import type { EventEmitter } from 'node:events'
import type { ProgressInfo, UpdateCheckResult, UpdateDownloadedEvent, UpdateInfo } from 'electron-updater'
import type { UpdateSnapshot } from '@shared/types'

export interface UpdateUpdater extends EventEmitter {
  autoDownload: boolean
  autoInstallOnAppQuit: boolean
  autoRunAppAfterInstall: boolean
  allowDowngrade: boolean
  setFeedURL(options: { provider: 'generic'; url: string }): void
  checkForUpdates(): Promise<UpdateCheckResult | null>
  downloadUpdate(): Promise<Array<string>>
}

interface UpdateServiceOptions {
  packaged: boolean
  platform?: NodeJS.Platform
  currentVersion: string
  defaultFeedUrl?: string
  runtimeFeedUrl?: string
  getFeedUrl: () => string | undefined
  updater: UpdateUpdater
  now?: () => Date
}

export function normalizeUpdateFeedUrl(value: string): string {
  const input = value.trim()
  if (!input) return ''
  let url: URL
  try {
    url = new URL(input)
  } catch {
    throw new Error('更新源地址无效，请输入完整的 HTTPS 地址。')
  }
  const loopback = url.hostname === '127.0.0.1' || url.hostname === 'localhost' || url.hostname === '[::1]'
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback)) {
    throw new Error('更新源必须使用 HTTPS；本机验收仅允许 localhost。')
  }
  if (url.username || url.password || url.hash || url.search) {
    throw new Error('更新源地址不能包含账号、查询参数或片段。')
  }
  url.pathname = url.pathname.replace(/\/+$/, '').replace(/\/latest-mac\.yml$/, '').replace(/\/+$/, '')
  return url.toString().replace(/\/$/, '')
}

function releaseNotesText(releaseNotes: UpdateInfo['releaseNotes']): string {
  if (typeof releaseNotes === 'string') return releaseNotes.trim()
  if (!Array.isArray(releaseNotes)) return ''
  return releaseNotes.map((note) => [note.version ? `版本 ${note.version}` : '', note.note || ''].filter(Boolean).join('\n')).join('\n\n').trim()
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

export class UpdateService {
  private readonly listeners = new Set<(state: UpdateSnapshot) => void>()
  private checkPromise: Promise<UpdateSnapshot> | null = null
  private downloadPromise: Promise<UpdateSnapshot> | null = null
  private downloadedFile = ''
  private downloadedSha512 = ''
  private feedUrl = ''
  private state: UpdateSnapshot

  constructor(private readonly options: UpdateServiceOptions) {
    this.options.updater.autoDownload = false
    this.options.updater.autoInstallOnAppQuit = false
    this.options.updater.autoRunAppAfterInstall = false
    this.options.updater.allowDowngrade = false
    this.state = this.baseState()
    try {
      this.configure(this.resolveFeedUrl())
    } catch (error) {
      this.state = { ...this.baseState(), phase: 'error', error: errorMessage(error) }
    }
    this.options.updater.on('checking-for-update', () => this.patch({ phase: 'checking', error: undefined }))
    this.options.updater.on('update-available', (info: UpdateInfo) => this.patch({
      phase: 'available',
      availableVersion: info.version,
      releaseNotes: releaseNotesText(info.releaseNotes),
      error: undefined,
    }))
    this.options.updater.on('update-not-available', () => this.patch({ phase: 'up-to-date', error: undefined }))
    this.options.updater.on('download-progress', (progress: ProgressInfo) => this.patch({
      phase: 'downloading',
      progress: {
        percent: Math.max(0, Math.min(100, progress.percent)),
        bytesPerSecond: progress.bytesPerSecond,
        transferred: progress.transferred,
        total: progress.total,
      },
      error: undefined,
    }))
    this.options.updater.on('update-downloaded', (info: UpdateDownloadedEvent) => {
      this.downloadedFile = info.downloadedFile || ''
      this.downloadedSha512 = info.sha512 || ''
      this.patch({
        phase: 'downloaded',
        availableVersion: info.version,
        releaseNotes: releaseNotesText(info.releaseNotes) || this.state.releaseNotes,
        progress: undefined,
        error: undefined,
      })
    })
    this.options.updater.on('error', (error: Error) => this.patch({ phase: 'error', error: errorMessage(error) }))
  }

  snapshot(): UpdateSnapshot {
    return { ...this.state, progress: this.state.progress ? { ...this.state.progress } : undefined }
  }

  subscribe(listener: (state: UpdateSnapshot) => void): () => void {
    this.listeners.add(listener)
    listener(this.snapshot())
    return () => this.listeners.delete(listener)
  }

  configure(value: string): UpdateSnapshot {
    const feedUrl = normalizeUpdateFeedUrl(value)
    if (feedUrl !== this.feedUrl) {
      this.feedUrl = feedUrl
      if (feedUrl) this.options.updater.setFeedURL({ provider: 'generic', url: feedUrl })
    }
    this.downloadedFile = ''
    this.downloadedSha512 = ''
    this.state = this.baseState()
    this.emit()
    return this.snapshot()
  }

  reconfigure(): UpdateSnapshot {
    return this.configure(this.resolveFeedUrl())
  }

  async check(): Promise<UpdateSnapshot> {
    if (this.checkPromise) return this.checkPromise
    if (this.state.phase === 'downloading' || this.state.phase === 'downloaded' || this.state.phase === 'installing') {
      throw new Error('请等待当前更新操作完成。')
    }
    if (!this.options.packaged || (this.options.platform ?? process.platform) !== 'darwin') {
      this.state = { ...this.baseState(), phase: 'unsupported', error: '自动更新仅支持已安装的 macOS 版本。' }
      this.emit()
      return this.snapshot()
    }
    const feedUrl = this.resolveFeedUrl()
    if (!feedUrl) {
      this.state = { ...this.baseState(), phase: 'unconfigured', error: '尚未配置更新源。' }
      this.emit()
      return this.snapshot()
    }
    if (feedUrl !== this.feedUrl) this.configure(feedUrl)
    this.patch({ phase: 'checking', error: undefined })
    this.checkPromise = (async () => {
      try {
        const result = await this.options.updater.checkForUpdates()
        if (!result?.isUpdateAvailable) {
          this.patch({ phase: 'up-to-date', checkedAt: this.options.now?.().toISOString(), error: undefined })
        } else if (this.state.phase === 'checking') {
          this.patch({
            phase: 'available',
            availableVersion: result.updateInfo.version,
            releaseNotes: releaseNotesText(result.updateInfo.releaseNotes),
            checkedAt: this.options.now?.().toISOString(),
            error: undefined,
          })
        }
      } catch (error) {
        this.patch({ phase: 'error', error: errorMessage(error) })
      } finally {
        this.checkPromise = null
      }
      return this.snapshot()
    })()
    return this.checkPromise
  }

  async download(): Promise<UpdateSnapshot> {
    if (this.downloadPromise) return this.downloadPromise
    if (this.state.phase !== 'available' && !(this.state.phase === 'error' && this.state.availableVersion)) {
      throw new Error('请先检查并发现可用更新。')
    }
    this.patch({ phase: 'downloading', progress: { percent: 0, bytesPerSecond: 0, transferred: 0, total: 0 }, error: undefined })
    this.downloadPromise = (async () => {
      try {
        await this.options.updater.downloadUpdate()
        if (this.state.phase === 'downloading') this.patch({ phase: 'downloaded' })
      } catch (error) {
        this.patch({ phase: 'error', error: errorMessage(error) })
      } finally {
        this.downloadPromise = null
      }
      return this.snapshot()
    })()
    return this.downloadPromise
  }

  installation(): { file: string; sha512: string; version: string } | null {
    if (this.state.phase !== 'downloaded' || !this.downloadedFile || !this.downloadedSha512 || !this.state.availableVersion) {
      return null
    }
    return { file: this.downloadedFile, sha512: this.downloadedSha512, version: this.state.availableVersion }
  }

  markInstalling(): void {
    if (this.state.phase !== 'downloaded' || !this.installation()) throw new Error('更新尚未下载完成。')
    this.patch({ phase: 'installing', error: undefined })
  }

  dispose(): void {
    this.options.updater.removeAllListeners()
    this.listeners.clear()
  }

  private resolveFeedUrl(): string {
    return this.options.getFeedUrl() || this.options.runtimeFeedUrl || this.options.defaultFeedUrl || ''
  }

  private baseState(): UpdateSnapshot {
    const configured = Boolean(this.feedUrl)
    return {
      phase: configured ? 'idle' : 'unconfigured',
      currentVersion: this.options.currentVersion,
      feedConfigured: configured,
      canDownload: false,
      canInstall: false,
    }
  }

  private patch(patch: Partial<UpdateSnapshot>): void {
    const phase = patch.phase ?? this.state.phase
    this.state = {
      ...this.state,
      ...patch,
      phase,
      feedConfigured: Boolean(this.feedUrl),
      canDownload: phase === 'available' || (phase === 'error' && Boolean(this.state.availableVersion)),
      canInstall: phase === 'downloaded',
    }
    this.emit()
  }

  private emit(): void {
    const state = this.snapshot()
    for (const listener of this.listeners) listener(state)
  }
}
