export interface CloseEvent {
  preventDefault(): void
}

interface AppCloseGuardOptions {
  runningTaskCount(): number
  confirm(taskCount: number): Promise<boolean>
  pauseTasks(): Promise<void>
  quit(): void
  reportPauseError(error: unknown): void | Promise<void>
}

export class AppCloseGuard {
  private inFlight: Promise<void> | null = null
  private quitting = false

  constructor(private readonly options: AppCloseGuardOptions) {}

  handleClose(event: CloseEvent): boolean {
    if (this.quitting) return false
    if (!this.inFlight && this.options.runningTaskCount() === 0) return false
    event.preventDefault()
    void this.requestClose()
    return true
  }

  requestClose(): Promise<void> {
    if (this.inFlight) return this.inFlight
    if (this.quitting || this.options.runningTaskCount() === 0) return Promise.resolve()
    this.inFlight = this.confirmPauseAndQuit().finally(() => {
      this.inFlight = null
    })
    return this.inFlight
  }

  private async confirmPauseAndQuit(): Promise<void> {
    try {
      const confirmed = await this.options.confirm(this.options.runningTaskCount())
      if (!confirmed) return
      await this.options.pauseTasks()
    } catch (error) {
      await this.options.reportPauseError(error)
      return
    }
    this.quitting = true
    this.options.quit()
  }
}
