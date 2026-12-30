import { app, Menu, Notification, Tray, nativeImage, type MenuItemConstructorOptions } from 'electron'
import { notificationBadgeLabel, normalizeNotificationPreferences } from '@shared/notifications'
import type {
  DesktopNotificationItem,
  DesktopNotificationKind,
  DesktopNotificationSnapshot,
  NotificationTarget,
} from '@shared/types'

type NotificationPreferences = Parameters<typeof normalizeNotificationPreferences>[0]

type NotificationInput = NotificationTarget & {
  id: string
  kind: DesktopNotificationKind
  title: string
  body: string
}

interface NotificationCenterOptions {
  onNavigate: (target: NotificationTarget) => void | Promise<void>
  onChange: () => void
  onActivate: () => void
  onToggleDoNotDisturb: () => void | Promise<void>
}

const kindLabels: Record<DesktopNotificationKind, string> = {
  completed: '已完成',
  failed: '失败',
  approval: '需要审批',
  collaboration: '协作回传',
}

export class DesktopNotificationCenter {
  private items: DesktopNotificationItem[] = []
  private tray: Tray | null = null
  private preferences = normalizeNotificationPreferences({})

  constructor(private readonly options: NotificationCenterOptions) {}

  start(): void {
    if (this.tray) return
    this.tray = new Tray(nativeImage.createEmpty())
    this.tray.on('click', this.options.onActivate)
    this.syncChrome(false)
  }

  notify(input: NotificationInput, preferences: NotificationPreferences): void {
    this.preferences = normalizeNotificationPreferences(preferences)
    if (!this.preferences.notificationsEnabled || this.items.some((item) => item.id === input.id)) return
    const item: DesktopNotificationItem = { ...input, createdAt: new Date().toISOString() }
    this.items.unshift(item)
    this.items = this.items.slice(0, 50)
    if (!this.preferences.notificationDoNotDisturb && Notification.isSupported()) {
      const notification = new Notification({ title: item.title, body: item.body })
      notification.on('click', () => void this.open(item.id).catch(() => undefined))
      notification.show()
    }
    this.syncChrome()
  }

  setPreferences(preferences: NotificationPreferences): void {
    this.preferences = normalizeNotificationPreferences(preferences)
    this.syncChrome(false)
  }

  snapshot(): DesktopNotificationSnapshot {
    return { unreadCount: this.items.length, items: this.items.slice(0, 20) }
  }

  async open(id: string): Promise<void> {
    const item = this.items.find((entry) => entry.id === id)
    if (!item) return
    this.items = this.items.filter((entry) => entry.id !== id)
    this.syncChrome()
    await this.options.onNavigate({
      conversationId: item.conversationId,
      messageId: item.messageId,
      approvalId: item.approvalId,
      scheduledTaskId: item.scheduledTaskId,
      scheduledRunId: item.scheduledRunId,
    })
  }

  dismiss(id: string): void {
    const next = this.items.filter((entry) => entry.id !== id)
    if (next.length === this.items.length) return
    this.items = next
    this.syncChrome()
  }

  markConversationRead(conversationId: string): void {
    const next = this.items.filter((entry) => entry.conversationId !== conversationId)
    if (next.length === this.items.length) return
    this.items = next
    this.syncChrome()
  }

  clear(): void {
    if (this.items.length === 0) return
    this.items = []
    this.syncChrome()
  }

  destroy(): void {
    this.tray?.destroy()
    this.tray = null
    this.items = []
    this.updateBadge()
  }

  private syncChrome(notify = true): void {
    this.updateBadge()
    const count = this.items.length
    if (this.tray) {
      this.tray.setTitle(count > 0 ? `Astra ${notificationBadgeLabel(count)}` : 'Astra')
      this.tray.setToolTip(count > 0 ? `Astra Desktop · ${count} 条未读通知` : 'Astra Desktop')
      const recentItems: MenuItemConstructorOptions[] = this.items.slice(0, 8).map((item) => ({
        label: `${item.title} · ${kindLabels[item.kind]}`,
        click: () => void this.open(item.id).catch(() => undefined),
      }))
      const template: MenuItemConstructorOptions[] = [
        { label: '打开 Astra Desktop', click: this.options.onActivate },
        ...(recentItems.length > 0 ? [{ type: 'separator' as const }, ...recentItems] : []),
        { type: 'separator' },
        {
          label: '免打扰',
          type: 'checkbox',
          checked: this.preferences.notificationDoNotDisturb,
          click: () => void this.options.onToggleDoNotDisturb(),
        },
        { label: '全部标为已读', enabled: count > 0, click: () => this.clear() },
      ]
      this.tray.setContextMenu(Menu.buildFromTemplate(template))
    }
    if (notify) this.options.onChange()
  }

  private updateBadge(): void {
    const count = this.items.length
    if (process.platform === 'darwin') app.dock?.setBadge(notificationBadgeLabel(count))
    else app.setBadgeCount(count)
  }
}
