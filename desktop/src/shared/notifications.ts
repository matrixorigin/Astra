export const DEFAULT_NOTIFICATION_PREFERENCES = {
  notificationsEnabled: true,
  notificationDoNotDisturb: false,
} as const

export interface NotificationPreferences {
  notificationsEnabled: boolean
  notificationDoNotDisturb: boolean
}

export function normalizeNotificationPreferences(settings: {
  notificationsEnabled?: unknown
  notificationDoNotDisturb?: unknown
}): NotificationPreferences {
  return {
    notificationsEnabled: settings.notificationsEnabled !== false,
    notificationDoNotDisturb: settings.notificationDoNotDisturb === true,
  }
}

export function notificationBadgeLabel(count: number): string {
  if (count <= 0) return ''
  return count > 99 ? '99+' : String(count)
}
