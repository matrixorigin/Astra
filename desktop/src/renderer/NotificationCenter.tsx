import { Badge, Button, Dropdown, Switch, Tooltip, type MenuProps } from 'antd'
import { BellOutlined, CheckOutlined } from '@ant-design/icons'
import type { DesktopSnapshot } from '@shared/types'

type NotificationSettings = Pick<DesktopSnapshot['settings'], 'notificationsEnabled' | 'notificationDoNotDisturb'>

export function NotificationButton({
  snapshot,
  onOpen,
  onClear,
}: {
  snapshot: DesktopSnapshot
  onOpen: (id: string) => void
  onClear: () => void
}) {
  const notifications = snapshot.notifications
  const items: MenuProps['items'] = notifications.items.length > 0 ? [
    ...notifications.items.map((item) => ({
      key: item.id,
      label: (
        <span className="notification-menu-item">
          <strong>{item.title}</strong>
          <span>{item.body}</span>
          <small>{new Date(item.createdAt).toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })}</small>
        </span>
      ),
    })),
    { type: 'divider' },
    { key: 'clear-all', label: '全部标为已读', icon: <CheckOutlined /> },
  ] : [{ key: 'empty', label: '没有未读通知', disabled: true }]
  return (
    <Dropdown
      trigger={['click']}
      placement="bottomRight"
      classNames={{ root: 'notification-menu-overlay' }}
      menu={{
        items,
        onClick: ({ key }) => {
          if (key === 'clear-all') onClear()
          else if (key !== 'empty') onOpen(key)
        },
      }}
    >
      <Badge count={notifications.unreadCount} overflowCount={99} size="small" className="header-notification-badge">
        <Tooltip title="通知">
          <Button type="text" icon={<BellOutlined />} aria-label={`通知${notifications.unreadCount ? `，${notifications.unreadCount} 条未读` : ''}`} />
        </Tooltip>
      </Badge>
    </Dropdown>
  )
}

export function NotificationSettings({
  value,
  onChange,
}: {
  value: NotificationSettings
  onChange: (patch: NotificationSettings) => void
}) {
  return (
    <div className="notification-settings">
      <div>
        <span>智能通知</span>
        <Switch
          aria-label="智能通知"
          checked={value.notificationsEnabled !== false}
          onChange={(notificationsEnabled) => onChange({ notificationsEnabled })}
        />
      </div>
      <div>
        <span>免打扰</span>
        <Switch
          aria-label="免打扰"
          checked={value.notificationDoNotDisturb === true}
          onChange={(notificationDoNotDisturb) => onChange({ notificationDoNotDisturb })}
        />
      </div>
    </div>
  )
}
