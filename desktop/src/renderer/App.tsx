import { useCallback, useEffect, useMemo, useRef, useState, type ComponentRef, type ReactNode, type TouchEvent, type WheelEvent } from 'react'
import { App as AntApp, Alert, Button, Checkbox, ConfigProvider, Drawer, Dropdown, Empty, Input, Listy, Modal, Progress, Select, Skeleton, Tooltip, type MenuProps } from 'antd'
import {
  ArrowDownOutlined,
  ArrowUpOutlined,
  ArrowLeftOutlined,
  ArrowRightOutlined,
  AppstoreOutlined,
  BarChartOutlined,
  BookOutlined,
  BranchesOutlined,
  CheckCircleFilled,
  CheckSquareOutlined,
  ClockCircleOutlined,
  CloseOutlined,
  CodeOutlined,
  MacCommandOutlined,
  CopyOutlined,
  DeleteOutlined,
  DesktopOutlined,
  DownOutlined,
  DownloadOutlined,
  EditOutlined,
  ExportOutlined,
  FileTextOutlined,
  FlagOutlined,
  FolderOpenOutlined,
  FolderOutlined,
  GlobalOutlined,
  ImportOutlined,
  InboxOutlined,
  HistoryOutlined,
  KeyOutlined,
  LoadingOutlined,
  LinkOutlined,
  MailOutlined,
  MenuOutlined,
  MessageOutlined,
  MenuFoldOutlined,
  MenuUnfoldOutlined,
  MoreOutlined,
  PushpinOutlined,
  PlusOutlined,
  PieChartOutlined,
  PlayCircleOutlined,
  ReloadOutlined,
  RightOutlined,
  RollbackOutlined,
  SaveOutlined,
  SearchOutlined,
  SendOutlined,
  SettingOutlined,
  SmileOutlined,
  StopOutlined,
  TeamOutlined,
  ThunderboltOutlined,
  UploadOutlined,
  WarningFilled,
} from '@ant-design/icons'
import zhCN from 'antd/locale/zh_CN'
import { MAX_FILE_ATTACHMENTS } from '@shared/constants'
import { classifyFile, FILE_ACCEPT, formatFileSize, maxBytesForFile } from '@shared/files'
import type { AutomationState, ChatMessage, CodexDetection, CodexImportOptions, CodexImportProgress, Conversation, ConversationMetadataPatch, DesktopApi, DesktopSnapshot, DocumentPreview, ExternalCapabilities, FileAttachmentInput, McpTestResult, NotificationTarget, PermissionMode, TaskCheckpoint, Workspace, WorkspaceMetadataPatch } from '@shared/types'
import { VISIBLE_PERMISSION_MODES } from '@shared/types'
import { DEFAULT_APPEARANCE, normalizeAppearance, resolveThemeMode, type AppearancePreferences, type ResolvedThemeMode } from '@shared/appearance'
import { AstraMark } from './AstraMark'
import { AppearanceSettings } from './AppearanceSettings'
import { ApprovalCard } from './ApprovalCard'
import { AutomationBar } from './AutomationBar'
import { BrowserPanel } from './BrowserPanel'
import { ContextDrawer } from './ContextDrawer'
import { CapabilityCenter } from './CapabilityCenter'
import { DocumentPanel } from './DocumentPanel'
import { MessageView } from './ChatContent'
import { isExternalLink, resolveDocumentPath, type LinkAction, type LinkActionContext } from './links'
import { buildConversationGroups, buildRecentConversationItems, buildWorkspaceConversationItems } from './conversation-groups'
import { UsageDashboard } from './UsageDashboard'
import { WorkspaceAppearanceModal } from './WorkspaceAppearanceModal'
import { WorkspaceIcon } from './WorkspaceIcon'
import { WorkspaceBriefingPanel } from './WorkspaceBriefingPanel'
import { ConversationReferenceModal } from './ConversationReferenceModal'
import { AstraImportModal } from './AstraImportModal'
import { CodexImportSelectionModal, type CodexImportSelection } from './CodexImportSelectionModal'
import { codexImportItems, codexImportPercent, codexImportRemainingMs, codexSelectionLabel, formatCodexImportRemaining } from './codex-import-view'
import { ConversationDispatchModal } from './ConversationDispatchModal'
import { CollaborationCenter } from './CollaborationCenter'
import { FileAccessControl } from './FileAccessControl'
import { acceptSnapshot, applyMessageDelta } from './streamed-messages'
import { MemoryCenter } from './MemoryCenter'
import { NotificationButton, NotificationSettings } from './NotificationCenter'
import { WorkCenter } from './WorkCenter'
import { ScheduledTasksCenter } from './ScheduledTasksCenter'
import { VoiceInput } from './VoiceInput'
import { VoicePermissionModal } from './VoicePermissionModal'
import { insertVoiceTranscript } from './voice-input'
import { createAntTheme } from './theme'
import './styles.css'

declare global {
  interface Window {
    astraDesktop: DesktopApi
  }
}

const permissionLabels: Record<PermissionMode, string> = {
  prompt: '每次询问',
  accept_edits: '自动允许编辑',
  plan: '只读规划',
  deny: '禁止工具',
  auto: '自动审批',
  bypass: '完全访问',
}

function contextPressure(value: number | undefined): number | undefined {
  if (value === undefined || !Number.isFinite(value)) return undefined
  const percent = value >= 0 && value <= 1 ? value * 100 : value
  return percent > 0 && percent < 10 ? Number(percent.toFixed(1)) : Math.round(percent)
}

const permissionDescriptions: Record<PermissionMode, string> = {
  prompt: '执行命令、修改文件或访问网络前始终询问',
  accept_edits: '自动允许工作区编辑，shell 和外部写入仍确认',
  plan: '只允许读取和调查，不修改文件',
  deny: '只对话，不允许工具',
  auto: '仅在检测到潜在风险时询问',
  bypass: '不再询问，可自由访问文件、终端和网络',
}

const promptTemplates = [
  { command: '/review', label: '审查改动', prompt: '检查当前 Git 改动，找出潜在问题、边界缺陷和缺失测试，并给出修改建议。' },
  { command: '/plan', label: '制定计划', prompt: '为这个项目制定一个可执行的小步改进计划，包含实现顺序和验证方式。' },
  { command: '/tests', label: '补测试', prompt: '结合现有测试体系，为当前改动补充必要测试，并说明覆盖的边界。' },
  { command: '/explain', label: '解释代码', prompt: '梳理这个项目的核心结构和入口，解释关键模块如何协作。' },
  { command: '/fix', label: '修复问题', prompt: '定位当前问题，修改相关代码，并运行必要的验证；遇到不确定处先说明依据。' },
] as const

type PromptTemplate = (typeof promptTemplates)[number]

type PaletteItem = {
  id: string
  section: string
  icon: ReactNode
  label: string
  detail: string
  run: () => void | Promise<void>
}

function timeLabel(value: string): string {
  const date = new Date(value)
  const today = new Date()
  return date.toDateString() === today.toDateString()
    ? date.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })
    : date.toLocaleDateString('zh-CN', { month: '2-digit', day: '2-digit' })
}

async function readAttachment(file: File): Promise<FileAttachmentInput> {
  const definition = classifyFile(file.name, file.type)
  if (!definition) throw new Error(`暂不支持此文件类型：${file.name}`)
  const maxBytes = maxBytesForFile(file.name, definition.mimeType)
  if (file.size > maxBytes) throw new Error(definition.kind === 'image' ? '单张图片不能超过 5 MB。' : '单个文件不能超过 20 MB。')
  const dataUrl = await new Promise<string>((resolve, reject) => {
    const reader = new FileReader()
    reader.onload = () => resolve(String(reader.result))
    reader.onerror = () => reject(new Error(`无法读取文件：${file.name}`))
    reader.readAsDataURL(file)
  })
  return { name: file.name || 'file', mimeType: definition.mimeType, size: file.size, dataUrl }
}

type WorkspaceAction = 'pin' | 'rename' | 'appearance' | 'open' | 'archive' | 'remove'

const WORKSPACE_CONVERSATION_PREVIEW_COUNT = 5

type SidebarDisplayGroup = {
  key: string
  label: string
  items: Conversation[]
  workspace?: Workspace
  recent?: boolean
  totalItems?: number
  collapsed?: boolean
  showAll?: boolean
}

function Sidebar({
  snapshot,
  activeWorkspace,
  conversations,
  batchMode,
  selectedIds,
  onSelect,
  onWorkspace,
  onAdd,
  onNew,
  onImport,
  onOpenImport,
  onOpenCapabilities,
  onOpenCollaboration,
  onOpenUsage,
  onOpenMemory,
  onOpenWork,
  onOpenScheduled,
  onSettings,
  onCollapse,
  onClose,
  onToggleBatch,
  onSelectionChange,
  onRename,
  onMoveGroup,
  onUpdateMetadata,
  onArchive,
  onDelete,
  onSideTask,
  onDelegate,
  onCopyId,
  onWorkspaceAction,
}: {
  snapshot: DesktopSnapshot
  activeWorkspace?: Workspace
  conversations: Conversation[]
  batchMode: boolean
  selectedIds: string[]
  onSelect: (id: string) => void
  onWorkspace: (id: string) => void
  onAdd: () => void
  onNew: () => void
  onImport: () => void
  onOpenImport: () => void
  onOpenCapabilities: () => void
  onOpenCollaboration: () => void
  onOpenUsage: () => void
  onOpenMemory: () => void
  onOpenWork: () => void
  onOpenScheduled: () => void
  onSettings: () => void
  onCollapse: () => void
  onClose?: () => void
  onToggleBatch: () => void
  onSelectionChange: (ids: string[]) => void
  onRename: (conversation: Conversation) => void
  onMoveGroup: (conversation: Conversation) => void
  onUpdateMetadata: (ids: string[], patch: ConversationMetadataPatch) => void
  onArchive: (ids: string[]) => void
  onDelete: (ids: string[]) => void
  onSideTask: (id: string) => void
  onDelegate: (conversation: Conversation) => void
  onCopyId: (id: string) => void
  onWorkspaceAction: (workspace: Workspace, action: WorkspaceAction) => void
}) {
  const [query, setQuery] = useState('')
  const [archivedView, setArchivedView] = useState(false)
  const [openMenuId, setOpenMenuId] = useState<string | null>(null)
  const [openWorkspaceMenuId, setOpenWorkspaceMenuId] = useState<string | null>(null)
  const [collapsedWorkspaceIds, setCollapsedWorkspaceIds] = useState<Set<string>>(new Set())
  const [expandedWorkspaceIds, setExpandedWorkspaceIds] = useState<Set<string>>(new Set())
  const [recentCollapsed, setRecentCollapsed] = useState(false)
  const [searchIds, setSearchIds] = useState<Set<string> | null>(null)
  useEffect(() => {
    const search = query.trim()
    if (!search) {
      setSearchIds(null)
      return
    }
    let cancelled = false
    const timer = window.setTimeout(() => {
      void window.astraDesktop.searchConversations(search, true).then((results) => {
        if (!cancelled) setSearchIds(new Set(results.map((result) => result.conversationId)))
      }).catch(() => {
        if (!cancelled) setSearchIds(new Set(conversations.filter((item) => item.title.toLocaleLowerCase().includes(search.toLocaleLowerCase())).map((item) => item.id)))
      })
    }, 150)
    return () => {
      cancelled = true
      window.clearTimeout(timer)
    }
  }, [query, conversations])
  useEffect(() => {
    setQuery('')
    setArchivedView(false)
    setOpenMenuId(null)
    setOpenWorkspaceMenuId(null)
  }, [activeWorkspace?.id])
  const groups = useMemo(() => buildConversationGroups(conversations, activeWorkspace?.id, query, archivedView, searchIds), [conversations, activeWorkspace?.id, query, archivedView, searchIds])
  const groupedView = !query.trim() && !archivedView
  const recentItems = buildRecentConversationItems(conversations)
  const recentGroup: SidebarDisplayGroup = {
    key: 'recent',
    label: '最近',
    recent: true,
    totalItems: recentItems.length,
    collapsed: !batchMode && recentCollapsed,
    items: !batchMode && recentCollapsed ? [] : recentItems,
  }
  const displayGroups: SidebarDisplayGroup[] = groupedView
    ? [
      ...snapshot.workspaces.map((workspace) => {
        const allItems = buildWorkspaceConversationItems(conversations, workspace.id)
        const collapsed = !batchMode && collapsedWorkspaceIds.has(workspace.id)
        const showAll = batchMode || expandedWorkspaceIds.has(workspace.id)
        return {
          key: `workspace:${workspace.id}`,
          label: workspace.name,
          workspace,
          totalItems: allItems.length,
          collapsed,
          showAll,
          items: collapsed ? [] : showAll ? allItems : allItems.slice(0, WORKSPACE_CONVERSATION_PREVIEW_COUNT),
        }
      }),
      ...(recentItems.length > 0 ? [recentGroup] : []),
    ]
    : groups
  const displayedIds = displayGroups.flatMap((group) => group.items.map((conversation) => conversation.id))
  const selected = new Set(selectedIds)
  const workspaceNames = new Map(snapshot.workspaces.map((workspace) => [workspace.id, workspace.name]))
  const toggleSelection = (id: string) => {
    onSelectionChange(selected.has(id) ? selectedIds.filter((item) => item !== id) : [...selectedIds, id])
  }
  const toggleWorkspaceSet = (setter: typeof setCollapsedWorkspaceIds, id: string) => {
    setter((current) => {
      const next = new Set(current)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }
  const navigationItems: MenuProps['items'] = [
    { key: 'work', label: '目标与任务', icon: <FlagOutlined /> },
    { key: 'scheduled', label: '定时任务', icon: <ClockCircleOutlined /> },
    { key: 'memory', label: '记忆中心', icon: <BookOutlined /> },
    { type: 'divider' },
    { key: 'import', label: '数据导入', icon: <ImportOutlined /> },
    { key: 'import-astra', label: '导入 Astra 历史', icon: <DownloadOutlined /> },
    { type: 'divider' },
    { key: 'capabilities', label: '能力中心', icon: <AppstoreOutlined /> },
    { key: 'collaboration', label: '协作中心', icon: <TeamOutlined /> },
    { key: 'usage', label: 'Token 用量', icon: <BarChartOutlined /> },
  ]
  const openNavigationItem = (key: string) => {
    if (key === 'work') onOpenWork()
    else if (key === 'scheduled') onOpenScheduled()
    else if (key === 'memory') onOpenMemory()
    else if (key === 'import') onOpenImport()
    else if (key === 'import-astra') onImport()
    else if (key === 'capabilities') onOpenCapabilities()
    else if (key === 'collaboration') onOpenCollaboration()
    else if (key === 'usage') onOpenUsage()
  }
  const renderWorkspaceHeader = (workspace: Workspace, collapsed: boolean) => {
    const active = workspace.id === activeWorkspace?.id
    const unavailable = workspace.available === false
    const running = snapshot.runningConversationIds.some((id) => snapshot.conversations.find((conversation) => conversation.id === id)?.workspaceId === workspace.id)
    const hasActiveConversations = snapshot.conversations.some((conversation) => conversation.workspaceId === workspace.id && !conversation.archivedAt)
    const menuItems: MenuProps['items'] = [
      { key: 'pin', label: workspace.pinned ? '取消置顶' : '置顶', icon: <PushpinOutlined /> },
      { key: 'rename', label: '重命名', icon: <EditOutlined /> },
      { key: 'appearance', label: '设置表情与外观', icon: <SmileOutlined /> },
      { key: 'open', label: '在 Finder 中显示', icon: <FolderOpenOutlined />, disabled: unavailable },
      { type: 'divider' },
      { key: 'archive', label: '归档工作区内会话', icon: <InboxOutlined />, disabled: running || !hasActiveConversations },
      { key: 'remove', label: '移除工作区', icon: <DeleteOutlined />, danger: true, disabled: running || snapshot.workspaces.length <= 1 },
    ]
    return (
      <Dropdown
        open={openWorkspaceMenuId === workspace.id}
        onOpenChange={(open) => setOpenWorkspaceMenuId(open ? workspace.id : null)}
        trigger={['contextMenu']}
        placement="bottomLeft"
        classNames={{ root: `workspace-menu-overlay workspace-menu-${workspace.id}` }}
        menu={{ items: menuItems, onClick: ({ key }) => {
          setOpenWorkspaceMenuId(null)
          onWorkspaceAction(workspace, key as WorkspaceAction)
        } }}
      >
        <div
          className={`workspace-group-header ${active ? 'active' : ''} ${openWorkspaceMenuId === workspace.id ? 'menu-open' : ''}`}
          data-workspace-id={workspace.id}
          onContextMenu={(event) => { event.preventDefault(); setOpenWorkspaceMenuId(workspace.id) }}
        >
          <Tooltip title={<span><strong>{workspace.name}</strong><br />{unavailable ? '目录不可用 · ' : ''}{workspace.path}</span>}>
            <Button
              type="text"
              icon={<WorkspaceIcon workspace={workspace} />}
              aria-label={`切换工作区 ${workspace.name}${unavailable ? '，目录不可用' : ''}`}
              aria-current={active ? 'page' : undefined}
              onClick={() => onWorkspace(workspace.id)}
              onKeyDown={(event) => {
                if (event.shiftKey && event.key === 'F10') {
                  event.preventDefault()
                  setOpenWorkspaceMenuId(workspace.id)
                }
              }}
              className="workspace-group-select"
            >
              <span className="workspace-group-name">{workspace.name}</span>
            </Button>
          </Tooltip>
          <span className="workspace-group-status">
            {workspace.pinned && <PushpinOutlined aria-label="已置顶" />}
            {unavailable && <WarningFilled aria-label="目录不可用" />}
          </span>
          <Button
            type="text"
            size="small"
            icon={<MoreOutlined />}
            aria-label={`工作区菜单 ${workspace.name}`}
            aria-haspopup="menu"
            aria-expanded={openWorkspaceMenuId === workspace.id}
            className="workspace-group-menu-button"
            onClick={() => setOpenWorkspaceMenuId(workspace.id)}
          />
          <Button
            type="text"
            size="small"
            icon={collapsed ? <RightOutlined /> : <DownOutlined />}
            aria-label={`${collapsed ? '展开' : '收起'}工作区 ${workspace.name}`}
            aria-expanded={!collapsed}
            className="workspace-group-toggle"
            onClick={() => toggleWorkspaceSet(setCollapsedWorkspaceIds, workspace.id)}
          />
        </div>
      </Dropdown>
    )
  }

  return (
    <aside className="sidebar">
      <div className="sidebar-brand">
        <div className="brand-mark" aria-hidden="true"><AstraMark size={22} /></div>
        <div className="sidebar-brand-copy">
          <strong>Astra</strong>
          <span>{activeWorkspace?.name || '选择工作区'}</span>
        </div>
        <Dropdown
          trigger={['click']}
          placement="bottomLeft"
          classNames={{ root: 'app-navigation-menu' }}
          menu={{ items: navigationItems, onClick: ({ key }) => openNavigationItem(key) }}
        >
          <Tooltip title="应用功能"><Button type="text" icon={<AppstoreOutlined />} aria-label="打开应用功能" className="sidebar-app-menu" /></Tooltip>
        </Dropdown>
        {onClose
          ? <Button type="text" icon={<CloseOutlined />} aria-label="关闭导航" onClick={onClose} className="mobile-close" />
          : <Tooltip title="收起对话面板"><Button type="text" icon={<MenuFoldOutlined />} aria-label="收起对话面板" onClick={onCollapse} className="sidebar-collapse" /></Tooltip>}
      </div>
      <div className="sidebar-actions">
        <Button type="primary" block icon={<PlusOutlined />} onClick={onNew} className="new-chat-button">新建会话</Button>
        <Input
          size="small"
          allowClear
          prefix={<SearchOutlined />}
          placeholder="搜索所有工作区会话"
          aria-label="搜索所有工作区会话"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          className="conversation-search"
        />
      </div>
      <div className="conversation-heading">
        <span>{archivedView ? '已归档' : query.trim() ? '搜索' : '项目'}</span>
        <div className="conversation-heading-actions">
          <span>{groupedView ? snapshot.workspaces.length : displayedIds.length}</span>
          {!archivedView && <Tooltip title="批量操作"><Button type="text" size="small" icon={<CheckSquareOutlined />} aria-label="批量操作" onClick={onToggleBatch} /></Tooltip>}
          <Tooltip title={archivedView ? '返回对话' : '查看已归档'}><Button type="text" size="small" icon={<InboxOutlined />} aria-label={archivedView ? '返回对话' : '查看已归档'} onClick={() => { if (batchMode) onToggleBatch(); setArchivedView((value) => !value); setOpenMenuId(null) }} /></Tooltip>
          {groupedView && <Tooltip title="添加或新建工作区"><Button type="text" size="small" icon={<PlusOutlined />} aria-label="添加或新建工作区" onClick={onAdd} /></Tooltip>}
        </div>
      </div>
      {batchMode && !archivedView && (
        <div className="batch-toolbar" aria-label="批量会话操作">
          <span>已选 {selectedIds.length} 项</span>
          <Button size="small" onClick={() => onSelectionChange([...new Set([...selectedIds, ...displayedIds])])}>全选</Button>
          <Button size="small" onClick={() => onSelectionChange([])}>清空</Button>
          <Button size="small" icon={<PushpinOutlined />} disabled={selectedIds.length === 0} onClick={() => onUpdateMetadata(selectedIds, { pinnedWorkspace: true })}>置顶</Button>
          <Button size="small" icon={<InboxOutlined />} disabled={selectedIds.length === 0} onClick={() => onArchive(selectedIds)}>归档</Button>
          <Button size="small" danger icon={<DeleteOutlined />} disabled={selectedIds.length === 0} onClick={() => onDelete(selectedIds)}>删除</Button>
          <Button size="small" type="primary" onClick={onToggleBatch}>完成</Button>
        </div>
      )}
      <nav className={`conversation-list ${groupedView ? 'workspace-group-list' : ''}`} aria-label={groupedView ? '工作区与会话' : '会话列表'}>
        {displayGroups.filter((group) => group.workspace || group.recent || group.items.length > 0).map((group) => (
          <section className={group.workspace ? `workspace-group ${group.collapsed ? 'is-collapsed' : ''}` : `conversation-group ${group.recent ? 'recent-conversation-group' : ''}`} key={group.key} aria-label={group.label}>
            {group.workspace ? renderWorkspaceHeader(group.workspace, Boolean(group.collapsed)) : group.recent ? (
              <h2 className="recent-conversation-heading">
                <span>{group.label}</span>
                <Button
                  type="text"
                  size="small"
                  icon={group.collapsed ? <RightOutlined /> : <DownOutlined />}
                  aria-label={`${group.collapsed ? '展开' : '收起'}最近会话`}
                  aria-expanded={!group.collapsed}
                  className="recent-conversation-toggle"
                  onClick={() => setRecentCollapsed((value) => !value)}
                />
              </h2>
            ) : <h2>{group.label}</h2>}
            {group.items.map((conversation) => {
              const isRunning = snapshot.runningConversationIds.includes(conversation.id)
              const rowClassName = `conversation-item ${snapshot.settings.activeConversationId === conversation.id ? 'active' : ''} ${isRunning ? 'is-running' : ''} ${selected.has(conversation.id) ? 'is-selected' : ''} ${conversation.unread ? 'is-unread' : ''}`
              const menuItems: MenuProps['items'] = [
                { key: 'rename', label: '重命名', icon: <EditOutlined /> },
                { key: 'batch', label: batchMode ? '退出批量操作' : '批量操作', icon: <CheckSquareOutlined /> },
                { key: 'pin-global', label: conversation.pinnedGlobal ? '取消全局置顶' : '全局置顶', icon: <PushpinOutlined /> },
                { key: 'pin-workspace', label: conversation.pinnedWorkspace ? '取消工作区置顶' : '工作区内置顶', icon: <PushpinOutlined /> },
                { key: 'group', label: '移动到分组', icon: <FolderOutlined /> },
                { key: 'unread', label: conversation.unread ? '标记为已读' : '标记为未读', icon: <MailOutlined /> },
                { key: 'side-task', label: '开始侧边任务', icon: <BranchesOutlined /> },
                { key: 'delegate', label: '向此会话派发任务', icon: <SendOutlined />, disabled: snapshot.settings.activeConversationId === conversation.id || Boolean(conversation.archivedAt) || Boolean(conversation.sideTask) },
                {
                  key: 'more',
                  label: '更多',
                  icon: <MoreOutlined />,
                  children: [
                    { key: 'copy-id', label: '复制会话 ID', icon: <CopyOutlined /> },
                    ...(conversation.unread ? [{ key: 'mark-read', label: '清除未读', icon: <MailOutlined /> }] : []),
                    ...(conversation.archivedAt ? [{ key: 'restore', label: '恢复归档', icon: <RollbackOutlined /> }] : []),
                  ],
                },
                { type: 'divider' },
                conversation.archivedAt
                  ? { key: 'restore-main', label: '恢复归档', icon: <RollbackOutlined /> }
                  : { key: 'archive', label: '归档', icon: <InboxOutlined />, disabled: isRunning },
                { key: 'delete', label: '永久删除', icon: <DeleteOutlined />, danger: true, disabled: isRunning },
              ]
              const content = (
                <>
                  {batchMode && <Checkbox checked={selected.has(conversation.id)} aria-label={`选择会话 ${conversation.title}`} onClick={(event) => event.stopPropagation()} onChange={() => toggleSelection(conversation.id)} />}
                  <button
                    type="button"
                    className="conversation-select"
                    onClick={() => batchMode ? toggleSelection(conversation.id) : onSelect(conversation.id)}
                    title={conversation.title}
                    aria-current={snapshot.settings.activeConversationId === conversation.id ? 'page' : undefined}
                  >
                    {conversation.scheduledTaskId ? <ClockCircleOutlined title="定时任务" /> : conversation.sideTask ? <BranchesOutlined /> : <MessageOutlined />}
                    <span className="conversation-title">{conversation.title}</span>
                    {(conversation.pinnedGlobal || conversation.pinnedWorkspace) && <PushpinOutlined className="conversation-pin" />}
                    {conversation.source === 'codex' && <small className="conversation-source">Codex</small>}
                    {conversation.source !== 'codex' && conversation.resumeUnavailable && <small className="conversation-source">只读</small>}
                  {query.trim() && conversation.workspaceId !== activeWorkspace?.id && (
                    <small className="conversation-source">{workspaceNames.get(conversation.workspaceId) || '其他工作区'}</small>
                  )}
                  </button>
                  {conversation.unread && <span className="conversation-unread-dot" aria-label="未读" />}
                  {isRunning && <LoadingOutlined className="conversation-running" spin title="运行中" aria-label="运行中" />}
                  {!batchMode && <Button type="text" size="small" icon={<MoreOutlined />} aria-label={`会话菜单 ${conversation.title}`} className="conversation-menu-button" onClick={(event) => { event.stopPropagation(); setOpenMenuId(conversation.id) }} />}
                  <time>{timeLabel(conversation.updatedAt)}</time>
                </>
              )
              if (batchMode) return <div key={conversation.id} className={rowClassName}>{content}</div>
              return (
                <Dropdown
                  key={conversation.id}
                  open={openMenuId === conversation.id}
                  onOpenChange={(open) => setOpenMenuId(open ? conversation.id : null)}
                  trigger={['contextMenu']}
                  classNames={{ root: 'conversation-menu-overlay' }}
                  menu={{ items: menuItems, onClick: ({ key }) => {
                    setOpenMenuId(null)
                    if (key === 'rename') onRename(conversation)
                    else if (key === 'batch') onToggleBatch()
                    else if (key === 'pin-global') onUpdateMetadata([conversation.id], { pinnedGlobal: !conversation.pinnedGlobal })
                    else if (key === 'pin-workspace') onUpdateMetadata([conversation.id], { pinnedWorkspace: !conversation.pinnedWorkspace })
                    else if (key === 'group') onMoveGroup(conversation)
                    else if (key === 'unread') onUpdateMetadata([conversation.id], { unread: !conversation.unread })
                    else if (key === 'mark-read') onUpdateMetadata([conversation.id], { unread: false })
                    else if (key === 'side-task') onSideTask(conversation.id)
                    else if (key === 'delegate') onDelegate(conversation)
                    else if (key === 'copy-id') onCopyId(conversation.id)
                    else if (key === 'archive') onArchive([conversation.id])
                    else if (key === 'restore' || key === 'restore-main') onUpdateMetadata([conversation.id], { archivedAt: null })
                    else if (key === 'delete') onDelete([conversation.id])
                  } }}
                >
                  <div className={rowClassName} onContextMenu={(event) => { event.preventDefault(); setOpenMenuId(conversation.id) }}>{content}</div>
                </Dropdown>
              )
            })}
            {group.workspace && !group.collapsed && group.totalItems === 0 && (
              <div className="workspace-conversation-empty">暂无会话</div>
            )}
            {group.workspace && !group.collapsed && !batchMode && (group.totalItems || 0) > WORKSPACE_CONVERSATION_PREVIEW_COUNT && (
              <button type="button" className="workspace-show-more" onClick={() => toggleWorkspaceSet(setExpandedWorkspaceIds, group.workspace!.id)}>
                {group.showAll ? '收起' : `展开显示 (${(group.totalItems || 0) - group.items.length})`}
              </button>
            )}
          </section>
        ))}
        {!groupedView && groups.every((group) => group.items.length === 0) && (
          <Empty
            className="conversation-empty"
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description={query.trim() ? '没有匹配的会话' : '没有已归档会话'}
          />
        )}
      </nav>
      <div className="sidebar-footer">
        <button type="button" className="account-row" onClick={onSettings}>
          <span className={`account-dot ${snapshot.auth.signedIn ? 'online' : ''}`} />
          <span>{snapshot.auth.signedIn ? 'Astra 已连接' : '需要登录'}</span>
          <SettingOutlined />
        </button>
        <div className="version-row">Astra CLI {snapshot.astraVersion || '检测中'}</div>
      </div>
    </aside>
  )
}

function QueuedMessageView({
  message,
  onEdit,
  onCopy,
  onCancel,
}: {
  message: ChatMessage
  onEdit: () => void
  onCopy: () => void
  onCancel: () => void
}) {
  return (
    <article className="queued-message" aria-label="排队插话">
      <div className="queued-message-meta">
        <span className="queued-message-label"><ArrowRightOutlined />插话</span>
        <div className="queued-message-actions">
          <Tooltip title="编辑插话"><Button type="text" size="small" icon={<EditOutlined />} aria-label="编辑插话" onClick={onEdit} /></Tooltip>
          <Tooltip title="复制插话"><Button type="text" size="small" icon={<CopyOutlined />} aria-label="复制插话" onClick={onCopy} /></Tooltip>
          <Tooltip title="取消插话"><Button type="text" size="small" icon={<CloseOutlined />} aria-label="取消插话" onClick={onCancel} /></Tooltip>
        </div>
      </div>
      {message.text && <div className="queued-message-text">{message.text}</div>}
      {Boolean(message.attachments?.length) && (
        <div className="queued-message-files">
          {(message.attachments || []).map((attachment) => <span key={attachment.id}><FileTextOutlined />{attachment.name}</span>)}
        </div>
      )}
    </article>
  )
}

function DataImportView({
  snapshot,
  detection,
  detecting,
  importing,
  importProgress,
  onBack,
  onDetect,
  onImportAstra,
  onImportCodex,
  onResetCodex,
  onOpenFolder,
}: {
  snapshot: DesktopSnapshot
  detection: CodexDetection | null
  detecting: boolean
  importing: boolean
  importProgress: CodexImportProgress | null
  onBack: () => void
  onDetect: (includeArchived?: boolean) => void
  onImportAstra: () => void
  onImportCodex: (options: CodexImportOptions) => void
  onResetCodex: () => void
  onOpenFolder: () => void
}) {
  const [includeArchived, setIncludeArchived] = useState(false)
  const [selectionOpen, setSelectionOpen] = useState(false)
  const [customSelection, setCustomSelection] = useState<CodexImportSelection | null>(null)
  const [progressNow, setProgressNow] = useState(Date.now())
  useEffect(() => {
    if (!importing) return
    setProgressNow(Date.now())
    const timer = window.setInterval(() => setProgressNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [importing])
  const codexItems = detection ? codexImportItems(detection, customSelection) : []
  const progressPercent = importProgress ? codexImportPercent(importProgress) : undefined
  const remainingMs = importProgress ? codexImportRemainingMs(importProgress, progressNow) : undefined
  const progressPhase = importProgress ? {
    preparing: '正在读取 Codex 数据',
    conversations: '正在导入对话',
    workspaces: '正在导入工作区',
    resources: '正在导入所选资源',
    saving: '正在保存导入结果',
    finalizing: '正在完成导入',
    completed: '导入完成',
  }[importProgress.phase] : ''
  const progressDetail = importProgress?.phase === 'conversations'
    ? `已处理 ${importProgress.phaseCurrent || 0} / ${importProgress.phaseTotal || 0} 条对话`
    : importProgress?.phase === 'workspaces'
      ? `已处理 ${importProgress.phaseCurrent || 0} / ${importProgress.phaseTotal || 0} 个工作区`
      : importProgress?.phase === 'resources'
        ? '正在写入选中的资源副本并激活可用配置'
        : importProgress?.phase === 'saving'
          ? '正在保存会话索引与导入摘要'
          : importProgress?.phase === 'finalizing'
            ? '正在写入工作区记忆并刷新导入结果'
            : importProgress?.phase === 'completed'
              ? '所有选中内容均已处理'
              : '正在统计需要导入的内容'
  const progressTiming = importProgress?.phase === 'completed'
    ? '处理完成'
    : remainingMs !== undefined
      ? `预计还需约 ${formatCodexImportRemaining(remainingMs)}`
      : importProgress?.phase === 'saving' || importProgress?.phase === 'finalizing'
        ? '即将完成'
        : '正在估算剩余时间'
  return (
    <div className="import-view">
      <header className="main-header import-header">
        <div className="header-title">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} />
          <div><h1>数据导入</h1><div className="header-subtitle">从其他应用导入新增内容</div></div>
        </div>
        <Button icon={<ReloadOutlined />} loading={detecting} onClick={() => onDetect(includeArchived)}>重新检测</Button>
      </header>
      <div className="import-scroll">
        <div className="import-intro">
          <h2>把已有工作带到 Astra Desktop</h2>
          <p>手动导入已有对话和所选资源，导入期间只读来源数据。</p>
        </div>
        <section className="import-section">
          <div className="import-section-heading"><h3>从应用导入</h3><span>手动快照 · 可重复导入新增内容</span></div>
          <div className="import-source-list">
            <div className="import-source-card">
              <div className="import-source-main">
                <div className="source-logo astra-logo"><AstraMark size={25} /></div>
                <div className="source-copy"><strong>Astra CLI</strong><span>本地 JSONL 会话历史</span></div>
                <span className="source-selection">按会话选择</span>
                <Button type="primary" onClick={onImportAstra}>选择并导入</Button>
              </div>
              <div className="source-detail"><CheckCircleFilled /><span>会话消息、工具调用与 Token 用量</span></div>
            </div>
            <div className="import-source-card codex-source-card">
              <div className="import-source-main">
                <div className="source-logo codex-logo"><CodeOutlined /></div>
                <div className="source-copy">
                  <strong>Codex</strong>
                  <span>{detection?.available === false ? '未检测到本地 Codex 数据' : '轻量导入 · 普通项目沿用原目录，续聊时的文件修改写入该目录。'}</span>
                </div>
                <span className="source-selection">{detection ? codexSelectionLabel(detection, customSelection) : '全部内容'}</span>
                <Button disabled={!detection?.available || importing} onClick={() => setSelectionOpen(true)}>{customSelection ? '修改选择' : '选择内容'}</Button>
                <Button type="primary" loading={importing} disabled={!detection?.available} onClick={() => onImportCodex({ includeArchived, ...customSelection })}>导入数据</Button>
              </div>
              {importing && importProgress && (
                <div className="codex-import-progress" aria-live="polite" aria-busy={importProgress.phase !== 'completed'}>
                  <div className="codex-import-progress-heading"><strong>{progressPhase}</strong><span>{progressTiming}</span></div>
                  {progressPercent === undefined ? (
                    <div className="codex-import-progress-wait"><LoadingOutlined spin /><span>正在确定导入数量</span></div>
                  ) : <Progress percent={progressPercent} status="active" size="small" />}
                  <div className="codex-import-progress-detail">{progressDetail}</div>
                </div>
              )}
              <div className="codex-import-grid">
                {codexItems.map(([label, detail]) => (
                  <div className="codex-import-item" key={label}><CheckCircleFilled /><span><strong>{label}</strong><small>{detail}</small></span></div>
                ))}
              </div>
              <div className="source-detail"><Checkbox checked={includeArchived} onChange={(event) => { setIncludeArchived(event.target.checked); onDetect(event.target.checked) }}>同时导入 Codex 已归档会话</Checkbox><span>默认仅导入活跃会话；勾选后本次导入包含归档副本，不会改变 Codex 的归档状态。</span></div>
              <div className="source-detail codex-workspace-mode">
                <span>Git worktree 会另建独立工作区，保留跟踪文件和未忽略的成果。</span>
                {customSelection && <Button type="text" onClick={() => setCustomSelection(null)}>恢复全部</Button>}
              </div>
              <div className="source-detail"><Button type="text" danger disabled={importing} icon={<DeleteOutlined />} onClick={onResetCodex}>清除已导入的 Codex 数据</Button></div>
              <div className="source-detail"><CheckCircleFilled /><span>对话历史保存在 Astra。工作目录不可用时，仍可查看已导入的历史。</span></div>
              {detection && detection.metadataOnlyConversations > 0 && (
                <div className="source-detail warning"><span>源数据中有 {detection.metadataOnlyConversations} 条记录仅有 Codex 元数据；保留工作区内的此类记录只导入标题与摘要。</span></div>
              )}
              {detection && detection.unavailableWorkspaces > 0 && (
                <div className="source-detail warning"><span>检测到 {detection.unavailableWorkspaces} 个历史工作区目录已不存在。</span></div>
              )}
            </div>
          </div>
        </section>
        <section className="import-section">
          <div className="import-section-heading"><h3>从 SSH 实例导入</h3><span>当前版本暂未支持</span></div>
          <div className="ssh-empty"><strong>尚未添加 SSH 实例</strong><span>后续可在设置 → 连接中添加 SSH 实例并检测。</span></div>
        </section>
        <div className="import-safety"><CheckCircleFilled /><span>全局 Skill 可导入 Astra，专用 worktree 可同时导入工作区 Skill。MCP 凭据需手动补充，Codex 插件和定时任务作为记录保留。</span></div>
        {snapshot.codexImport && (
          <div className="import-last-summary">
            <span>上次导入：{new Date(snapshot.codexImport.importedAt).toLocaleString('zh-CN')}{snapshot.codexImport.resources ? ` · 已激活 ${snapshot.codexImport.resources.skills.activated} 个 Skill、${snapshot.codexImport.resources.mcpServers.activated} 个 MCP` : ''}</span>
            <Button type="link" onClick={onOpenFolder}>打开快照目录</Button>
          </div>
        )}
      </div>
      {detection && (
        <CodexImportSelectionModal
          open={selectionOpen}
          detection={detection}
          initialSelection={customSelection}
          onCancel={() => setSelectionOpen(false)}
          onConfirm={(selection) => {
            setCustomSelection(selection)
            setSelectionOpen(false)
          }}
        />
      )}
    </div>
  )
}

interface WorkspaceAppProps {
  resolvedMode: ResolvedThemeMode
  onAppearanceChange: (value: AppearancePreferences) => void
}

function WorkspaceApp({ resolvedMode, onAppearanceChange }: WorkspaceAppProps) {
  const { message, modal } = AntApp.useApp()
  const [snapshot, setSnapshot] = useState<DesktopSnapshot | null>(null)
  const [drafts, setDrafts] = useState<Record<string, { text: string; files: FileAttachmentInput[] }>>({})
  const [submitting, setSubmitting] = useState<Record<string, true>>({})
  const workspaceId = snapshot?.settings.activeWorkspaceId
  const conversationId = snapshot?.settings.activeConversationId ?? null
  const composerKey = JSON.stringify([workspaceId, conversationId])
  const { text: draft, files: pendingFiles } = drafts[composerKey] ?? { text: '', files: [] }
  const sending = Boolean(submitting[composerKey])
  const setDraft = useCallback((value: string | ((current: string) => string)) => {
    setDrafts((current) => {
      const composer = current[composerKey] ?? { text: '', files: [] }
      return { ...current, [composerKey]: { ...composer, text: typeof value === 'function' ? value(composer.text) : value } }
    })
  }, [composerKey])
  const setPendingFiles = useCallback((value: FileAttachmentInput[] | ((current: FileAttachmentInput[]) => FileAttachmentInput[])) => {
    setDrafts((current) => {
      const composer = current[composerKey] ?? { text: '', files: [] }
      return { ...current, [composerKey]: { ...composer, files: typeof value === 'function' ? value(composer.files) : value } }
    })
  }, [composerKey])
  const [error, setError] = useState('')
  const [settingsOpen, setSettingsOpen] = useState(false)
  const [workspaceCreatorOpen, setWorkspaceCreatorOpen] = useState(false)
  const [workspaceName, setWorkspaceName] = useState('')
  const [creatingWorkspace, setCreatingWorkspace] = useState(false)
  const [workspaceRenameTarget, setWorkspaceRenameTarget] = useState<Workspace | null>(null)
  const [workspaceRenameValue, setWorkspaceRenameValue] = useState('')
  const [workspaceAppearanceTarget, setWorkspaceAppearanceTarget] = useState<Workspace | null>(null)
  const [workspaceMetadataBusy, setWorkspaceMetadataBusy] = useState(false)
  const [externalCapabilities, setExternalCapabilities] = useState<ExternalCapabilities | null>(null)
  const [fileAccessBusy, setFileAccessBusy] = useState(false)
  const [voicePermissionOpen, setVoicePermissionOpen] = useState(false)
  const [externalLoading, setExternalLoading] = useState(false)
  const [wechatToken, setWechatToken] = useState('')
  const [configuringWechat, setConfiguringWechat] = useState(false)
  const [mcpBusy, setMcpBusy] = useState('')
  const [mcpTestResult, setMcpTestResult] = useState<McpTestResult | null>(null)
  const [navigationOpen, setNavigationOpen] = useState(false)
  const [conversationPanelOpen, setConversationPanelOpen] = useState(true)
  const [batchMode, setBatchMode] = useState(false)
  const [selectedIds, setSelectedIds] = useState<string[]>([])
  const [renameTarget, setRenameTarget] = useState<Conversation | null>(null)
  const [renameValue, setRenameValue] = useState('')
  const [groupTarget, setGroupTarget] = useState<Conversation | null>(null)
  const [groupValue, setGroupValue] = useState('')
  const [metadataBusy, setMetadataBusy] = useState(false)
  const [queuedEditTarget, setQueuedEditTarget] = useState<ChatMessage | null>(null)
  const [queuedEditConversationId, setQueuedEditConversationId] = useState('')
  const [queuedEditValue, setQueuedEditValue] = useState('')
  const [messageEditTarget, setMessageEditTarget] = useState<ChatMessage | null>(null)
  const [messageEditValue, setMessageEditValue] = useState('')
  const [messageActionBusy, setMessageActionBusy] = useState(false)
  const [checkpointBusy, setCheckpointBusy] = useState(false)
  const [paletteOpen, setPaletteOpen] = useState(false)
  const [paletteQuery, setPaletteQuery] = useState('')
  const [paletteSearch, setPaletteSearch] = useState<Awaited<ReturnType<typeof window.astraDesktop.searchConversations>>>([])
  const [paletteActiveIndex, setPaletteActiveIndex] = useState(0)
  const [slashIndex, setSlashIndex] = useState(0)
  // The browser owns a native child view, so its visibility is coordinated with the React panel.
  const [browserOpen, setBrowserOpen] = useState(false)
  const [documentPreview, setDocumentPreview] = useState<DocumentPreview | null>(null)
  const [documentLoading, setDocumentLoading] = useState(false)
  const [documentError, setDocumentError] = useState('')
  const [view, setView] = useState<'chat' | 'imports' | 'capabilities' | 'collaboration' | 'usage' | 'memory' | 'work' | 'scheduled'>('chat')
  const [referenceOpen, setReferenceOpen] = useState(false)
  const [astraImportOpen, setAstraImportOpen] = useState(false)
  const [dispatchTarget, setDispatchTarget] = useState<Conversation | null>(null)
  const [detection, setDetection] = useState<CodexDetection | null>(null)
  const [detecting, setDetecting] = useState(false)
  const [codexImporting, setCodexImporting] = useState(false)
  const [codexImportProgress, setCodexImportProgress] = useState<CodexImportProgress | null>(null)
  const [contextOpen, setContextOpen] = useState(false)
  const [compacting, setCompacting] = useState(false)
  const [approvalBusy, setApprovalBusy] = useState(false)
  const [showJumpToLatest, setShowJumpToLatest] = useState(false)
  const [notificationTarget, setNotificationTarget] = useState<NotificationTarget | null>(null)
  const [automation, setAutomation] = useState<AutomationState>({ mode: 'idle', activeApp: '', lastAction: '', error: '' })
  const [automationBusy, setAutomationBusy] = useState(false)
  const scrollRef = useRef<HTMLDivElement>(null)
  const followLatestRef = useRef(true)
  const documentRequestRef = useRef(0)
  const inputRef = useRef<ComponentRef<typeof Input.TextArea>>(null)
  const fileInputRef = useRef<HTMLInputElement>(null)

  const refresh = useCallback(async () => {
    try {
      await window.astraDesktop.refreshSnapshot()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    }
  }, [])

  useEffect(() => {
    const unsubscribe = window.astraDesktop.onSnapshot((next) => setSnapshot((current) => acceptSnapshot(current, next)))
    const unsubscribeEvents = window.astraDesktop.onEvent((event) => {
      if (event.messageDelta) setSnapshot((current) => applyMessageDelta(current, event))
    })
    void refresh()
    return () => {
      unsubscribe()
      unsubscribeEvents()
    }
  }, [refresh])

  useEffect(() => window.astraDesktop.onCodexImportProgress(setCodexImportProgress), [])

  useEffect(() => window.astraDesktop.onNotificationNavigate((target) => {
    setView(target.scheduledTaskId ? 'scheduled' : 'chat')
    setNavigationOpen(false)
    setBrowserOpen(false)
    setDocumentPreview(null)
    setNotificationTarget(target)
  }), [])

  useEffect(() => {
    if (!snapshot) return
    onAppearanceChange(normalizeAppearance(snapshot.settings))
  }, [onAppearanceChange, snapshot?.settings.themePreset, snapshot?.settings.themeMode])

  const conversation = snapshot?.conversations.find((item) => item.id === snapshot.settings.activeConversationId) || null
  const codexHistoryOnly = conversation?.source === 'codex' && conversation.resumeUnavailable
  const conversationReadOnly = codexHistoryOnly || Boolean(conversation?.snapshotReadError)
  const missingCheckpoint = conversation?.checkpoints?.find((checkpoint) => (
    checkpoint.unavailableReason && !conversation.messages.some((item) => item.id === checkpoint.messageId)
  ))
  const queuedMessages = conversation?.messages.filter((message) => message.role === 'user' && message.status === 'queued') || []
  const running = snapshot?.runningConversationIds.includes(conversation?.id || '') || false
  const authWaiting = snapshot?.auth.loginState === 'waiting'
  const authFailed = snapshot?.auth.loginState === 'error'
  const loginLabel = authWaiting ? '等待授权' : authFailed ? '重新登录' : '登录并连接'
  const approval = snapshot?.approvals.find((item) => item.conversationId === conversation?.id) || null
  const scheduledApproval = snapshot?.approvals.find((item) => item.scheduledRunId && (view !== 'chat' || item.conversationId !== conversation?.id)) || null
  const activeWorkspace = snapshot?.workspaces.find((item) => item.id === snapshot?.settings.activeWorkspaceId)
  const activeModel = snapshot?.models.find((item) => item.name === snapshot.settings.model)
  const conversationContext = conversation?.context
  const contextPressurePercent = contextPressure(
    conversationContext?.tokenPressure
      ?? (conversationContext?.usedTokens !== undefined && conversationContext?.effectiveInputLimit
        ? conversationContext.usedTokens / conversationContext.effectiveInputLimit * 100
        : undefined),
  )
  const conversations = snapshot?.conversations || []
  const existingGroups = useMemo(() => [...new Set(conversations.map((conversation) => conversation.groupName).filter((name): name is string => Boolean(name)))].sort((a, b) => a.localeCompare(b, 'zh-CN')), [conversations])
  const slashOptions = useMemo(() => {
    if (!draft.startsWith('/')) return []
    const search = draft.slice(1).trim().toLocaleLowerCase()
    return promptTemplates.filter((template) => !search || (
      template.command.slice(1).toLocaleLowerCase().includes(search)
      || template.label.toLocaleLowerCase().includes(search)
      || template.prompt.toLocaleLowerCase().includes(search)
    ))
  }, [draft])

  useEffect(() => {
    setSlashIndex((current) => Math.max(0, Math.min(slashOptions.length - 1, current)))
  }, [slashOptions.length])

  useEffect(() => {
    setSelectedIds((current) => current.filter((id) => conversations.some((conversation) => conversation.id === id)))
  }, [conversations])

  const handleChatScroll = useCallback(() => {
    const element = scrollRef.current
    if (!element) return
    const atLatest = element.scrollHeight - element.scrollTop - element.clientHeight <= 72
    followLatestRef.current = atLatest
    setShowJumpToLatest(!atLatest && element.scrollHeight > element.clientHeight)
  }, [])

  const handleChatWheel = useCallback((event: WheelEvent<HTMLDivElement>) => {
    const element = scrollRef.current
    if (event.deltaY < 0 && element && element.scrollHeight > element.clientHeight) {
      followLatestRef.current = false
      setShowJumpToLatest(true)
    }
  }, [])

  const handleChatTouchMove = useCallback((_event: TouchEvent<HTMLDivElement>) => {
    followLatestRef.current = false
  }, [])

  useEffect(() => {
    followLatestRef.current = true
    setShowJumpToLatest(false)
    const element = scrollRef.current
    if (element) element.scrollTo({ top: element.scrollHeight, behavior: 'auto' })
  }, [conversation?.id])

  useEffect(() => {
    const element = scrollRef.current
    if (element && followLatestRef.current) {
      element.scrollTo({ top: element.scrollHeight, behavior: running ? 'auto' : 'smooth' })
    }
  }, [conversation?.messages, conversation?.messages.length, conversation?.updatedAt, running, approval])

  useEffect(() => {
    if (!notificationTarget || notificationTarget.conversationId !== conversation?.id) return
    const frame = requestAnimationFrame(() => {
      const element = notificationTarget.approvalId
        ? document.getElementById(`approval-${notificationTarget.approvalId}`)
        : notificationTarget.messageId
          ? document.getElementById(`message-${notificationTarget.messageId}`)
          : null
      if (!element) return
      followLatestRef.current = false
      setShowJumpToLatest(true)
      element.scrollIntoView({ behavior: 'smooth', block: 'center' })
      element.classList.add('notification-focus')
      window.setTimeout(() => element.classList.remove('notification-focus'), 1800)
      setNotificationTarget(null)
    })
    return () => cancelAnimationFrame(frame)
  }, [notificationTarget, conversation?.id, conversation?.messages.length, approval?.id])

  const jumpToLatest = useCallback(() => {
    followLatestRef.current = true
    setShowJumpToLatest(false)
    scrollRef.current?.scrollTo({ top: scrollRef.current.scrollHeight, behavior: 'smooth' })
  }, [])

  const execute = useCallback(async (action: () => Promise<unknown>, success?: string) => {
    setError('')
    try {
      await action()
      if (success) message.success(success)
    } catch (cause) {
      const text = cause instanceof Error ? cause.message : String(cause)
      setError(text)
      message.error(text)
    }
  }, [message])

  const closeDocument = useCallback(() => {
    documentRequestRef.current += 1
    setDocumentPreview(null)
    setDocumentLoading(false)
    setDocumentError('')
  }, [])

  const controlAutomation = useCallback(async (action: () => Promise<AutomationState>) => {
    setAutomationBusy(true)
    try {
      setAutomation(await action())
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setAutomationBusy(false)
    }
  }, [])

  useEffect(() => {
    const unsubscribeState = window.astraDesktop.onAutomationState(setAutomation)
    void window.astraDesktop.getAutomationState().then(setAutomation).catch((cause: unknown) => {
      setError(cause instanceof Error ? cause.message : String(cause))
    })
    return () => {
      unsubscribeState()
    }
  }, [closeDocument])

  const openLink = useCallback((href: string, baseDirectory = '') => {
    if (isExternalLink(href)) {
      void execute(() => window.astraDesktop.openExternal(href))
      return
    }
    const filePath = resolveDocumentPath(href, baseDirectory)
    if (!filePath) {
      message.error('无法识别这个链接。')
      return
    }
    const requestId = ++documentRequestRef.current
    setBrowserOpen(false)
    setDocumentPreview(null)
    setDocumentError('')
    setDocumentLoading(true)
    void window.astraDesktop.readDocument(filePath).then((document) => {
      if (documentRequestRef.current !== requestId) return
      setDocumentPreview(document)
      setDocumentLoading(false)
    }).catch((cause: unknown) => {
      if (documentRequestRef.current !== requestId) return
      setDocumentError(cause instanceof Error ? cause.message : String(cause))
      setDocumentLoading(false)
    })
  }, [execute, message])

  const handleLinkAction = useCallback((action: LinkAction, { href, filePath }: LinkActionContext) => {
    if (action === 'open-external') {
      void execute(() => window.astraDesktop.openExternal(href))
      return
    }
    if (action === 'open-embedded') {
      closeDocument()
      setBrowserOpen(true)
      void execute(() => window.astraDesktop.browser.navigate(href))
      return
    }
    if (action === 'copy-link') {
      void execute(() => window.astraDesktop.writeClipboard(href), '链接地址已复制')
      return
    }
    const documentPath = filePath || href
    if (!filePath && action !== 'copy-path') {
      message.error('无法识别这个文档路径。')
      return
    }
    if (action === 'open-file') void execute(() => window.astraDesktop.openDocument(documentPath, 'default'))
    else if (action === 'preview-app') void execute(() => window.astraDesktop.openDocument(documentPath, 'preview'))
    else if (action === 'choose-application') void execute(() => window.astraDesktop.openDocument(documentPath, 'choose'))
    else if (action === 'save-as') {
      void execute(async () => {
        const saved = await window.astraDesktop.saveDocumentAs(documentPath)
        if (saved) message.success(`已保存到 ${saved}`)
      })
    } else if (action === 'copy-path') void execute(() => window.astraDesktop.writeClipboard(documentPath), '路径已复制')
    else if (action === 'copy-content') {
      void execute(async () => {
        const content = await window.astraDesktop.readDocumentContent(documentPath)
        await window.astraDesktop.writeClipboard(content)
        message.success('文件内容已复制')
      })
    } else if (action === 'reveal') void execute(() => window.astraDesktop.revealDocument(documentPath))
  }, [closeDocument, execute, message])

  const updateMetadata = useCallback((ids: string[], patch: ConversationMetadataPatch) => {
    void execute(() => window.astraDesktop.updateConversationMetadata(ids, patch))
  }, [execute])

  const toggleBatch = useCallback(() => {
    setBatchMode((current) => !current)
    setSelectedIds([])
  }, [])

  const archiveConversations = useCallback((ids: string[]) => {
    setBatchMode(false)
    setSelectedIds([])
    void execute(() => window.astraDesktop.updateConversationMetadata(ids, { archivedAt: new Date().toISOString() }), `已归档 ${ids.length} 个会话`)
  }, [execute])

  const deleteConversations = useCallback((ids: string[]) => {
    modal.confirm({
      title: `永久删除 ${ids.length} 个会话？`,
      content: '只删除 Astra Desktop 内的记录、快照和未共享附件，并阻止再次导入；不会修改 Codex 或 Astra 来源数据。',
      okText: '永久删除',
      cancelText: '取消',
      okButtonProps: { danger: true },
      onOk: () => {
        setBatchMode(false)
        setSelectedIds([])
        return execute(() => window.astraDesktop.deleteConversations(ids), `已永久删除 ${ids.length} 个会话`)
      },
    })
  }, [execute, modal])

  const startSideTask = useCallback((id: string) => {
    void execute(async () => {
      const conversation = await window.astraDesktop.startSideTask(id)
      await window.astraDesktop.selectConversation(conversation.id)
      message.success('已创建并切换至侧边任务')
    })
  }, [execute, message])

  const exportConversation = useCallback((format: 'markdown' | 'json') => {
    if (!conversation) {
      message.warning('请先选择要导出的会话。')
      return
    }
    const id = conversation.id
    void execute(async () => {
      const saved = await window.astraDesktop.exportConversation(id, format)
      if (saved) message.success(`已导出到 ${saved}`)
    })
  }, [conversation, execute, message])

  const branchFromMessage = useCallback((target: ChatMessage) => {
    if (!conversation || messageActionBusy) return
    const conversationId = conversation.id
    setMessageActionBusy(true)
    void execute(() => window.astraDesktop.branchFromMessage(conversationId, target.id), '已创建会话分支')
      .finally(() => setMessageActionBusy(false))
  }, [conversation, execute, messageActionBusy, message])

  const saveManualCheckpoint = useCallback(() => {
    if (!conversation || running || checkpointBusy) return
    const conversationId = conversation.id
    setCheckpointBusy(true)
    void execute(() => window.astraDesktop.createTaskCheckpoint(conversationId), '检查点已保存')
      .finally(() => setCheckpointBusy(false))
  }, [checkpointBusy, conversation, execute, running])

  const resumeCheckpoint = useCallback((checkpoint: TaskCheckpoint) => {
    if (!conversation || running || checkpointBusy) return
    const conversationId = conversation.id
    setCheckpointBusy(true)
    void execute(async () => {
      const target = await window.astraDesktop.resumeTaskCheckpoint(conversationId, checkpoint.id)
      if (target.id !== conversationId) await window.astraDesktop.selectConversation(target.id)
    }, '已从检查点继续')
      .finally(() => setCheckpointBusy(false))
  }, [checkpointBusy, conversation, execute, running])

  const branchCheckpoint = useCallback((checkpoint: TaskCheckpoint) => {
    if (!conversation || running || checkpointBusy) return
    const conversationId = conversation.id
    setCheckpointBusy(true)
    void execute(async () => {
      const target = await window.astraDesktop.branchFromTaskCheckpoint(conversationId, checkpoint.id)
      await window.astraDesktop.selectConversation(target.id)
    }, '已从检查点创建分支')
      .finally(() => setCheckpointBusy(false))
  }, [checkpointBusy, conversation, execute, running])

  const regenerateMessage = useCallback((target: ChatMessage) => {
    if (!conversation || messageActionBusy) return
    const conversationId = conversation.id
    setMessageActionBusy(true)
    void execute(() => window.astraDesktop.regenerateMessage(conversationId, target.id), '正在重新生成回答')
      .finally(() => setMessageActionBusy(false))
  }, [conversation, execute, messageActionBusy, message])

  const openMessageEdit = useCallback((target: ChatMessage) => {
    setMessageEditTarget(target)
    setMessageEditValue(target.text)
  }, [])

  const submitMessageEdit = useCallback(() => {
    if (!messageEditTarget || (!messageEditValue.trim() && !messageEditTarget.attachments?.length) || messageActionBusy) return
    const conversationId = conversation?.id
    const messageId = messageEditTarget.id
    if (!conversationId) {
      message.warning('原会话不存在。')
      return
    }
    const text = messageEditValue.trim()
    setMessageActionBusy(true)
    void execute(() => window.astraDesktop.resendMessage(conversationId, messageId, text), '已重发消息')
      .finally(() => {
        setMessageActionBusy(false)
        setMessageEditTarget(null)
      })
  }, [conversation?.id, execute, message, messageActionBusy, messageEditTarget, messageEditValue])

  const applyPromptTemplate = useCallback((template: PromptTemplate) => {
    setDraft(template.prompt)
    setSlashIndex(0)
    inputRef.current?.focus()
  }, [setDraft])

  const selectConversationById = useCallback((id: string) => {
    setView('chat')
    setNavigationOpen(false)
    void execute(() => window.astraDesktop.selectConversation(id))
  }, [execute])

  const copyConversationId = useCallback((id: string) => {
    void execute(() => navigator.clipboard.writeText(id), '会话 ID 已复制')
  }, [execute])

  const openQueuedEdit = useCallback((conversationId: string, message: ChatMessage) => {
    setQueuedEditConversationId(conversationId)
    setQueuedEditTarget(message)
    setQueuedEditValue(message.text)
  }, [])

  const submitQueuedEdit = useCallback(() => {
    if (!queuedEditTarget || (!queuedEditValue.trim() && !queuedEditTarget.attachments?.length) || metadataBusy) return
    const conversationId = queuedEditConversationId
    const messageId = queuedEditTarget.id
    const text = queuedEditValue.trim()
    setMetadataBusy(true)
    void execute(() => window.astraDesktop.updateQueuedMessage(conversationId, messageId, text), '插话已更新').finally(() => {
      setMetadataBusy(false)
      setQueuedEditTarget(null)
    })
  }, [execute, metadataBusy, queuedEditConversationId, queuedEditTarget, queuedEditValue])

  const cancelQueuedMessage = useCallback((conversationId: string, messageId: string) => {
    void execute(() => window.astraDesktop.cancelQueuedMessage(conversationId, messageId), '已取消插话')
  }, [execute])

  const flushQueuedMessages = useCallback((conversationId: string) => {
    void execute(() => window.astraDesktop.flushQueuedMessages(conversationId), '开始发送排队插话')
  }, [execute])

  const openRename = useCallback((conversation: Conversation) => {
    setRenameTarget(conversation)
    setRenameValue(conversation.title)
  }, [])

  const submitRename = useCallback(() => {
    if (!renameTarget || !renameValue.trim() || metadataBusy) return
    const id = renameTarget.id
    const title = renameValue.trim()
    setMetadataBusy(true)
    void execute(() => window.astraDesktop.updateConversationMetadata([id], { title }), '会话已重命名').finally(() => {
      setMetadataBusy(false)
      setRenameTarget(null)
    })
  }, [execute, metadataBusy, renameTarget, renameValue])

  const openMoveGroup = useCallback((conversation: Conversation) => {
    setGroupTarget(conversation)
    setGroupValue(conversation.groupName || '')
  }, [])

  const submitGroup = useCallback(() => {
    if (!groupTarget || metadataBusy) return
    const id = groupTarget.id
    const groupName = groupValue.trim()
    setMetadataBusy(true)
    void execute(() => window.astraDesktop.updateConversationMetadata([id], { groupName }), groupName ? `已移动到 ${groupName}` : '已取消分组').finally(() => {
      setMetadataBusy(false)
      setGroupTarget(null)
    })
  }, [execute, groupTarget, groupValue, metadataBusy])

  const detectCodex = useCallback(async (includeArchived = false) => {
    setDetecting(true)
    setError('')
    try {
      setDetection(await window.astraDesktop.detectCodex({ includeArchived }))
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setDetecting(false)
    }
  }, [])

  const openImportView = useCallback(() => {
    setNavigationOpen(false)
    setView('imports')
    void detectCodex()
  }, [detectCodex])

  const openUsageView = useCallback(() => {
    setNavigationOpen(false)
    setView('usage')
  }, [])

  const openCollaborationView = useCallback(() => {
    setNavigationOpen(false)
    setView('collaboration')
  }, [])

  const openMemoryView = useCallback(() => {
    setNavigationOpen(false)
    setView('memory')
  }, [])

  const openWorkView = useCallback(() => {
    setNavigationOpen(false)
    setView('work')
  }, [])

  const openScheduledView = useCallback(() => {
    setNavigationOpen(false)
    setView('scheduled')
  }, [])

  const openCapabilityView = useCallback(() => {
    setNavigationOpen(false)
    setView('capabilities')
  }, [])

  const refreshExternalCapabilities = useCallback(async () => {
    setExternalLoading(true)
    try {
      setExternalCapabilities(await window.astraDesktop.getExternalCapabilities())
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setExternalLoading(false)
    }
  }, [])

  useEffect(() => {
    if (snapshot) void refreshExternalCapabilities()
  }, [snapshot?.settings.activeWorkspaceId, refreshExternalCapabilities])

  useEffect(() => {
    if (settingsOpen) void refreshExternalCapabilities()
  }, [settingsOpen, refreshExternalCapabilities])

  const newConversation = useCallback(() => {
    setNavigationOpen(false)
    setBatchMode(false)
    setSelectedIds([])
    setView('chat')
    void execute(() => window.astraDesktop.newConversation())
  }, [execute])

  useEffect(() => {
    const handler = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'n') {
        event.preventDefault()
        newConversation()
      }
      if ((event.metaKey || event.ctrlKey) && event.key === ',') {
        event.preventDefault()
        setSettingsOpen(true)
      }
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault()
        setPaletteOpen(true)
        setPaletteQuery('')
        setPaletteActiveIndex(0)
      }
    }
    window.addEventListener('keydown', handler)
    return () => window.removeEventListener('keydown', handler)
  }, [newConversation])

  useEffect(() => {
    const query = paletteQuery.trim()
    if (!query) {
      setPaletteSearch([])
      return
    }
    let cancelled = false
    const timer = window.setTimeout(() => {
      void window.astraDesktop.searchConversations(query, true).then((results) => {
        if (!cancelled) setPaletteSearch(results)
      }).catch(() => {
        if (!cancelled) setPaletteSearch([])
      })
    }, 150)
    return () => {
      cancelled = true
      window.clearTimeout(timer)
    }
  }, [paletteQuery])

  const paletteItems = useMemo<PaletteItem[]>(() => {
    const query = paletteQuery.trim().toLocaleLowerCase()
    const commands: PaletteItem[] = [
      {
        id: 'new-conversation',
        section: '命令',
        icon: <PlusOutlined />,
        label: '新建会话',
        detail: '当前工作区',
        run: newConversation,
      },
      {
        id: 'work',
        section: '命令',
        icon: <FlagOutlined />,
        label: '打开目标与任务',
        detail: '持久目标、Task Graph 与产物',
        run: openWorkView,
      },
      {
        id: 'scheduled',
        section: '命令',
        icon: <ClockCircleOutlined />,
        label: '打开定时任务',
        detail: '每日检查、报告与运行记录',
        run: openScheduledView,
      },
      {
        id: 'usage',
        section: '命令',
        icon: <BarChartOutlined />,
        label: '打开 Token 用量',
        detail: '本地会话统计',
        run: openUsageView,
      },
      {
        id: 'collaboration',
        section: '命令',
        icon: <TeamOutlined />,
        label: '打开协作中心',
        detail: '任务队列与结果',
        run: openCollaborationView,
      },
      {
        id: 'imports',
        section: '命令',
        icon: <ImportOutlined />,
        label: '打开数据导入',
        detail: 'Astra CLI 与 Codex 快照',
        run: openImportView,
      },
      {
        id: 'settings',
        section: '命令',
        icon: <SettingOutlined />,
        label: '打开设置',
        detail: '连接、模型与权限',
        run: () => setSettingsOpen(true),
      },
      ...(conversation ? [
        {
          id: 'export-markdown',
          section: '命令',
          icon: <ExportOutlined />,
          label: '导出为 Markdown',
          detail: conversation.title,
          run: () => exportConversation('markdown'),
        },
        {
          id: 'export-json',
          section: '命令',
          icon: <CodeOutlined />,
          label: '导出为 JSON',
          detail: conversation.title,
          run: () => exportConversation('json'),
        },
      ] as PaletteItem[] : []),
      ...promptTemplates.map((template) => ({
        id: `template:${template.command}`,
        section: '提示词',
        icon: <FileTextOutlined />,
        label: `${template.command} ${template.label}`,
        detail: template.prompt,
        run: () => applyPromptTemplate(template),
      })),
    ]
    const matchText = (value: string) => !query || value.toLocaleLowerCase().includes(query)
    const commandMatches = commands.filter((item) => matchText(`${item.label} ${item.detail}`))
    const workspaceNames = new Map((snapshot?.workspaces || []).map((workspace) => [workspace.id, workspace.name]))
    const searchById = new Map(paletteSearch.map((result) => [result.conversationId, result]))
    const conversationMatches = (snapshot?.conversations || []).filter((item) => {
      if (!query) return true
      return searchById.has(item.id) || [
        item.title,
        item.preview || '',
        workspaceNames.get(item.workspaceId) || '',
      ].join('\n').toLocaleLowerCase().includes(query)
    }).sort((a, b) => new Date(b.updatedAt).getTime() - new Date(a.updatedAt).getTime())
      .slice(0, query ? 20 : 6)
      .map((item) => {
        const matched = searchById.get(item.id)
        const detail = matched
          ? matched.snippet
          : query
            ? item.preview || `${workspaceNames.get(item.workspaceId) || '工作区'} · ${timeLabel(item.updatedAt)}`
            : `${workspaceNames.get(item.workspaceId) || '工作区'} · ${timeLabel(item.updatedAt)}`
        return {
          id: `conversation:${item.id}`,
          section: '会话',
          icon: <MessageOutlined />,
          label: item.title,
          detail,
          run: () => selectConversationById(item.id),
        } satisfies PaletteItem
      })
    return [...commandMatches, ...conversationMatches]
  }, [
    applyPromptTemplate,
    conversation,
    exportConversation,
    newConversation,
    openImportView,
    openUsageView,
    openWorkView,
    openScheduledView,
    openCollaborationView,
    paletteQuery,
    paletteSearch,
    selectConversationById,
    snapshot,
  ])

  useEffect(() => {
    setPaletteActiveIndex((current) => Math.max(0, Math.min(paletteItems.length - 1, current)))
  }, [paletteItems.length])

  const runPaletteItem = useCallback((item: PaletteItem) => {
    setPaletteOpen(false)
    void item.run()
  }, [])

  async function addFiles(files: File[]) {
    if (files.length === 0) return
    const available = MAX_FILE_ATTACHMENTS - pendingFiles.length
    if (available <= 0) {
      message.warning('每条消息最多添加 4 个文件。')
      return
    }
    if (files.length > available) message.warning(`每条消息最多添加 4 个文件，已忽略多余文件。`)
    const results = await Promise.allSettled(files.slice(0, available).map(readAttachment))
    const accepted = results.flatMap((result) => result.status === 'fulfilled' ? [result.value] : [])
    if (accepted.length) setPendingFiles((current) => [...current, ...accepted].slice(0, MAX_FILE_ATTACHMENTS))
    const rejected = results.find((result) => result.status === 'rejected')
    if (rejected?.status === 'rejected') message.error(rejected.reason instanceof Error ? rejected.reason.message : String(rejected.reason))
  }

  async function submit() {
    const text = draft.trim()
    if (!workspaceId || conversationReadOnly || (!text && pendingFiles.length === 0) || sending || checkpointBusy) return
    const files = pendingFiles
    setDrafts((current) => {
      const next = { ...current }
      delete next[composerKey]
      return next
    })
    setSubmitting((current) => ({ ...current, [composerKey]: true }))
    followLatestRef.current = true
    setError('')
    inputRef.current?.focus()
    const restoreDraft = () => {
      setDraft((current) => current ? [draft, current].filter(Boolean).join('\n') : draft)
      setPendingFiles((current) => [...files, ...current].slice(0, MAX_FILE_ATTACHMENTS))
    }
    const reportFailure = (errorText: string) => {
      setError(errorText)
      message.error(errorText)
    }
    try {
      const result = await window.astraDesktop.sendMessage({ workspaceId, conversationId }, text, files)
      if (!result.ok) {
        if (!result.recorded) restoreDraft()
        reportFailure(result.error)
      }
    } catch (cause) {
      restoreDraft()
      reportFailure(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setSubmitting((current) => {
        const next = { ...current }
        delete next[composerKey]
        return next
      })
    }
  }

  if (!snapshot) {
    return (
      <div className="startup-screen">
        <div className="startup-brand"><AstraMark size={38} /><strong>Astra Desktop</strong></div>
        <Skeleton active title={{ width: 220 }} paragraph={{ rows: 3, width: 320 }} />
        {error && <Alert type="error" title="无法读取桌面状态" description={error} action={<Button onClick={() => void refresh()}>重试</Button>} />}
      </div>
    )
  }

  const selectWorkspace = (id: string) => {
    setConversationPanelOpen(true)
    setBatchMode(false)
    setSelectedIds([])
    void execute(() => window.astraDesktop.activateWorkspace(id))
  }
  const requestDocumentsAccess = () => void execute(async () => {
    setFileAccessBusy(true)
    try {
      const fileAccess = await window.astraDesktop.requestDocumentsAccess()
      setSnapshot((current) => current ? { ...current, fileAccess } : current)
      if (fileAccess.documents === 'granted') message.success('文稿访问已开启')
    } finally {
      setFileAccessBusy(false)
    }
  })
  const openFileAccessSettings = () => void execute(() => window.astraDesktop.openFileAccessSettings())
  const dismissFileAccessGuide = () => void execute(async () => {
    setFileAccessBusy(true)
    try {
      const fileAccess = await window.astraDesktop.dismissFileAccessGuide()
      setSnapshot((current) => current ? { ...current, fileAccess } : current)
    } finally {
      setFileAccessBusy(false)
    }
  })
  const addWorkspace = () => void execute(async () => {
    const workspace = await window.astraDesktop.chooseWorkspace()
    if (workspace) {
      await window.astraDesktop.activateWorkspace(workspace.id)
      setConversationPanelOpen(true)
      setWorkspaceCreatorOpen(false)
      message.success(`已添加 ${workspace.name}`)
    }
  })
  const createWorkspace = () => {
    const name = workspaceName.trim()
    if (!name || creatingWorkspace) return
    setCreatingWorkspace(true)
    void execute(async () => {
      const workspace = await window.astraDesktop.createWorkspace(name)
      await window.astraDesktop.activateWorkspace(workspace.id)
      setConversationPanelOpen(true)
      setWorkspaceCreatorOpen(false)
      setWorkspaceName('')
      message.success(`已创建 ${workspace.name}`)
    }).finally(() => setCreatingWorkspace(false))
  }
  const workspaceAction = (workspace: Workspace, action: WorkspaceAction) => {
    if (action === 'pin') {
      void execute(() => window.astraDesktop.updateWorkspace(workspace.id, { pinned: !workspace.pinned }), workspace.pinned ? `已取消置顶 ${workspace.name}` : `已置顶 ${workspace.name}`)
    } else if (action === 'rename') {
      setWorkspaceRenameTarget(workspace)
      setWorkspaceRenameValue(workspace.name)
    } else if (action === 'appearance') {
      setWorkspaceAppearanceTarget(workspace)
    } else if (action === 'open') {
      void execute(() => window.astraDesktop.openWorkspace(workspace.id))
    } else if (action === 'archive') {
      void execute(async () => {
        const count = await window.astraDesktop.archiveWorkspace(workspace.id)
        message.success(`已归档 ${workspace.name} 的 ${count} 个会话`)
      })
    } else if (action === 'remove') {
      modal.confirm({
        title: `移除工作区 ${workspace.name}？`,
        content: '只从 Astra Desktop 移除工作区和会话记录，不删除项目目录，也不修改 Codex 或其他来源应用的数据。',
        okText: '移除工作区',
        cancelText: '取消',
        okButtonProps: { danger: true },
        onOk: () => execute(() => window.astraDesktop.removeWorkspace(workspace.id), `已移除 ${workspace.name}`),
      })
    }
  }
  const submitWorkspaceRename = () => {
    const name = workspaceRenameValue.trim()
    if (!workspaceRenameTarget || !name || workspaceMetadataBusy) return
    setWorkspaceMetadataBusy(true)
    void execute(async () => {
      await window.astraDesktop.updateWorkspace(workspaceRenameTarget.id, { name })
      setWorkspaceRenameTarget(null)
    }, '工作区已重命名').finally(() => {
      setWorkspaceMetadataBusy(false)
    })
  }
  const saveWorkspaceAppearance = (patch: WorkspaceMetadataPatch) => {
    if (!workspaceAppearanceTarget || workspaceMetadataBusy) return
    setWorkspaceMetadataBusy(true)
    void execute(async () => {
      await window.astraDesktop.updateWorkspace(workspaceAppearanceTarget.id, patch)
      setWorkspaceAppearanceTarget(null)
    }, '工作区外观已更新').finally(() => {
      setWorkspaceMetadataBusy(false)
    })
  }
  const sidebarProps = {
    snapshot,
    activeWorkspace,
    conversations,
    batchMode,
    selectedIds,
    onSelect: (id: string) => {
      setNavigationOpen(false)
      setConversationPanelOpen(true)
      setBatchMode(false)
      setSelectedIds([])
      setView('chat')
      void execute(() => window.astraDesktop.selectConversation(id))
    },
    onWorkspace: selectWorkspace,
    onAdd: () => setWorkspaceCreatorOpen(true),
    onNew: newConversation,
    onImport: () => setAstraImportOpen(true),
    onOpenImport: openImportView,
    onOpenCapabilities: openCapabilityView,
    onOpenCollaboration: openCollaborationView,
    onOpenUsage: openUsageView,
    onOpenMemory: openMemoryView,
    onOpenWork: openWorkView,
    onOpenScheduled: openScheduledView,
    onSettings: () => setSettingsOpen(true),
    onCollapse: () => setConversationPanelOpen(false),
    onToggleBatch: toggleBatch,
    onSelectionChange: setSelectedIds,
    onRename: openRename,
    onMoveGroup: openMoveGroup,
    onUpdateMetadata: updateMetadata,
    onArchive: archiveConversations,
    onDelete: deleteConversations,
    onSideTask: startSideTask,
    onDelegate: (target: Conversation) => {
      if (conversation && conversation.id !== target.id) setDispatchTarget(target)
    },
    onCopyId: copyConversationId,
    onWorkspaceAction: workspaceAction,
  }

  return (
    <div className="desktop-shell">
      <div className={`desktop-navigation ${conversationPanelOpen ? '' : 'is-collapsed'}`}>
        <div className="desktop-sidebar"><Sidebar {...sidebarProps} /></div>
      </div>
      <main className="main-panel">
        {view === 'scheduled' ? (
          <ScheduledTasksCenter snapshot={snapshot} onBack={() => setView('chat')} onRefreshSnapshot={refresh} />
        ) : view === 'work' ? (
          <WorkCenter snapshot={snapshot} onBack={() => setView('chat')} onRefreshSnapshot={refresh} />
        ) : view === 'memory' ? (
          <MemoryCenter snapshot={snapshot} onBack={() => setView('chat')} />
        ) : view === 'imports' ? (
          <DataImportView
            snapshot={snapshot}
            detection={detection}
            detecting={detecting}
            importing={codexImporting}
            importProgress={codexImportProgress}
            onBack={() => setView('chat')}
            onDetect={(includeArchived) => void detectCodex(includeArchived)}
            onImportAstra={() => setAstraImportOpen(true)}
            onImportCodex={(options) => {
              setCodexImporting(true)
              setCodexImportProgress({ phase: 'preparing', current: 0, startedAt: new Date().toISOString() })
              void execute(async () => {
                const result = await window.astraDesktop.importCodex(options)
                message.success(`Codex 快照已导入：新增 ${result.imported}，更新 ${result.updated}，未变化 ${result.unchanged}${result.failed ? `，失败 ${result.failed}` : ''}${result.resources ? `；激活 ${result.resources.skills.activated} 个 Skill、${result.resources.mcpServers.activated} 个 MCP` : ''}`)
                if (result.unavailableWorkspaces > 0) {
                  message.warning(`${result.unavailableWorkspaces} 个工作区不可用，已保留对应会话历史。`)
                }
                await detectCodex(options.includeArchived)
              }).finally(() => {
                setCodexImporting(false)
                setCodexImportProgress(null)
              })
            }}
            onResetCodex={() => {
              modal.confirm({
                title: '清除全部 Codex 导入数据？',
                content: '删除 Astra 中的 Codex 工作区、会话快照和导入资源，不修改 Codex 或来源项目。',
                okText: '全部清除',
                cancelText: '取消',
                okButtonProps: { danger: true },
                onOk: () => execute(async () => {
                  const result = await window.astraDesktop.resetCodexImport()
                  await detectCodex()
                  if (result.worktreeWarnings.length > 0) message.warning(`导入数据已清除，但有 ${result.worktreeWarnings.length} 个 worktree 需要手动检查。`)
                  else message.success(`已清除 ${result.removedConversations} 条会话和 ${result.removedWorkspaces} 个 Codex 工作区`)
                }),
              })
            }}
            onOpenFolder={() => void execute(() => window.astraDesktop.openCodexImport())}
          />
        ) : view === 'collaboration' ? (
          <CollaborationCenter
            snapshot={snapshot}
            onBack={() => setView('chat')}
            onRefresh={refresh}
            onOpenConversation={(id) => {
              setView('chat')
              void execute(() => window.astraDesktop.selectConversation(id))
            }}
          />
        ) : view === 'capabilities' ? (
          <CapabilityCenter
            snapshot={snapshot}
            onBack={() => setView('chat')}
            onRefreshSnapshot={refresh}
          />
        ) : view === 'usage' ? (
          <UsageDashboard
            snapshot={snapshot}
            onBack={() => setView('chat')}
            onRefresh={refresh}
            onSelectConversation={(id) => {
              setView('chat')
              void execute(() => window.astraDesktop.selectConversation(id))
            }}
          />
        ) : (
          <>
        <header className="main-header">
          <div className="header-title">
            {!conversationPanelOpen && <Tooltip title="展开对话面板"><Button type="text" icon={<MenuUnfoldOutlined />} className="desktop-sidebar-reopen" aria-label="展开对话面板" onClick={() => setConversationPanelOpen(true)} /></Tooltip>}
            <Button type="text" icon={<MenuOutlined />} className="mobile-menu" aria-label="打开导航" onClick={() => setNavigationOpen(true)} />
            <div>
              <h1>{conversation?.title || '新会话'}</h1>
              <div className="header-subtitle">
                <span className={`status-dot ${running ? 'running' : ''}`} />
                {running ? `Astra 正在工作${queuedMessages.length ? ` · ${queuedMessages.length} 条插话待发送` : ''}` : conversation?.resumeUnavailable ? '历史只读 · 无法续聊' : conversation?.source === 'codex' ? conversation.runtimeId ? 'Codex 已接续' : 'Codex 导入 · 可续聊' : '就绪'}
                <span className="subtitle-divider">·</span>
                <span>{activeWorkspace?.name || '未选择项目'}</span>
              </div>
            </div>
          </div>
          <div className="header-actions">
            <Tooltip title="实时上下文管理">
              <Button
                type="text"
                icon={<PieChartOutlined />}
                aria-label="打开实时上下文管理"
                aria-expanded={contextOpen}
                className={`header-context-button ${contextPressurePercent !== undefined ? 'has-value' : ''}`}
                onClick={() => {
                  closeDocument()
                  setBrowserOpen(false)
                  setContextOpen(true)
                }}
              >
                <span className="header-context-copy">
                  上下文 {contextPressurePercent === undefined ? '未知' : `${contextPressurePercent}%`}
                </span>
              </Button>
            </Tooltip>
            <Tooltip title="命令面板（⌘K）"><Button type="text" className="header-command-button" icon={<MacCommandOutlined />} aria-label="打开命令面板" onClick={() => { setPaletteOpen(true); setPaletteQuery(''); setPaletteActiveIndex(0) }} /></Tooltip>
            <Dropdown
              menu={{
                items: [
                  { key: 'markdown', label: '导出为 Markdown', icon: <FileTextOutlined /> },
                  { key: 'json', label: '导出为 JSON', icon: <CodeOutlined /> },
                ],
                onClick: ({ key }) => exportConversation(key === 'json' ? 'json' : 'markdown'),
              }}
              trigger={['click']}
            >
              <Tooltip title="导出会话"><Button type="text" icon={<ExportOutlined />} aria-label="导出会话" /></Tooltip>
            </Dropdown>
            {externalCapabilities?.guiAutomation && (
              <Tooltip title={automation.mode === 'human' || automation.mode === 'stopped' ? '恢复桌面自动化' : '人工接管桌面自动化'}>
                <Button
                  type="text"
                  icon={automation.mode === 'human' || automation.mode === 'stopped' ? <PlayCircleOutlined /> : <DesktopOutlined />}
                  aria-label={automation.mode === 'human' || automation.mode === 'stopped' ? '恢复桌面自动化' : '人工接管桌面自动化'}
                  aria-pressed={automation.mode === 'human' || automation.mode === 'stopped'}
                  className={automation.mode === 'human' || automation.mode === 'stopped' ? 'active' : ''}
                  loading={automationBusy}
                  onClick={() => void controlAutomation(() => automation.mode === 'human' || automation.mode === 'stopped' ? window.astraDesktop.resumeAutomation() : window.astraDesktop.takeoverAutomation())}
                />
              </Tooltip>
            )}
            <Tooltip title="内置浏览器"><Button type="text" icon={<GlobalOutlined />} aria-label="打开内置浏览器" aria-pressed={browserOpen} className={browserOpen ? 'active' : ''} onClick={() => { closeDocument(); setBrowserOpen(true) }} /></Tooltip>
            <NotificationButton
              snapshot={snapshot}
              onOpen={(id) => void execute(() => window.astraDesktop.openNotification(id))}
              onClear={() => void execute(() => window.astraDesktop.markAllNotificationsRead())}
            />
            <Tooltip title="设置（⌘,）"><Button type="text" icon={<SettingOutlined />} aria-label="设置" onClick={() => setSettingsOpen(true)} /></Tooltip>
          </div>
        </header>

        {!snapshot.auth.signedIn && (
          <Alert
            className="connection-alert"
            type={authFailed ? 'error' : 'warning'}
            showIcon
            title={authWaiting ? '等待浏览器授权' : authFailed ? 'Astra 登录未完成' : 'Astra 尚未连接'}
            description={snapshot.auth.summary}
            action={snapshot.astraVersion ? (
              <Button type="primary" size="small" loading={authWaiting} disabled={authWaiting} onClick={() => void execute(() => window.astraDesktop.startLogin())}>
                {loginLabel}
              </Button>
            ) : (
              <Button size="small" onClick={() => void execute(() => window.astraDesktop.refreshAuth())}>重新检查</Button>
            )}
          />
        )}
        {error && <Alert className="error-alert" type="error" showIcon closable={{ onClose: () => setError('') }} title="操作失败" description={error} />}
        <AutomationBar
          state={automation}
          busy={automationBusy}
          onTakeover={() => void controlAutomation(() => window.astraDesktop.takeoverAutomation())}
          onResume={() => void controlAutomation(() => window.astraDesktop.resumeAutomation())}
          onStop={() => void controlAutomation(() => window.astraDesktop.stopAutomation())}
        />
        {conversation?.snapshotReadError && (
          <Alert className="readonly-alert" type="warning" showIcon title="会话记录无法读取"
            description={conversation.snapshotReadError} action={<Button onClick={() => void refresh()}>重试读取</Button>} />
        )}
        {missingCheckpoint && !conversation?.snapshotReadError && (
          <Alert className="readonly-alert" type="warning" showIcon title="部分检查点暂不可用" description={missingCheckpoint.unavailableReason} />
        )}
        {codexHistoryOnly && (
          <Alert className="readonly-alert" type="info" showIcon title="Codex 历史可查看，工作目录不可用"
            description="工作目录恢复后，可在数据导入中重新选择该工作区续聊。" />
        )}
        {conversation && conversation.source !== 'codex' && conversation.resumeUnavailable && (
          <Alert
            className="readonly-alert"
            type="info"
            showIcon
            title="Astra 历史可查看，当前无法续聊"
            description="服务端无法恢复这个历史线程，通常是账号或环境已变化。本地消息仍可查看；发送消息将新建 Astra 会话。"
            action={<Button size="small" onClick={newConversation}>用 Astra 新建会话</Button>}
          />
        )}

        <div className="chat-scroll-region">
        <div className="chat-scroll" ref={scrollRef} onScroll={handleChatScroll} onWheel={handleChatWheel} onTouchMove={handleChatTouchMove}>
          {conversation && conversation.messages.length > 0 ? (
            <div className="message-list">
              {conversation.messages.map((item) => {
                if (item.role === 'user' && item.status === 'queued') {
                  return (
                    <QueuedMessageView
                      key={item.id}
                      message={item}
                      onEdit={() => openQueuedEdit(conversation.id, item)}
                      onCopy={() => void execute(() => navigator.clipboard.writeText(item.text), '插话已复制')}
                      onCancel={() => cancelQueuedMessage(conversation.id, item.id)}
                    />
                  )
                }
                return (
                <MessageView
                  key={item.id}
                  message={item}
                  onOpenLink={(href) => openLink(href, activeWorkspace?.path || '')}
                  baseDirectory={activeWorkspace?.path || ''}
                  onLinkAction={handleLinkAction}
                  subagents={snapshot.subagents}
                  conversationId={conversation.id}
                  checkpoints={conversation.checkpoints?.filter((checkpoint) => checkpoint.messageId === item.id)}
                  checkpointBusy={checkpointBusy || running}
                  onResumeCheckpoint={(checkpoint) => resumeCheckpoint(checkpoint)}
                  onBranchCheckpoint={branchCheckpoint}
                  onEditMessage={openMessageEdit}
                  onRegenerateMessage={regenerateMessage}
                  onBranchMessage={branchFromMessage}
                  canRetry={!running && !messageActionBusy}
                />
                )
              })}
              {running && !approval && snapshot.quietConversationIds?.includes(conversation.id) && (
                <Alert type="info" showIcon title="Astra 暂时没有新输出，任务仍在运行。你可以继续等待，或手动停止任务。" />
              )}
              {approval && <ApprovalCard approval={approval} busy={approvalBusy} onRespond={(decision) => {
                setApprovalBusy(true)
                void execute(async () => {
                  await window.astraDesktop.respondApproval(approval.id, decision)
                }).finally(() => setApprovalBusy(false))
              }} />}
            </div>
          ) : (
            <div className="welcome-layout">
            <div className="welcome-state">
              <div className="welcome-mark"><AstraMark size={42} /></div>
              <h2>今天想完成什么？</h2>
              <p>Astra 可以在 <strong>{activeWorkspace?.name || '你的项目'}</strong> 中阅读代码、执行工具并完成任务。</p>
              <div className="suggestion-grid">
                <button type="button" onClick={() => { setDraft('梳理这个项目的结构，告诉我从哪里开始看'); void inputRef.current?.focus() }}>
                  <CodeOutlined /><span><strong>理解项目</strong><small>梳理结构、依赖和入口</small></span>
                </button>
                <button type="button" onClick={() => { setDraft('检查当前 Git 改动，找出潜在问题并给出修改建议'); void inputRef.current?.focus() }}>
                  <CopyOutlined /><span><strong>审阅改动</strong><small>检查 diff、边界和风险</small></span>
                </button>
                <button type="button" onClick={() => { setDraft('为这个项目制定一个可执行的小步改进计划'); void inputRef.current?.focus() }}>
                  <ThunderboltOutlined /><span><strong>制定计划</strong><small>拆分任务和验证步骤</small></span>
                </button>
              </div>
              <div className="welcome-hint"><KeyOutlined /> Enter 发送 · Shift + Enter 换行 · 支持粘贴图片与拖拽文件 · ⌘N 新建会话</div>
            </div>
            {activeWorkspace && <WorkspaceBriefingPanel workspaceId={activeWorkspace.id} compact />}
            </div>
          )}
        </div>
        {showJumpToLatest && conversation && conversation.messages.length > 0 && (
          <Button className="jump-to-latest" icon={<ArrowDownOutlined />} onClick={jumpToLatest}>回到最新</Button>
        )}
        </div>

        <div className="composer-area">
          {Boolean(conversation?.references?.length) && (
            <div className="reference-context-bar" aria-label="已引用对话摘要">
              <span><LinkOutlined />已引用 {conversation?.references?.length} 段摘要</span>
              <div>{conversation?.references?.map((reference) => (
                <Tooltip key={reference.conversationId} title={<span>{reference.workspaceName} · {new Date(reference.sourceUpdatedAt).toLocaleString('zh-CN')}<br />{reference.summary}</span>}>
                  <span className="reference-chip"><HistoryOutlined />{reference.title}</span>
                </Tooltip>
              ))}</div>
            </div>
          )}
          {queuedMessages.length > 0 && !running && (
            <div className="queued-pending-bar">
              <ClockCircleOutlined />
              <span>{queuedMessages.length} 条插话等待发送</span>
              <Button size="small" type="primary" onClick={() => flushQueuedMessages(conversation!.id)}>立即发送</Button>
            </div>
          )}
          <div className={`composer ${running ? 'is-running' : ''}`}>
            {pendingFiles.length > 0 && (
              <div className="attachment-preview" aria-label="待发送文件">
                {pendingFiles.map((file, index) => {
                  const kind = classifyFile(file.name, file.mimeType)?.kind
                  return (
                    <figure key={`${file.name}-${index}`} className={kind === 'image' ? 'is-image' : 'is-file'} title={file.name}>
                      {kind === 'image' ? <img src={file.dataUrl} alt={file.name} /> : (
                        <div className="file-preview-copy"><FileTextOutlined /><span>{file.name}</span><small>{formatFileSize(file.size)}</small></div>
                      )}
                      <Button type="text" size="small" danger icon={<CloseOutlined />} aria-label={`移除文件 ${file.name}`} onClick={() => setPendingFiles((current) => current.filter((_item, itemIndex) => itemIndex !== index))} />
                    </figure>
                  )
                })}
              </div>
            )}
            <Input.TextArea
              ref={inputRef}
              value={draft}
              onKeyDown={(event) => {
                if (slashOptions.length === 0) return
                if (event.key === 'ArrowDown') {
                  event.preventDefault()
                  setSlashIndex((current) => (current + 1) % slashOptions.length)
                } else if (event.key === 'ArrowUp') {
                  event.preventDefault()
                  setSlashIndex((current) => (current - 1 + slashOptions.length) % slashOptions.length)
                } else if (event.key === 'Enter' && !event.nativeEvent.isComposing) {
                  event.preventDefault()
                  applyPromptTemplate(slashOptions[slashIndex] || slashOptions[0])
                } else if (event.key === 'Escape') {
                  event.preventDefault()
                  setDraft('')
                }
              }}
              onChange={(event) => setDraft(event.target.value)}
              onPaste={(event) => {
                const files = Array.from(event.clipboardData.files)
                if (files.some((file) => file.type.startsWith('image/'))) {
                  event.preventDefault()
                  void addFiles(files)
                }
              }}
              onDrop={(event) => {
                const files = Array.from(event.dataTransfer.files)
                if (files.length > 0) {
                  event.preventDefault()
                  void addFiles(files)
                }
              }}
              onPressEnter={(event) => {
                if (event.nativeEvent.isComposing || (draft.startsWith('/') && slashOptions.length > 0)) return
                if (!event.shiftKey && !event.nativeEvent.isComposing) {
                  event.preventDefault()
                  void submit()
                }
              }}
              disabled={conversationReadOnly}
              placeholder={conversationReadOnly ? '此会话仅可查看' : running ? '输入插话，当前任务完成后自动发送…' : conversation && conversation.source !== 'codex' && conversation.resumeUnavailable ? '发送消息将新建 Astra 会话…' : `给 ${activeWorkspace?.name || 'Astra'} 发送消息，可粘贴图片或拖拽文件…`}
              autoSize={{ minRows: 2, maxRows: 7 }}
              aria-label="消息输入"
              className="composer-input"
            />
            {slashOptions.length > 0 && (
              <div className="slash-menu" role="listbox" aria-label="提示词模板">
                {slashOptions.map((template, index) => (
                  <button
                    key={template.command}
                    type="button"
                    role="option"
                    aria-selected={index === slashIndex}
                    className={index === slashIndex ? 'active' : ''}
                    onMouseEnter={() => setSlashIndex(index)}
                    onClick={() => applyPromptTemplate(template)}
                  >
                    <span className="slash-command">{template.command}</span>
                    <span><strong>{template.label}</strong><small>{template.prompt}</small></span>
                  </button>
                ))}
              </div>
            )}
            <input
              ref={fileInputRef}
              className="attachment-file-input"
              type="file"
              accept={FILE_ACCEPT}
              multiple
              onChange={(event) => {
                void addFiles(Array.from(event.target.files || []))
                event.target.value = ''
              }}
            />
            <div className="composer-toolbar">
              <div className="composer-tools">
                <Tooltip title={running ? '任务进行中，停止后可保存检查点' : '保存当前对话与文件状态'}><Button type="text" size="small" icon={<SaveOutlined />} aria-label="保存检查点" loading={checkpointBusy} disabled={running || !conversation?.messages.length} onClick={saveManualCheckpoint} /></Tooltip>
                <Tooltip title="引用旧对话摘要"><Button type="text" size="small" icon={<HistoryOutlined />} aria-label="引用旧对话" disabled={running} onClick={() => setReferenceOpen(true)} /></Tooltip>
                <Tooltip title="添加文件（图片也可直接粘贴）"><Button type="text" size="small" icon={<UploadOutlined />} aria-label="添加文件" disabled={pendingFiles.length >= MAX_FILE_ATTACHMENTS} onClick={() => fileInputRef.current?.click()} /></Tooltip>
                <VoiceInput
                  disabled={sending}
                  onConfigurePermissions={() => setVoicePermissionOpen(true)}
                  onTranscript={(text) => {
                    const textarea = inputRef.current?.resizableTextArea?.textArea
                    const start = textarea?.selectionStart ?? draft.length
                    const end = textarea?.selectionEnd ?? start
                    setDraft((current) => insertVoiceTranscript(current, text, start, end))
                    window.requestAnimationFrame(() => inputRef.current?.focus())
                  }}
                />
                <div className="composer-context">{activeWorkspace ? <WorkspaceIcon workspace={activeWorkspace} size="composer" /> : <FolderOutlined />}<span>{activeWorkspace?.name || '选择项目'}</span></div>
              </div>
              <div className="composer-controls">
                <Tooltip title="权限模式">
                  <Select
                    size="small"
                    value={snapshot.settings.permissionMode}
                    disabled={running}
                    options={VISIBLE_PERMISSION_MODES.map((mode) => ({ value: mode, label: permissionLabels[mode] }))}
                    onChange={(permissionMode: PermissionMode) => void execute(() => window.astraDesktop.updateSettings({ permissionMode }))}
                    aria-label="权限模式"
                    className="permission-select"
                  />
                </Tooltip>
                <Select
                  size="small"
                  value={snapshot.settings.model}
                  disabled={running || snapshot.models.length === 0}
                  loading={snapshot.models.length === 0}
                  options={snapshot.models.map((model) => ({ value: model.name, label: model.name }))}
                  onChange={(model: string) => void execute(() => window.astraDesktop.updateSettings({ model }))}
                  aria-label="模型"
                  className="model-select"
                />
                {running && (
                  <Tooltip title="停止当前任务，排队插话会保留">
                    <Button danger icon={<StopOutlined />} aria-label="停止当前任务" className="composer-stop" onClick={() => void execute(() => window.astraDesktop.interrupt())} />
                  </Tooltip>
                )}
                <Tooltip title={running ? '发送插话' : '发送消息'}>
                  <Button type="primary" icon={<ArrowUpOutlined />} loading={sending} disabled={conversationReadOnly || checkpointBusy || (!draft.trim() && pendingFiles.length === 0)} onClick={() => void submit()} aria-label="发送消息" className={running ? 'composer-send is-interjection' : 'composer-send'} />
                </Tooltip>
              </div>
            </div>
          </div>
          <div className="composer-disclaimer">Astra 可能会犯错，请检查重要文件和命令。</div>
        </div>
          </>
        )}
        {browserOpen && view === 'chat' && <BrowserPanel onClose={() => setBrowserOpen(false)} />}
        {view === 'chat' && (documentPreview || documentLoading || documentError) && (
          <DocumentPanel
            document={documentPreview}
            loading={documentLoading}
            error={documentError}
            onClose={closeDocument}
            onOpenLink={(href) => openLink(href, documentPreview?.path.replace(/[^/]+$/, '') || activeWorkspace?.path || '')}
            onLinkAction={handleLinkAction}
          />
        )}
        {view === 'chat' && (
          <ContextDrawer
            open={contextOpen}
            onClose={() => setContextOpen(false)}
            conversation={conversation}
            workspace={activeWorkspace}
            model={activeModel}
            reasoningEffort={snapshot.settings.reasoningEffort}
            running={running}
            compacting={compacting}
            onReasoningEffortChange={(value) => void execute(
              () => window.astraDesktop.updateSettings({ reasoningEffort: value }),
              value ? '推理强度已更新，下一次请求生效' : '已恢复模型默认推理强度',
            )}
            onCompact={() => {
              if (!conversation) return
              setCompacting(true)
              void execute(
                () => window.astraDesktop.compactConversation(conversation.id),
                '上下文已手动压缩',
              ).finally(() => setCompacting(false))
            }}
          />
        )}
      </main>

      <AstraImportModal
        open={astraImportOpen}
        onClose={() => setAstraImportOpen(false)}
        onImported={(result) => {
          setAstraImportOpen(false)
          message.success(`已导入 ${result.imported} 个 Astra 会话，更新 ${result.updated} 个`)
        }}
      />

      {activeWorkspace && (
        <ConversationReferenceModal
          open={referenceOpen}
          workspace={activeWorkspace}
          currentConversationId={conversation?.id || ''}
          onClose={() => setReferenceOpen(false)}
          onReferenced={(created) => {
            setReferenceOpen(false)
            setView('chat')
            void execute(() => window.astraDesktop.selectConversation(created.id))
            inputRef.current?.focus()
          }}
          onAttach={() => {
            setReferenceOpen(false)
            message.success('已加入当前对话，下一次请求生效')
            inputRef.current?.focus()
          }}
        />
      )}

      {conversation && (
        <ConversationDispatchModal
          origin={conversation}
          target={dispatchTarget}
          onClose={() => setDispatchTarget(null)}
          onDispatched={(task) => {
            setDispatchTarget(null)
            message.success(task.status === 'queued' ? '已加入目标对话队列' : '已派发，等待结果回传')
          }}
        />
      )}

      <Modal
        title="编辑插话"
        open={Boolean(queuedEditTarget)}
        onCancel={() => !metadataBusy && setQueuedEditTarget(null)}
        onOk={submitQueuedEdit}
        okText="保存"
        cancelText="取消"
        confirmLoading={metadataBusy}
        destroyOnHidden
      >
        <Input.TextArea
          aria-label="插话内容"
          value={queuedEditValue}
          onChange={(event) => setQueuedEditValue(event.target.value)}
          autoSize={{ minRows: 3, maxRows: 8 }}
          placeholder="编辑这条插话"
          autoFocus
        />
      </Modal>

      {Boolean(messageEditTarget) && (
      <Modal
        title="编辑并重发消息"
        open
        onCancel={() => !messageActionBusy && setMessageEditTarget(null)}
        onOk={submitMessageEdit}
        okText="重发"
        cancelText="取消"
        confirmLoading={messageActionBusy}
        destroyOnHidden
      >
        <div className="message-edit-note">将从这条消息重新发送，当前会话中它后面的内容会被替换。</div>
        <Input.TextArea
          aria-label="重发消息内容"
          value={messageEditValue}
          onChange={(event) => setMessageEditValue(event.target.value)}
          autoSize={{ minRows: 3, maxRows: 10 }}
          placeholder={messageEditTarget?.attachments?.length ? '可留空，原附件会一起发送' : '编辑这条消息'}
          autoFocus
        />
      </Modal>
      )}

      <Modal
        title="重命名会话"
        open={Boolean(renameTarget)}
        onCancel={() => !metadataBusy && setRenameTarget(null)}
        onOk={submitRename}
        okText="保存"
        cancelText="取消"
        confirmLoading={metadataBusy}
        destroyOnHidden
      >
        <Input
          aria-label="会话名称"
          value={renameValue}
          onChange={(event) => setRenameValue(event.target.value)}
          onPressEnter={submitRename}
          maxLength={120}
          placeholder="输入会话名称"
          autoFocus
        />
      </Modal>

      <Modal
        title="移动到分组"
        open={Boolean(groupTarget)}
        onCancel={() => !metadataBusy && setGroupTarget(null)}
        onOk={submitGroup}
        okText="保存"
        cancelText="取消"
        confirmLoading={metadataBusy}
        destroyOnHidden
      >
        <Input
          aria-label="分组名称"
          value={groupValue}
          onChange={(event) => setGroupValue(event.target.value)}
          onPressEnter={submitGroup}
          maxLength={40}
          placeholder="输入分组名称，留空则取消分组"
          autoFocus
        />
        {existingGroups.length > 0 && (
          <div className="conversation-group-options" aria-label="已有分组">
            {existingGroups.map((name) => <Button key={name} size="small" onClick={() => setGroupValue(name)}>{name}</Button>)}
          </div>
        )}
      </Modal>

      <Modal
        title="重命名工作区"
        open={Boolean(workspaceRenameTarget)}
        onCancel={() => !workspaceMetadataBusy && setWorkspaceRenameTarget(null)}
        onOk={submitWorkspaceRename}
        okText="保存"
        cancelText="取消"
        confirmLoading={workspaceMetadataBusy}
        destroyOnHidden
      >
        <Input
          aria-label="工作区名称"
          value={workspaceRenameValue}
          onChange={(event) => setWorkspaceRenameValue(event.target.value)}
          onPressEnter={submitWorkspaceRename}
          maxLength={64}
          placeholder="输入工作区名称"
          autoFocus
        />
      </Modal>

      <Modal
        title="允许访问文稿"
        className="file-access-guide-modal"
        open={snapshot.fileAccess.supported && snapshot.fileAccess.showGuide}
        width={480}
        centered
        closable={false}
        keyboard={false}
        mask={{ closable: false }}
        footer={null}
      >
        <FileAccessControl
          value={snapshot.fileAccess}
          busy={fileAccessBusy}
          guide
          onRequest={requestDocumentsAccess}
          onOpenSettings={openFileAccessSettings}
          onDismiss={dismissFileAccessGuide}
        />
      </Modal>

      <VoicePermissionModal
        open={voicePermissionOpen}
        initialDictation={snapshot.voice?.code === 'dictation_disabled' ? 'disabled' : 'unknown'}
        onClose={() => setVoicePermissionOpen(false)}
      />

      <WorkspaceAppearanceModal
        workspace={workspaceAppearanceTarget}
        busy={workspaceMetadataBusy}
        onCancel={() => setWorkspaceAppearanceTarget(null)}
        onSave={saveWorkspaceAppearance}
      />

      {paletteOpen && (
      <Modal
        title="命令面板"
        open
        onCancel={() => setPaletteOpen(false)}
        footer={null}
        closable
        className="command-palette"
        width="min(640px, calc(100vw - 32px))"
      >
        <Input
          aria-label="搜索命令、提示词和会话"
          placeholder="搜索命令、提示词或所有工作区会话"
          prefix={<SearchOutlined />}
          value={paletteQuery}
          autoFocus
          onChange={(event) => {
            setPaletteQuery(event.target.value)
            setPaletteActiveIndex(0)
          }}
          onKeyDown={(event) => {
            if (event.key === 'ArrowDown') {
              event.preventDefault()
              setPaletteActiveIndex((current) => Math.min(paletteItems.length - 1, current + 1))
            } else if (event.key === 'ArrowUp') {
              event.preventDefault()
              setPaletteActiveIndex((current) => Math.max(0, current - 1))
            } else if (event.key === 'Enter' && !event.nativeEvent.isComposing && paletteItems[paletteActiveIndex]) {
              event.preventDefault()
              runPaletteItem(paletteItems[paletteActiveIndex])
            }
          }}
        />
        <div className="command-palette-list" role="listbox" aria-label="命令面板结果">
          {paletteItems.length > 0 ? (
            <Listy
              items={paletteItems}
              rowKey={(item) => item.id}
              rowHoverable={false}
              itemRender={(item, index) => (
                  <button type="button" role="option" className={`palette-option ${index === paletteActiveIndex ? 'active' : ''}`} aria-selected={index === paletteActiveIndex} onClick={() => runPaletteItem(item)}>
                    <span className="command-icon">{item.icon}</span>
                    <span className="command-copy">
                      <span>{item.label}</span>
                      <small>{item.detail}</small>
                    </span>
                    <span className="command-section">{item.section}</span>
                  </button>
              )}
            />
          ) : (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="没有匹配结果" />
          )}
        </div>
      </Modal>
      )}

      <Drawer open={navigationOpen} onClose={() => setNavigationOpen(false)} placement="left" size={360} closable={false} className="navigation-drawer">
        <div className="drawer-navigation">
          <Sidebar {...sidebarProps} onClose={() => setNavigationOpen(false)} />
        </div>
      </Drawer>

      <Drawer title="添加工作区" open={workspaceCreatorOpen} onClose={() => !creatingWorkspace && setWorkspaceCreatorOpen(false)} size={420}>
        <div className="settings-content">
          <section className="settings-section">
            <h3>添加已有目录</h3>
            <Button icon={<FolderOpenOutlined />} onClick={addWorkspace}>选择项目文件夹</Button>
            <p className="settings-help">只读取你选择的目录，不会移动或修改其他应用的项目文件。</p>
          </section>
          <section className="settings-section">
            <h3>新建工作区</h3>
            <Input
              aria-label="新工作区名称"
              placeholder="例如：my-miniprogram"
              maxLength={64}
              value={workspaceName}
              onChange={(event) => setWorkspaceName(event.target.value)}
              onPressEnter={createWorkspace}
              disabled={creatingWorkspace}
            />
            <Button type="primary" icon={<PlusOutlined />} loading={creatingWorkspace} disabled={!workspaceName.trim()} onClick={createWorkspace} className="workspace-create-button">
              创建工作区
            </Button>
            <p className="settings-help">目录创建在 Astra Desktop 自己的数据目录下，不会写入 Codex 或其他应用的路径。</p>
          </section>
        </div>
      </Drawer>

      <Drawer title="工作台设置" open={settingsOpen} onClose={() => setSettingsOpen(false)} size="min(420px, 100vw)">
        <div className="settings-content">
          <section className="settings-section">
            <h3>外观</h3>
            <AppearanceSettings
              value={normalizeAppearance(snapshot.settings)}
              resolvedMode={resolvedMode}
              onChange={(patch) => void execute(() => window.astraDesktop.updateSettings(patch))}
            />
          </section>
          <section className="settings-section">
            <h3>通知</h3>
            <NotificationSettings
              value={snapshot.settings}
              onChange={(patch) => void execute(() => window.astraDesktop.updateSettings(patch))}
            />
          </section>
          <section className="settings-section">
            <h3>记忆与工作区接续</h3>
            <Button icon={<BookOutlined />} onClick={() => { setSettingsOpen(false); openMemoryView() }}>打开记忆中心</Button>
          </section>
          <section className="settings-section">
            <h3>定时任务</h3>
            <Button icon={<ClockCircleOutlined />} onClick={() => { setSettingsOpen(false); openScheduledView() }}>打开定时任务</Button>
            <p className="settings-help">按每天、每周或固定间隔运行检查与报告；应用需保持开启，任务权限与普通对话隔离。</p>
          </section>
          <section className="settings-section">
            <h3>数据导入</h3>
            <Button icon={<ImportOutlined />} onClick={() => { setSettingsOpen(false); openImportView() }}>打开数据导入</Button>
            <p className="settings-help">从 Astra CLI 或 Codex 手动导入快照，不自动同步、不回写来源应用。</p>
          </section>
          <section className="settings-section">
            <h3>用量统计</h3>
            <Button icon={<BarChartOutlined />} onClick={() => { setSettingsOpen(false); openUsageView() }}>打开 Token 用量</Button>
            <p className="settings-help">查看本地会话的输入、输出 Token、趋势和模型分布，不代表账户 Credits 额度。</p>
          </section>
          <section className="settings-section">
            <h3>应用更新</h3>
            <p className="settings-help">请退出应用，再手动安装发布渠道提供的新版 DMG。</p>
          </section>
          <section className="settings-section settings-connection">
            <h3>连接</h3>
            <div className="connection-status">
              <span className={`account-dot ${snapshot.auth.signedIn ? 'online' : ''}`} />
              <div>
                <strong>{snapshot.auth.signedIn ? '已登录 MOI' : authWaiting ? '等待浏览器授权' : authFailed ? '登录未完成' : '未登录'}</strong>
                <p>{snapshot.auth.summary}</p>
              </div>
            </div>
            <div className="settings-button-row">
              {!snapshot.auth.signedIn && snapshot.astraVersion && (
                <Button type="primary" loading={authWaiting} disabled={authWaiting} onClick={() => void execute(() => window.astraDesktop.startLogin())}>
                  {loginLabel}
                </Button>
              )}
              <Button icon={<ReloadOutlined />} disabled={authWaiting} onClick={() => void execute(() => window.astraDesktop.refreshAuth())}>刷新登录状态</Button>
            </div>
            <div className="settings-meta">
              桌面版 {snapshot.build?.appVersion || '开发版'} · {snapshot.build?.commit || 'local'}<br />
              Astra CLI {snapshot.astraVersion || '未检测到'}<br /><span>{snapshot.astraPath}</span>
            </div>
          </section>
          <section className="settings-section">
            <h3>默认模型</h3>
            <Select
              value={snapshot.settings.model}
              disabled={running}
              options={snapshot.models.map((model) => ({ value: model.name, label: model.name }))}
              onChange={(model: string) => void execute(() => window.astraDesktop.updateSettings({ model }))}
            />
            <p className="settings-help">{snapshot.models.find((model) => model.name === snapshot.settings.model)?.description || '模型由本机 Astra CLI 提供。'}</p>
          </section>
          <section className="settings-section">
            <h3>工具权限</h3>
            <Select
              value={snapshot.settings.permissionMode}
              disabled={running}
              options={VISIBLE_PERMISSION_MODES.map((mode) => ({ value: mode, label: `${permissionLabels[mode]} · ${mode}` }))}
              onChange={(permissionMode: PermissionMode) => void execute(() => window.astraDesktop.updateSettings({ permissionMode }))}
            />
            <p className="settings-help">{permissionDescriptions[snapshot.settings.permissionMode]}</p>
            {snapshot.settings.permissionMode === 'bypass' && <Alert type="warning" showIcon title="此模式会跳过工具审批" description="Astra 仍会执行安全硬限制，但请只对可信任务使用。" />}
          </section>
          {snapshot.fileAccess.supported && (
            <section className="settings-section">
              <h3>macOS 文件访问</h3>
              <FileAccessControl
                value={snapshot.fileAccess}
                busy={fileAccessBusy}
                onRequest={requestDocumentsAccess}
                onOpenSettings={openFileAccessSettings}
              />
            </section>
          )}
          <section className="settings-section">
            <h3>语音输入</h3>
            <Button icon={<SettingOutlined />} onClick={() => setVoicePermissionOpen(true)}>语音权限配置</Button>
            <p className="settings-help">一键检查麦克风、语音识别和听写状态；权限只用于你主动发起的语音输入。</p>
          </section>
          <section className="settings-section">
            <h3>项目目录</h3>
            <div className="settings-workspaces">
              {snapshot.workspaces.map((workspace) => (
                <div key={workspace.id} className={`settings-workspace ${workspace.id === activeWorkspace?.id ? 'active' : ''}`}>
                  <WorkspaceIcon workspace={workspace} size="list" />
                  <button type="button" onClick={() => { void execute(() => window.astraDesktop.activateWorkspace(workspace.id)); setSettingsOpen(false) }}>
                    <strong>{workspace.name}</strong><span>{workspace.path}</span>
                  </button>
                  {workspace.id === activeWorkspace?.id ? <CheckCircleFilled /> : <Tooltip title="移除项目"><Button type="text" size="small" danger icon={<DeleteOutlined />} aria-label={`移除项目 ${workspace.name}`} onClick={() => workspaceAction(workspace, 'remove')} /></Tooltip>}
                </div>
              ))}
            </div>
            <div className="settings-button-row">
              <Button icon={<FolderOpenOutlined />} onClick={() => void execute(() => window.astraDesktop.openWorkspace())}>在 Finder 中打开</Button>
              <Button icon={<PlusOutlined />} onClick={addWorkspace}>添加项目</Button>
              <Button icon={<PlusOutlined />} onClick={() => { setSettingsOpen(false); setWorkspaceCreatorOpen(true) }}>新建工作区</Button>
            </div>
          </section>
          <section className="settings-section">
            <h3>能力中心</h3>
            <Button icon={<AppstoreOutlined />} onClick={() => { setSettingsOpen(false); openCapabilityView() }}>打开能力中心</Button>
            <p className="settings-help">统一管理 Skill、MCP、工具权限和调用日志。</p>
          </section>
          <section className="settings-section">
            <h3>外部应用与自动化</h3>
            <div className="capability-list">
              <div><span>Shell 与文件编辑</span><strong className="capability-yes">已支持</strong></div>
              <div><span>内置浏览器</span><strong className="capability-yes">人工导航 · 模型后台读取/点击/输入/截图/下载</strong></div>
              <div><span>通用 macOS GUI 自动化</span><strong className={externalCapabilities?.guiAutomation ? 'capability-yes' : ''}>{externalCapabilities?.guiAutomation ? '独立驱动 · 支持人工接管' : '仅 macOS 可用'}</strong></div>
              <div><span>微信开发者工具 CLI</span><strong className={externalCapabilities?.wechatCli ? 'capability-yes' : ''}>{externalLoading ? '检测中…' : externalCapabilities?.wechatCli ? '已检测到' : '未检测到'}</strong></div>
              <div><span>微信开发者工具 MCP</span><strong className={externalCapabilities?.wechatMcp ? 'capability-yes' : ''}>{externalLoading ? '检测中…' : externalCapabilities?.wechatMcp ? '已配置' : '未配置'}</strong></div>
            </div>
            <p className="settings-help">模型通过 Astra Desktop 私有驱动操作内置浏览器和 macOS 应用。工具调用沿用当前权限模式；桌面自动化可随时人工接管，接管后模型不能继续发送鼠标或键盘动作。密码、令牌等敏感信息必须由你手动输入，不能交给桌面输入。微信开发者工具通过官方 MCP 接入后，可继续使用编译、刷新、预览和上传能力。</p>
            <div className="mcp-server-list">
              {(externalCapabilities?.mcpServers || []).map((server) => (
                <div className="mcp-server-row" key={`${server.scope}:${server.name}`}>
                  <div><strong>{server.name}</strong><span>{server.scope === 'user' ? '用户级' : '项目级'} · {server.transport}</span></div>
                  <Button size="small" loading={mcpBusy === `${server.scope}:${server.name}`} onClick={() => void execute(async () => {
                    setMcpBusy(`${server.scope}:${server.name}`)
                    setMcpTestResult(null)
                    try { setMcpTestResult(await window.astraDesktop.testMcpServer(server.name, server.scope)) }
                    finally { setMcpBusy('') }
                  })}>测试</Button>
                  <Tooltip title="移除 MCP"><Button size="small" danger type="text" aria-label={`移除 MCP ${server.name}`} onClick={() => void execute(async () => {
                    setExternalCapabilities(await window.astraDesktop.removeMcpServer(server.name, server.scope))
                    setMcpTestResult(null)
                  })}>移除</Button></Tooltip>
                </div>
              ))}
              {externalCapabilities && externalCapabilities.mcpServers.length === 0 && <p className="settings-help">暂无 MCP 连接器。</p>}
            </div>
            {mcpTestResult && <Alert className="mcp-test-result" type={mcpTestResult.ok ? 'success' : 'error'} showIcon title={mcpTestResult.ok ? 'MCP 连接成功' : 'MCP 连接失败'} description={mcpTestResult.detail} />}
            <div className="wechat-mcp-form">
              <Input.Password
                aria-label="微信开发者工具 MCP Token"
                placeholder="从微信开发者工具 设置 → 安全 复制 MCP Token"
                value={wechatToken}
                onChange={(event) => setWechatToken(event.target.value)}
                onPressEnter={() => void execute(async () => {
                  setConfiguringWechat(true)
                  try {
                    setExternalCapabilities(await window.astraDesktop.configureWechatMcp(wechatToken))
                    setWechatToken('')
                    message.success('微信开发者工具 MCP 已配置，新建对话后生效')
                  } finally {
                    setConfiguringWechat(false)
                  }
                })}
              />
              <Button type="primary" loading={configuringWechat} disabled={!wechatToken.trim()} onClick={() => void execute(async () => {
                setConfiguringWechat(true)
                try {
                  setExternalCapabilities(await window.astraDesktop.configureWechatMcp(wechatToken))
                  setWechatToken('')
                  message.success('微信开发者工具 MCP 已配置，新建对话后生效')
                } finally {
                  setConfiguringWechat(false)
                }
              })}>配置微信 MCP</Button>
            </div>
            <p className="settings-help">Token 只保存在本机 macOS 钥匙串中，不会写入项目、日志或 Codex 配置。配置修改在下一次新建对话时加载。</p>
          </section>
        </div>
      </Drawer>

      {scheduledApproval && (
        <Modal
          title="定时任务需要审批"
          open
          footer={null}
          closable={false}
          keyboard={false}
          mask={{ closable: false }}
          width={560}
        >
          <ApprovalCard approval={scheduledApproval} busy={approvalBusy} onRespond={(decision) => {
            setApprovalBusy(true)
            void execute(async () => {
              await window.astraDesktop.respondApproval(scheduledApproval.id, decision)
            }).finally(() => setApprovalBusy(false))
          }} />
        </Modal>
      )}

    </div>
  )
}

export default function App() {
  const [appearance, setAppearance] = useState<AppearancePreferences>(DEFAULT_APPEARANCE)
  const [systemDark, setSystemDark] = useState(() => window.matchMedia('(prefers-color-scheme: dark)').matches)
  const resolvedMode = resolveThemeMode(appearance.themeMode, systemDark)

  useEffect(() => {
    const media = window.matchMedia('(prefers-color-scheme: dark)')
    const update = () => setSystemDark(media.matches)
    media.addEventListener('change', update)
    return () => media.removeEventListener('change', update)
  }, [])

  useEffect(() => {
    document.documentElement.dataset.theme = appearance.themePreset
    document.documentElement.dataset.themeMode = resolvedMode
  }, [appearance.themePreset, resolvedMode])

  return (
    <ConfigProvider locale={zhCN} theme={createAntTheme(appearance.themePreset, resolvedMode)}>
      <AntApp><WorkspaceApp resolvedMode={resolvedMode} onAppearanceChange={setAppearance} /></AntApp>
    </ConfigProvider>
  )
}
