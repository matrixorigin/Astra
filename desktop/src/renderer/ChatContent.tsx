import { useEffect, useRef, useState } from 'react'
import { App as AntApp, Button, Image, Tooltip } from 'antd'
import {
  BranchesOutlined,
  BulbOutlined,
  CheckCircleFilled,
  CheckOutlined,
  CloseCircleFilled,
  CodeOutlined,
  CopyOutlined,
  DownOutlined,
  EditOutlined,
  FileTextOutlined,
  FolderOpenOutlined,
  GlobalOutlined,
  LoadingOutlined,
  MessageOutlined,
  RedoOutlined,
  RightOutlined,
  RobotOutlined,
  SearchOutlined,
  StopOutlined,
  ToolOutlined,
} from '@ant-design/icons'
import { AstraMark } from './AstraMark'
import { ChangeSummaryCard } from './ChangeSummaryCard'
import { MarkdownContent } from './MarkdownContent'
import { TaskCheckpointCard } from './TaskCheckpointCard'
import type { ChatMessage, Conversation, RunStep, SubagentStatus, TaskCheckpoint } from '@shared/types'
import { formatFileSize } from '@shared/files'
import type { LinkAction, LinkActionContext } from './links'
import { groupConsecutiveToolSteps } from './run-step-groups'

function ToolRow({ name, description, status, durationMs }: ChatMessage['tools'][number]) {
  const [expanded, setExpanded] = useState(false)
  return (
    <div className={`tool-row tool-${status}`}>
      <button className="tool-summary" type="button" onClick={() => setExpanded(!expanded)} aria-expanded={expanded}>
        <span className="tool-chevron">{expanded ? <DownOutlined /> : <RightOutlined />}</span>
        <span className="tool-indicator" />
        <span className="tool-name">{name}</span>
        <span className="tool-description">{description || status}</span>
        <span className="tool-state">{status === 'running' ? '运行中' : status === 'completed' ? '已完成' : '失败'}</span>
        {durationMs !== undefined && <span className="tool-duration">{durationMs} ms</span>}
      </button>
      {expanded && (
        <div className="tool-detail">
          <div>工具：{name}</div>
          <div>状态：{status}</div>
          {description && <div>说明：{description}</div>}
        </div>
      )}
    </div>
  )
}

function ToolList({ tools, streaming }: { tools: ChatMessage['tools']; streaming: boolean }) {
  const [expanded, setExpanded] = useState(streaming)
  const wasStreaming = useRef(streaming)
  useEffect(() => {
    if (wasStreaming.current === streaming) return
    wasStreaming.current = streaming
    setExpanded(streaming)
  }, [streaming])
  if (tools.length === 1) return <div className="tool-list">{tools.map((tool) => <ToolRow key={tool.id} {...tool} />)}</div>
  const running = tools.filter((tool) => tool.status === 'running').length
  const failed = tools.filter((tool) => tool.status === 'failed').length
  return (
    <div className="tool-list tool-group">
      <button className="tool-group-header" type="button" onClick={() => setExpanded((current) => !current)} aria-expanded={expanded}>
        {expanded ? <DownOutlined /> : <RightOutlined />}
        {running > 0 ? <LoadingOutlined spin /> : failed > 0 ? <CloseCircleFilled className="run-steps-failed" /> : <CheckCircleFilled className="run-steps-done" />}
        <strong>{tools.length} 次连续工具调用</strong>
        <span>{tools.length - running - failed}/{tools.length}</span>
      </button>
      {expanded && <div className="tool-group-body">{tools.map((tool) => <ToolRow key={tool.id} {...tool} />)}</div>}
    </div>
  )
}

function formatDuration(durationMs: number): string {
  const seconds = Math.max(0, Math.floor(durationMs / 1000))
  if (seconds < 60) return `${seconds} 秒`
  const minutes = Math.floor(seconds / 60)
  return minutes < 60 ? `${minutes} 分 ${seconds % 60} 秒` : `${Math.floor(minutes / 60)} 小时 ${minutes % 60} 分`
}

function StepIcon({ step }: { step: RunStep }) {
  if (step.status === 'running') return <LoadingOutlined className="run-step-status running" spin />
  if (step.status === 'failed') return <CloseCircleFilled className="run-step-status failed" />
  const icons = {
    thinking: <BulbOutlined />,
    read: <FileTextOutlined />,
    search: <SearchOutlined />,
    command: <CodeOutlined />,
    edit: <EditOutlined />,
    web: <GlobalOutlined />,
    tool: <ToolOutlined />,
    message: <MessageOutlined />,
    subagent: <RobotOutlined />,
  }
  return <span className="run-step-kind">{icons[step.kind]}</span>
}

function SubagentActivityMessages({
  subagent,
  onOpenLink,
  baseDirectory,
  onLinkAction,
}: {
  subagent: Conversation
  onOpenLink: (href: string) => void
  baseDirectory?: string
  onLinkAction?: (action: LinkAction, context: LinkActionContext) => void
}) {
  const scrollRef = useRef<HTMLDivElement>(null)
  const followLatestRef = useRef(true)
  const metadata = subagent.subagent

  useEffect(() => {
    followLatestRef.current = true
    const element = scrollRef.current
    if (element) element.scrollTop = element.scrollHeight
  }, [subagent.id])

  useEffect(() => {
    const element = scrollRef.current
    if (element && followLatestRef.current) element.scrollTop = element.scrollHeight
  }, [subagent.messages.length, subagent.updatedAt, metadata?.status])

  return (
    <div
      className="subagent-inline-scroll"
      ref={scrollRef}
      onScroll={() => {
        const element = scrollRef.current
        if (element) followLatestRef.current = element.scrollHeight - element.scrollTop - element.clientHeight <= 48
      }}
    >
      {metadata?.error && <div className="subagent-inline-error" role="alert">{metadata.error}</div>}
      {subagent.messages.length > 0 ? subagent.messages.map((message) => (
        <div className={`subagent-inline-message subagent-inline-${message.role}`} key={message.id}>
          {message.role === 'user' ? (
            <div className="subagent-inline-task">{message.text}</div>
          ) : (
            <>
              {message.steps?.map((step) => (
                <div className="subagent-work-step" key={step.id}>
                  <StepIcon step={step} />
                  <div className="subagent-work-copy">
                    <strong>{step.title}</strong>
                    {step.detail && <span title={step.detail}>{step.detail}</span>}
                  </div>
                </div>
              ))}
              {!message.steps?.length && message.tools.map((tool) => (
                <div className="subagent-work-step" key={tool.id}>
                  <ToolOutlined className="run-step-kind" />
                  <div className="subagent-work-copy">
                    <strong>{tool.name}</strong>
                    {tool.description && <span title={tool.description}>{tool.description}</span>}
                  </div>
                </div>
              ))}
              {message.text && (
                <MarkdownContent content={message.text} onOpenLink={onOpenLink} baseDirectory={baseDirectory} onLinkAction={onLinkAction} />
              )}
            </>
          )}
        </div>
      )) : metadata?.status === 'running' ? (
        <div className="subagent-inline-empty" role="status"><LoadingOutlined spin />等待第一条工作动态…</div>
      ) : (
        <div className="subagent-inline-empty">暂无可显示的工作记录</div>
      )}
    </div>
  )
}

function SubagentStatusIcon({ status }: { status: SubagentStatus }) {
  if (status === 'running') return <LoadingOutlined spin />
  if (status === 'completed') return <CheckCircleFilled />
  if (status === 'failed') return <CloseCircleFilled />
  return <StopOutlined />
}

function SubagentStep({
  step,
  subagent,
  tone,
  onOpenLink,
  baseDirectory,
  onLinkAction,
}: {
  step: RunStep
  subagent?: Conversation
  tone: number
  onOpenLink: (href: string) => void
  baseDirectory?: string
  onLinkAction?: (action: LinkAction, context: LinkActionContext) => void
}) {
  const conversationId = step.subagentConversationId
  const metadata = subagent?.subagent
  const status: SubagentStatus = metadata?.status || (step.status === 'running' ? 'running' : step.status === 'failed' ? 'failed' : 'completed')
  const [expanded, setExpanded] = useState(status === 'running')
  const previousStatusRef = useRef(status)
  const name = metadata?.name || step.detail?.replace(/^Spawn agent:\s*/i, '') || step.title
  const statusLabel = status === 'running' ? '运行中' : status === 'completed' ? '已完成' : status === 'failed' ? '失败' : '已停止'

  useEffect(() => {
    if (previousStatusRef.current === status) return
    previousStatusRef.current = status
    setExpanded(status === 'running')
  }, [status])

  return (
    <div className={`subagent-step-container subagent-tone-${tone} subagent-${status}`}>
      <button
        className="run-step subagent-step"
        type="button"
        disabled={!conversationId}
        onClick={() => setExpanded((current) => !current)}
        aria-label={`${expanded ? '收起' : '展开'}子智能体：${name}`}
        aria-expanded={expanded}
        aria-controls={`subagent-content-${step.id}`}
      >
        <span className="subagent-step-chevron">{expanded ? <DownOutlined /> : <RightOutlined />}</span>
        <span className="subagent-avatar" aria-hidden="true"><RobotOutlined /></span>
        <span className="run-step-copy">
          <span className="run-step-title">{name}{step.durationMs !== undefined && step.status !== 'running' && <span>{formatDuration(step.durationMs)}</span>}</span>
          <span className="run-step-detail" title={metadata?.description || step.detail}>{metadata?.description || step.detail}</span>
        </span>
        <span className={`subagent-step-state subagent-state-${status}`}><SubagentStatusIcon status={status} />{statusLabel}</span>
      </button>
      {expanded && subagent && (
        <div className="subagent-inline-content" id={`subagent-content-${step.id}`}>
          <SubagentActivityMessages subagent={subagent} onOpenLink={onOpenLink} baseDirectory={baseDirectory} onLinkAction={onLinkAction} />
        </div>
      )}
    </div>
  )
}

function RunSteps({
  steps,
  streaming,
  subagents,
  onOpenLink,
  baseDirectory,
  onLinkAction,
}: {
  steps: NonNullable<ChatMessage['steps']>
  streaming: boolean
  subagents?: Conversation[]
  onOpenLink: (href: string) => void
  baseDirectory?: string
  onLinkAction?: (action: LinkAction, context: LinkActionContext) => void
}) {
  const [expanded, setExpanded] = useState(streaming)
  const wasStreaming = useRef(streaming)
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    if (!streaming) return
    const timer = window.setInterval(() => setNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [streaming])
  useEffect(() => {
    if (wasStreaming.current === streaming) return
    wasStreaming.current = streaming
    setExpanded(streaming)
  }, [streaming])
  if (steps.length === 0) return null
  const completed = steps.filter((step) => step.status === 'completed').length
  const failed = steps.filter((step) => step.status === 'failed').length
  const running = steps.some((step) => step.status === 'running')
  const startedAt = Math.min(...steps.map((step) => new Date(step.startedAt).getTime()))
  const endedAt = streaming ? now : Math.max(...steps.map((step) => new Date(step.completedAt || step.startedAt).getTime()))
  const editedFiles = new Set(steps.filter((step) => step.kind === 'edit' && step.status === 'completed').map((step) => step.detail || step.id)).size
  const current = [...steps].reverse().find((step) => step.status === 'running')
  let subagentOrder = 0
  return (
    <div className={`run-steps ${streaming ? 'is-running' : ''}`}>
      <button className="run-steps-header" type="button" onClick={() => setExpanded(!expanded)} aria-expanded={expanded}>
        <span className="run-steps-chevron">{expanded ? <DownOutlined /> : <RightOutlined />}</span>
        {running ? <LoadingOutlined className="run-steps-spinner" spin /> : failed > 0 ? <CloseCircleFilled className="run-steps-failed" /> : <CheckCircleFilled className="run-steps-done" />}
        <strong>{running ? `正在执行 · ${formatDuration(endedAt - startedAt)}` : failed > 0 ? `执行结束 · ${failed} 个步骤失败` : `执行完成 · ${formatDuration(endedAt - startedAt)}`}</strong>
        <span className="run-steps-count">步骤 {completed}/{steps.length}</span>
      </button>
      {expanded && (
        <div className="run-steps-body">
          {groupConsecutiveToolSteps(steps).map((entry) => {
            if (entry.type === 'group') return <ToolStepGroup key={entry.id} steps={entry.steps} />
            const step = entry.step
            if (step.kind === 'subagent') {
              const tone = subagentOrder++ % 8
              return (
                <SubagentStep
                  key={step.id}
                  step={step}
                  subagent={subagents?.find((item) => item.id === step.subagentConversationId)}
                  tone={tone}
                  onOpenLink={onOpenLink}
                  baseDirectory={baseDirectory}
                  onLinkAction={onLinkAction}
                />
              )
            }
            return (
              <div className={`run-step run-step-${step.status}`} key={step.id}>
                <StepIcon step={step} />
                <div className="run-step-copy">
                  <div className="run-step-title">{step.title}{step.durationMs !== undefined && step.status !== 'running' && <span>{formatDuration(step.durationMs)}</span>}</div>
                  {step.detail && <div className="run-step-detail" title={step.detail}>{step.detail}</div>}
                </div>
              </div>
            )
          })}
          {streaming && <div className="run-step-current"><span /><span /><span />{current ? `正在${current.title}…` : '正在分析…'}</div>}
        </div>
      )}
      {(editedFiles > 0 || steps.length > 0) && (
        <div className="run-steps-footer">
          <span>步骤 {completed}/{steps.length}</span>
          {editedFiles > 0 && <span>{editedFiles} 个文件已修改</span>}
        </div>
      )}
    </div>
  )
}

function ToolStepGroup({ steps }: { steps: RunStep[] }) {
  const running = steps.some((step) => step.status === 'running')
  const failed = steps.filter((step) => step.status === 'failed').length
  const completed = steps.filter((step) => step.status === 'completed').length
  const [expanded, setExpanded] = useState(running)
  const wasRunning = useRef(running)
  useEffect(() => {
    if (wasRunning.current === running) return
    wasRunning.current = running
    setExpanded(running)
  }, [running])
  return (
    <div className="run-tool-group">
      <button className="run-tool-group-header" type="button" onClick={() => setExpanded((current) => !current)} aria-expanded={expanded}>
        <span>{expanded ? <DownOutlined /> : <RightOutlined />}</span>
        {running ? <LoadingOutlined spin /> : failed > 0 ? <CloseCircleFilled className="run-steps-failed" /> : <CheckCircleFilled className="run-steps-done" />}
        <strong>{steps.length} 次连续工具调用</strong>
        <span className="run-tool-group-latest">{steps.at(-1)?.title}</span>
        <span>{completed}/{steps.length}</span>
      </button>
      {expanded && <div className="run-tool-group-body">{steps.map((step) => (
        <div className={`run-step run-step-${step.status}`} key={step.id}>
          <StepIcon step={step} />
          <div className="run-step-copy">
            <div className="run-step-title">{step.title}{step.durationMs !== undefined && step.status !== 'running' && <span>{formatDuration(step.durationMs)}</span>}</div>
            {step.detail && <div className="run-step-detail" title={step.detail}>{step.detail}</div>}
          </div>
        </div>
      ))}</div>}
    </div>
  )
}

type MessageActionHandlers = {
  onEditMessage?: (message: ChatMessage) => void
  onRegenerateMessage?: (message: ChatMessage) => void
  onBranchMessage?: (message: ChatMessage) => void
  canRetry?: boolean
}

function MessageActions({ text, message, handlers }: { text: string; message: ChatMessage; handlers: MessageActionHandlers }) {
  const [copied, setCopied] = useState(false)
  const canRetry = handlers.canRetry !== false && message.status !== 'streaming'
  const copy = (
    <Tooltip title={copied ? '已复制' : '复制'}>
      <Button
        type="text"
        size="small"
        className="message-copy"
        aria-label={message.role === 'user' ? '复制消息' : '复制回答'}
        icon={copied ? <CheckOutlined /> : <CopyOutlined />}
        onClick={async () => {
          await navigator.clipboard.writeText(text)
          setCopied(true)
          setTimeout(() => setCopied(false), 1600)
        }}
      />
    </Tooltip>
  )
  if (message.role === 'user') {
    return (
      <div className="user-message-actions">
        {canRetry && (
          <>
            <Tooltip title="编辑并重发"><Button type="text" size="small" className="message-action" aria-label="编辑并重发" icon={<EditOutlined />} disabled={!handlers.onEditMessage} onClick={() => handlers.onEditMessage?.(message)} /></Tooltip>
            <Tooltip title="从此消息创建分支"><Button type="text" size="small" className="message-action" aria-label="从此消息创建分支" icon={<BranchesOutlined />} disabled={!handlers.onBranchMessage} onClick={() => handlers.onBranchMessage?.(message)} /></Tooltip>
          </>
        )}
        {copy}
      </div>
    )
  }
  return (
    <div className="assistant-message-actions">
      {canRetry && (
        <>
          <Tooltip title="重新生成"><Button type="text" size="small" className="message-action" aria-label="重新生成" icon={<RedoOutlined />} disabled={!handlers.onRegenerateMessage} onClick={() => handlers.onRegenerateMessage?.(message)} /></Tooltip>
          <Tooltip title="从此回答创建分支"><Button type="text" size="small" className="message-action" aria-label="从此回答创建分支" icon={<BranchesOutlined />} disabled={!handlers.onBranchMessage} onClick={() => handlers.onBranchMessage?.(message)} /></Tooltip>
        </>
      )}
      {copy}
    </div>
  )
}

export function MessageView({
  message,
  onOpenLink,
  baseDirectory,
  onLinkAction,
  subagents,
  agentName,
  conversationId,
  checkpoints,
  checkpointBusy,
  onResumeCheckpoint,
  onBranchCheckpoint,
  onRestoreCheckpoint,
  onChanged,
  onEditMessage,
  onRegenerateMessage,
  onBranchMessage,
  canRetry,
}: {
  message: ChatMessage
  onOpenLink: (href: string) => void
  baseDirectory?: string
  onLinkAction?: (action: LinkAction, context: LinkActionContext) => void
  subagents?: Conversation[]
  agentName?: string
  conversationId: string
  checkpoints?: TaskCheckpoint[]
  checkpointBusy?: boolean
  onResumeCheckpoint?: (checkpoint: TaskCheckpoint) => void
  onBranchCheckpoint?: (checkpoint: TaskCheckpoint) => void
  onRestoreCheckpoint?: (checkpoint: TaskCheckpoint) => void
  onChanged: () => void | Promise<void>
  onEditMessage?: (message: ChatMessage) => void
  onRegenerateMessage?: (message: ChatMessage) => void
  onBranchMessage?: (message: ChatMessage) => void
  canRetry?: boolean
}) {
  const { message: antMessage } = AntApp.useApp()
  if (message.role === 'system') {
    return (
      <div className={`system-message system-${message.status || 'info'}`} role="status" id={`message-${message.id}`} data-message-id={message.id}>
        {message.text}
      </div>
    )
  }
  if (message.role === 'user') {
    return (
      <article className="user-message" id={`message-${message.id}`} data-message-id={message.id}>
        <div className="user-message-content">
          {message.attachments && message.attachments.length > 0 && (
            <div className="message-attachments" aria-label="消息附件">
              {message.attachments.map((attachment) => attachment.url && (attachment.kind === 'image' || !attachment.kind) ? (
                <Image key={attachment.id} rootClassName="message-image-preview" src={attachment.url} alt={attachment.name} preview={{ destroyOnClose: true }} />
              ) : (
                <div className="message-file" key={attachment.id}>
                  <FileTextOutlined />
                  <div><strong>{attachment.name}</strong><small>{formatFileSize(attachment.size)} · {attachment.extractedText ? '已提取内容' : '原文件'}</small></div>
                  <Tooltip title="打开附件"><Button type="text" size="small" icon={<FolderOpenOutlined />} aria-label={`打开附件 ${attachment.name}`} onClick={() => void window.astraDesktop.openAttachment(attachment.path).catch((error: unknown) => antMessage.error(error instanceof Error ? error.message : String(error)))} /></Tooltip>
                </div>
              ))}
            </div>
          )}
          {message.text && <div className="user-bubble">{message.text}</div>}
          {message.status !== 'streaming' && (message.text || Boolean(message.attachments?.length)) && (
            <MessageActions text={message.text} message={message} handlers={{ onEditMessage, onBranchMessage, canRetry }} />
          )}
        </div>
      </article>
    )
  }
  return (
    <article className="assistant-message" id={`message-${message.id}`} data-message-id={message.id}>
      <div className="assistant-avatar"><AstraMark size={19} /></div>
      <div className="assistant-body">
        <div className="assistant-name">{agentName || 'Astra'}</div>
        {message.steps && message.steps.length > 0 ? (
          <RunSteps steps={message.steps} streaming={message.status === 'streaming'} subagents={subagents} onOpenLink={onOpenLink} baseDirectory={baseDirectory} onLinkAction={onLinkAction} />
        ) : message.tools.length > 0 && (
          <ToolList tools={message.tools} streaming={message.status === 'streaming'} />
        )}
        {message.changes && <ChangeSummaryCard conversationId={conversationId} changeSet={message.changes} onChanged={onChanged} />}
        {Boolean(checkpoints?.length) && (
          <TaskCheckpointCard
            checkpoints={checkpoints!}
            busy={Boolean(checkpointBusy)}
            onResume={(checkpoint) => onResumeCheckpoint?.(checkpoint)}
            onBranch={(checkpoint) => onBranchCheckpoint?.(checkpoint)}
            onRestoreAndResume={(checkpoint) => onRestoreCheckpoint?.(checkpoint)}
          />
        )}
        {message.text ? (
          <MarkdownContent content={message.text} onOpenLink={onOpenLink} baseDirectory={baseDirectory} onLinkAction={onLinkAction} />
        ) : message.status === 'streaming' ? (
          <div className="thinking-indicator" aria-label="Astra 正在思考">
            <span /><span /><span />
          </div>
        ) : null}
        {(message.text || message.tools.length > 0) && message.status !== 'streaming' && (
          <MessageActions text={message.text} message={message} handlers={{ onRegenerateMessage, onBranchMessage, canRetry }} />
        )}
        {message.usage && (
          <div className="message-usage">输入 {message.usage.input.toLocaleString()} · 输出 {message.usage.output.toLocaleString()} tokens</div>
        )}
      </div>
    </article>
  )
}
