import { useCallback, useEffect, useMemo, useState } from 'react'
import { ArrowLeftOutlined, FolderOutlined, MessageOutlined, ReloadOutlined } from '@ant-design/icons'
import { Alert, Button, Card, Empty, Progress, Segmented, Select, Skeleton, Statistic, Tooltip } from 'antd'
import type { DesktopSnapshot } from '@shared/types'
import { usageCoverage, type UsageRange, type UsageSummary } from '@shared/usage'

const rangeOptions: { label: string; value: UsageRange }[] = [
  { label: '今天', value: 'today' },
  { label: '近 7 天', value: '7d' },
  { label: '近 30 天', value: '30d' },
  { label: '全部', value: 'all' },
]

const rangeLabels: Record<UsageRange, string> = {
  today: '今天',
  '7d': '近 7 天',
  '30d': '近 30 天',
  all: '全部记录',
}

function formatTokens(value: number | string): string {
  const count = Number(value)
  return new Intl.NumberFormat('zh-CN', {
    notation: count >= 10_000 ? 'compact' : 'standard',
    maximumFractionDigits: count >= 10_000 ? 1 : 0,
  }).format(count)
}

function formatPercent(value: number): string {
  return `${value > 0 && value < 10 ? value.toFixed(1) : Math.round(value)}%`
}

function formatDate(value: string): string {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return '时间未知'
  return date.toLocaleString('zh-CN', { month: 'numeric', day: 'numeric', hour: '2-digit', minute: '2-digit' })
}

export function UsageDashboard({
  snapshot,
  onBack,
  onRefresh,
  onSelectConversation,
}: {
  snapshot: DesktopSnapshot
  onBack: () => void
  onRefresh: () => Promise<unknown>
  onSelectConversation: (id: string) => void
}) {
  const [range, setRange] = useState<UsageRange>('7d')
  const [workspaceId, setWorkspaceId] = useState('all')
  const [summary, setSummary] = useState<UsageSummary | null>(null)
  const [refreshing, setRefreshing] = useState(true)
  const [error, setError] = useState('')
  const workspaceNames = useMemo(() => new Map(snapshot.workspaces.map((workspace) => [workspace.id, workspace.name])), [snapshot.workspaces])

  const loadSummary = useCallback(async () => {
    setError('')
    try {
      setSummary(await window.astraDesktop.getUsageSummary(range, workspaceId === 'all' ? undefined : workspaceId))
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRefreshing(false)
    }
  }, [range, workspaceId])

  useEffect(() => {
    void loadSummary()
  }, [loadSummary])

  const refresh = async () => {
    setRefreshing(true)
    try {
      await onRefresh()
      await loadSummary()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRefreshing(false)
    }
  }
  const coverage = summary ? usageCoverage(summary) : 0
  const maxDay = Math.max(1, ...(summary?.days || []).map((day) => day.total))

  return (
    <div className="usage-view">
      <header className="main-header import-header">
        <div className="header-title">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} />
          <div><h1>Token 用量</h1><div className="header-subtitle">本地会话记录 · 非账户额度</div></div>
        </div>
        <Button icon={<ReloadOutlined />} loading={refreshing} onClick={refresh}>刷新</Button>
      </header>
      <div className="usage-scroll">
        <div className="usage-content">
          <div className="usage-filterbar">
            <Segmented value={range} onChange={(value) => setRange(value as UsageRange)} options={rangeOptions} aria-label="用量时间范围" />
            <Select
              value={workspaceId}
              onChange={setWorkspaceId}
              options={[{ label: '全部工作区', value: 'all' }, ...snapshot.workspaces.map((workspace) => ({ label: workspace.name, value: workspace.id }))]}
              aria-label="工作区筛选"
              className="usage-workspace-select"
            />
          </div>

          {error && <Alert className="usage-error" type="error" showIcon title="刷新失败" description={error} action={<Button size="small" onClick={() => void refresh()}>重试</Button>} />}

          {!summary ? <Skeleton active paragraph={{ rows: 6 }} /> : summary.recordCount === 0 ? (
            <Empty className="usage-empty" description="所选范围暂无 Token 记录" />
          ) : (
            <>
              <section className="usage-metrics" aria-label="Token 概览">
                <Card size="small" className="usage-metric">
                  <Statistic title="总 Token" value={summary.totals.total} formatter={formatTokens} />
                  <div className="usage-metric-note">输入与输出合计</div>
                </Card>
                <Card size="small" className="usage-metric">
                  <Statistic title="输入 Token" value={summary.totals.input} formatter={formatTokens} />
                  <div className="usage-metric-note">占总量 {formatPercent(summary.totals.total ? summary.totals.input / summary.totals.total * 100 : 0)}</div>
                </Card>
                <Card size="small" className="usage-metric">
                  <Statistic title="输出 Token" value={summary.totals.output} formatter={formatTokens} />
                  <div className="usage-metric-note">占总量 {formatPercent(summary.totals.total ? summary.totals.output / summary.totals.total * 100 : 0)}</div>
                </Card>
              </section>

              <div className="usage-record-summary">
                <span>已记录 {summary.recordCount.toLocaleString()} 次调用 · {summary.conversationCount.toLocaleString()} 个会话</span>
                <Tooltip title="有 Token 记录的已完成回答数 ÷ 全部已完成回答数；旧历史缺失 usage 时不会按 0 计入。">
                  <span className="usage-coverage">数据覆盖率 {coverage}%</span>
                </Tooltip>
              </div>

              <div className="usage-layout">
                <section className="usage-section usage-trend">
                  <div className="usage-section-heading"><h2>用量趋势</h2><span>{range === 'all' ? '最近 30 天' : rangeLabels[range]}</span></div>
                  <div className="usage-heatmap" aria-label="每日 Token 用量热力图">
                    {summary.days.map((day) => {
                      const level = day.total === 0 ? 0 : Math.min(4, Math.ceil(day.total / maxDay * 4))
                      return (
                        <Tooltip key={day.date} title={`${day.date} · ${day.total.toLocaleString()} tokens · ${day.records} 次调用`}>
                          <div className={`usage-heat-cell level-${level}`} tabIndex={0} aria-label={`${day.date}，${day.total} tokens`}>
                            <span>{day.label}</span>
                          </div>
                        </Tooltip>
                      )
                    })}
                  </div>
                  <div className="usage-heat-legend"><span>少</span>{[0, 1, 2, 3, 4].map((level) => <i key={level} className={`level-${level}`} aria-hidden="true" />)}<span>多</span></div>
                </section>

                <section className="usage-section usage-models">
                  <div className="usage-section-heading"><h2>模型分布</h2><span>{summary.models.length} 个模型</span></div>
                  <div className="usage-model-list">
                    {summary.models.map((model) => (
                      <div className="usage-model-row" key={model.model}>
                        <div className="usage-model-copy">
                          <Tooltip title={model.model}><strong>{model.model}</strong></Tooltip>
                          <span>{formatTokens(model.total)} · {model.records} 次</span>
                        </div>
                        <Progress percent={summary.totals.total ? Math.round(model.total / summary.totals.total * 100) : 0} showInfo={false} size="small" />
                      </div>
                    ))}
                  </div>
                </section>
              </div>

              <section className="usage-section usage-conversations">
                <div className="usage-section-heading"><h2>会话用量</h2><span>按 Token 总量排序</span></div>
                <ol className="usage-conversation-list">
                  {summary.conversations.slice(0, 8).map((conversation, index) => (
                    <li key={conversation.id}>
                      <Button type="text" block className="usage-conversation-row" onClick={() => onSelectConversation(conversation.id)}>
                        <span className="usage-conversation-rank">{index + 1}</span>
                        <MessageOutlined />
                        <span className="usage-conversation-main">
                          <Tooltip title={conversation.title}><strong>{conversation.title}</strong></Tooltip>
                          <small><FolderOutlined /> {workspaceNames.get(conversation.workspaceId) || '未知工作区'} · {conversation.model} · {formatDate(conversation.updatedAt)}</small>
                        </span>
                        <span className="usage-conversation-total">{formatTokens(conversation.total)}<small>{conversation.records} 次调用</small></span>
                      </Button>
                    </li>
                  ))}
                </ol>
              </section>
            </>
          )}

          <div className="usage-data-note">仅统计 Astra Desktop 已导入或本地生成的会话记录；早期会话若未保存 Token usage，将不计入总量。</div>
        </div>
      </div>
    </div>
  )
}
