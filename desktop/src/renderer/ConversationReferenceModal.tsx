import { useEffect, useRef, useState } from 'react'
import { App as AntApp, Alert, Button, Checkbox, Empty, Input, Listy, Modal, Segmented, Skeleton } from 'antd'
import { HistoryOutlined, SearchOutlined } from '@ant-design/icons'
import type { Conversation, ConversationSearchResult, Workspace } from '@shared/types'

export function ConversationReferenceModal({
  open,
  workspace,
  currentConversationId,
  onClose,
  onReferenced,
  onAttach,
}: {
  open: boolean
  workspace: Workspace
  currentConversationId: string
  onClose: () => void
  onReferenced: (conversation: Conversation) => void
  onAttach: (conversation: Conversation) => void
}) {
  const { message } = AntApp.useApp()
  const [query, setQuery] = useState('')
  const [allWorkspaces, setAllWorkspaces] = useState(false)
  const [results, setResults] = useState<ConversationSearchResult[]>([])
  const [selected, setSelected] = useState<string[]>([])
  const [loading, setLoading] = useState(false)
  const [creating, setCreating] = useState(false)
  const [error, setError] = useState('')
  const requestRef = useRef(0)

  useEffect(() => {
    if (open) setAllWorkspaces(false)
  }, [open, workspace.id])

  useEffect(() => {
    if (!open) return
    setSelected([])
    setError('')
    const request = ++requestRef.current
    const timer = setTimeout(() => {
      setLoading(true)
      void window.astraDesktop.searchConversations(query, allWorkspaces).then((items) => {
        if (request !== requestRef.current) return
        setResults(items)
        setError('')
      }).catch((cause: unknown) => {
        if (request !== requestRef.current) return
        setError(cause instanceof Error ? cause.message : String(cause))
      }).finally(() => {
        if (request === requestRef.current) setLoading(false)
      })
    }, 250)
    return () => clearTimeout(timer)
  }, [allWorkspaces, open, query, workspace.id])

  useEffect(() => {
    if (!open) requestRef.current += 1
  }, [open])

  const toggle = (id: string) => {
    if (!selected.includes(id) && selected.length >= 5) {
      message.warning('每次最多引用 5 个会话。')
      return
    }
    setSelected((current) => current.includes(id) ? current.filter((item) => item !== id) : [...current, id])
  }

  const create = async () => {
    if (selected.length === 0 || creating) return
    setCreating(true)
    setError('')
    try {
      const conversation = await window.astraDesktop.referenceConversations(selected)
      onReferenced(conversation)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setCreating(false)
    }
  }

  const attach = async () => {
    if (!currentConversationId || selected.length === 0 || creating) return
    setCreating(true)
    setError('')
    try {
      const conversation = await window.astraDesktop.attachConversationReferences(currentConversationId, selected)
      onAttach(conversation)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setCreating(false)
    }
  }

  return (
    <Modal
      title={<span><HistoryOutlined /> 引用对话</span>}
      open={open}
      onCancel={() => !creating && onClose()}
      width={760}
      className="reference-modal"
      destroyOnHidden
      footer={[
        <Button key="cancel" disabled={creating} onClick={onClose}>取消</Button>,
        <Button key="attach" loading={creating} disabled={!currentConversationId || selected.length === 0} onClick={() => void attach()}>
          加入当前对话
        </Button>,
        <Button key="create" type="primary" loading={creating} disabled={selected.length === 0} onClick={() => void create()}>
          引用并新建会话{selected.length ? `（${selected.length}）` : ''}
        </Button>,
      ]}
    >
      <div className="reference-controls">
        <Input
          autoFocus
          allowClear
          prefix={<SearchOutlined />}
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="搜索标题和消息内容"
          aria-label="搜索可引用对话"
        />
        <Segmented
          value={allWorkspaces ? 'all' : 'current'}
          options={[{ value: 'current', label: '当前工作区' }, { value: 'all', label: '全部工作区' }]}
          onChange={(value) => setAllWorkspaces(value === 'all')}
          aria-label="对话检索范围"
        />
      </div>
      {error && <Alert className="reference-error" type="error" showIcon title="对话检索失败" description={error} />}
      <div className="reference-results" aria-busy={loading}>
        {loading && results.length === 0 ? <Skeleton active paragraph={{ rows: 5 }} /> : results.filter((result) => result.conversationId !== currentConversationId).length === 0 ? (
          <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={query ? '没有匹配的对话' : '暂无可引用对话'} />
        ) : <Listy items={results.filter((result) => result.conversationId !== currentConversationId)} rowKey="conversationId" itemRender={(result) => (
          <div className={`reference-result-row ${selected.includes(result.conversationId) ? 'is-selected' : ''}`}>
            <Checkbox
              checked={selected.includes(result.conversationId)}
              onChange={() => toggle(result.conversationId)}
              aria-label={`选择引用 ${result.title}`}
            />
            <button type="button" className="reference-result-select" onClick={() => toggle(result.conversationId)}>
              <span className="reference-result-title"><strong>{result.title}</strong>{result.archived && <small>已归档</small>}</span>
              <span className="reference-result-snippet">{result.snippet || '暂无消息摘要'}</span>
              <span className="reference-result-meta">{result.workspaceName} · {new Date(result.updatedAt).toLocaleString('zh-CN')}</span>
            </button>
          </div>
        )} />}
      </div>
    </Modal>
  )
}
