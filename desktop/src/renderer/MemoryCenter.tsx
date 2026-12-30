import { useCallback, useEffect, useRef, useState } from 'react'
import { App as AntApp, Alert, Button, Empty, Form, Input, Listy, Modal, Select, Skeleton, Switch, Tabs, Tag, Tooltip } from 'antd'
import { ArrowLeftOutlined, CheckOutlined, DeleteOutlined, EditOutlined, PlusOutlined } from '@ant-design/icons'
import type { DesktopSnapshot, WorkspaceMemory, WorkspaceMemoryKind } from '@shared/types'
import { WORKSPACE_MEMORY_KINDS } from '@shared/types'
import { WorkspaceBriefingPanel } from './WorkspaceBriefingPanel'

const kindLabels: Record<WorkspaceMemoryKind, string> = {
  preference: '稳定偏好',
  convention: '技术约定',
  verification: '验证方式',
  decision: '明确决定',
}

type EditorTarget = WorkspaceMemory | 'new' | null

export function MemoryCenter({ snapshot, onBack }: { snapshot: DesktopSnapshot; onBack: () => void }) {
  const { message, modal } = AntApp.useApp()
  const [workspaceId, setWorkspaceId] = useState(snapshot.settings.activeWorkspaceId)
  const [memories, setMemories] = useState<WorkspaceMemory[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [busyId, setBusyId] = useState('')
  const [editorTarget, setEditorTarget] = useState<EditorTarget>(null)
  const [editorError, setEditorError] = useState('')
  const [form] = Form.useForm<{ kind: WorkspaceMemoryKind; content: string }>()
  const requestRef = useRef(0)
  const workspace = snapshot.workspaces.find((item) => item.id === workspaceId) || snapshot.workspaces[0]
  const confirmed = memories.filter((memory) => memory.status === 'confirmed')
  const candidates = memories.filter((memory) => memory.status === 'candidate')

  const load = useCallback(async () => {
    const request = ++requestRef.current
    setLoading(true)
    setError('')
    try {
      const value = await window.astraDesktop.listWorkspaceMemories(workspaceId)
      if (request === requestRef.current) setMemories(value)
    } catch (cause) {
      if (request === requestRef.current) setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      if (request === requestRef.current) setLoading(false)
    }
  }, [workspaceId])

  useEffect(() => {
    setMemories([])
    void load()
    return () => { requestRef.current += 1 }
  }, [load])

  useEffect(() => {
    if (!editorTarget) return
    setEditorError('')
    form.setFieldsValue(editorTarget === 'new'
      ? { kind: 'preference', content: '' }
      : { kind: editorTarget.kind, content: editorTarget.content })
  }, [editorTarget, form])

  const run = async (id: string, action: () => Promise<unknown>, success: string) => {
    if (busyId) return
    setBusyId(id)
    setError('')
    try {
      await action()
      message.success(success)
      await load()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyId('')
    }
  }

  const remove = (memory: WorkspaceMemory) => {
    modal.confirm({
      title: memory.status === 'candidate' ? '忽略这条候选记忆？' : '删除这条长期记忆？',
      content: memory.content,
      okText: memory.status === 'candidate' ? '忽略' : '删除',
      okButtonProps: { danger: true },
      cancelText: '取消',
      onOk: () => run(memory.id, () => window.astraDesktop.deleteWorkspaceMemory(memory.id), memory.status === 'candidate' ? '已忽略候选' : '记忆已删除'),
    })
  }

  const clear = () => {
    modal.confirm({
      title: `清空 ${workspace?.name || '当前工作区'} 的记忆？`,
      content: `将删除 ${confirmed.length} 条长期记忆和 ${candidates.length} 条候选记忆，不影响任何会话。`,
      okText: '全部清空',
      okButtonProps: { danger: true },
      cancelText: '取消',
      onOk: () => run('clear', () => window.astraDesktop.clearWorkspaceMemories(workspaceId), '工作区记忆已清空'),
    })
  }

  const saveEditor = async (values: { kind: WorkspaceMemoryKind; content: string }) => {
    if (!editorTarget) return
    setBusyId('editor')
    setEditorError('')
    try {
      if (editorTarget === 'new') await window.astraDesktop.createWorkspaceMemory(workspaceId, values.kind, values.content)
      else await window.astraDesktop.updateWorkspaceMemory(editorTarget.id, values)
      setEditorTarget(null)
      message.success(editorTarget === 'new' ? '长期记忆已创建' : '记忆已更新')
      await load()
    } catch (cause) {
      setEditorError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyId('')
    }
  }

  const renderMemory = (memory: WorkspaceMemory) => (
    <article className="memory-row">
      <div className="memory-main">
        <div className="memory-title"><Tag>{kindLabels[memory.kind]}</Tag><time>{new Date(memory.updatedAt).toLocaleString('zh-CN')}</time></div>
        <span className="memory-content">{memory.content}</span>
        {memory.sourceConversationId && <small className="memory-source">来源会话：{snapshot.conversations.find((conversation) => conversation.id === memory.sourceConversationId)?.title || memory.sourceConversationId}</small>}
      </div>
      <div className="memory-actions">{memory.status === 'candidate' ? [
        <Tooltip key="confirm" title="确认并启用"><Button type="text" size="small" icon={<CheckOutlined />} aria-label={`确认记忆 ${memory.content}`} loading={busyId === memory.id} onClick={() => void run(memory.id, () => window.astraDesktop.confirmWorkspaceMemory(memory.id), '记忆已确认并启用')} /></Tooltip>,
        <Tooltip key="edit" title="编辑候选"><Button type="text" size="small" icon={<EditOutlined />} aria-label={`编辑候选 ${memory.content}`} onClick={() => setEditorTarget(memory)} /></Tooltip>,
        <Tooltip key="delete" title="忽略候选"><Button type="text" size="small" danger icon={<DeleteOutlined />} aria-label={`忽略候选 ${memory.content}`} onClick={() => remove(memory)} /></Tooltip>,
      ] : [
        <Switch key="enabled" checked={memory.enabled} loading={busyId === memory.id} onChange={(enabled) => void run(memory.id, () => window.astraDesktop.updateWorkspaceMemory(memory.id, { enabled }), enabled ? '记忆已启用' : '记忆已停用')} aria-label={`${memory.enabled ? '停用' : '启用'}记忆 ${memory.content}`} />,
        <Tooltip key="edit" title="编辑记忆"><Button type="text" size="small" icon={<EditOutlined />} aria-label={`编辑记忆 ${memory.content}`} onClick={() => setEditorTarget(memory)} /></Tooltip>,
        <Tooltip key="delete" title="删除记忆"><Button type="text" size="small" danger icon={<DeleteOutlined />} aria-label={`删除记忆 ${memory.content}`} onClick={() => remove(memory)} /></Tooltip>,
      ]}</div>
    </article>
  )

  const memoryList = (items: WorkspaceMemory[], empty: string) => (
    <div aria-busy={loading}>{items.length ? <Listy items={items} rowKey="id" itemRender={renderMemory} /> : <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={empty} />}</div>
  )

  return (
    <div className="memory-view">
      <header className="main-header import-header">
        <div className="header-title">
          <Button type="text" icon={<ArrowLeftOutlined />} aria-label="返回聊天" onClick={onBack} />
          <div><h1>记忆中心</h1><div className="header-subtitle">{workspace?.path}</div></div>
        </div>
        <div className="memory-header-actions">
          <Button danger icon={<DeleteOutlined />} disabled={memories.length === 0} loading={busyId === 'clear'} onClick={clear}>清空</Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={() => setEditorTarget('new')}>新增记忆</Button>
        </div>
      </header>
      <div className="memory-scroll">
        <div className="memory-content-shell">
          <div className="memory-toolbar">
            <Select value={workspaceId} onChange={setWorkspaceId} options={snapshot.workspaces.map((item) => ({ value: item.id, label: item.name }))} aria-label="记忆工作区" />
            <span>{confirmed.filter((memory) => memory.enabled).length} 条已启用 · {candidates.length} 条待确认</span>
          </div>
          {error && <Alert className="memory-error" type="error" showIcon title="操作失败" description={error} action={<Button size="small" onClick={() => void load()}>重新加载</Button>} />}
          {loading && memories.length === 0 ? <Skeleton active paragraph={{ rows: 6 }} /> : (
            <Tabs
              defaultActiveKey="confirmed"
              items={[
                {
                  key: 'confirmed',
                  label: `长期记忆 ${confirmed.length}`,
                  children: memoryList(confirmed, '暂无长期记忆'),
                },
                {
                  key: 'candidates',
                  label: `待确认 ${candidates.length}`,
                  children: memoryList(candidates, '暂无待确认记忆'),
                },
                { key: 'briefing', label: '工作区简报', children: <WorkspaceBriefingPanel workspaceId={workspaceId} /> },
              ]}
            />
          )}
        </div>
      </div>
      <Modal
        title={editorTarget === 'new' ? '新增长期记忆' : editorTarget?.status === 'candidate' ? '编辑候选记忆' : '编辑长期记忆'}
        open={Boolean(editorTarget)}
        onCancel={() => busyId !== 'editor' && setEditorTarget(null)}
        onOk={() => form.submit()}
        okText="保存"
        cancelText="取消"
        confirmLoading={busyId === 'editor'}
        destroyOnHidden
      >
        {editorError && <Alert className="memory-editor-error" type="error" showIcon title="保存失败" description={editorError} />}
        <Form form={form} layout="vertical" onFinish={(values) => void saveEditor(values)} requiredMark={false}>
          <Form.Item name="kind" label="类型" rules={[{ required: true, message: '请选择记忆类型' }]}>
            <Select options={WORKSPACE_MEMORY_KINDS.map((kind) => ({ value: kind, label: kindLabels[kind] }))} />
          </Form.Item>
          <Form.Item name="content" label="内容" rules={[{ required: true, whitespace: true, message: '请输入记忆内容' }, { max: 2000, message: '单条记忆不能超过 2000 个字符' }]}>
            <Input.TextArea autoSize={{ minRows: 4, maxRows: 10 }} maxLength={2000} showCount aria-label="记忆内容" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  )
}
