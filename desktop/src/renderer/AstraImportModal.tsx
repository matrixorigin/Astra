import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Alert, Button, Checkbox, Empty, Input, Listy, Modal, Skeleton, Tooltip } from 'antd'
import { DownloadOutlined, ReloadOutlined, SearchOutlined } from '@ant-design/icons'
import type { AstraHistoryItem } from '@shared/types'

const statusLabels: Record<AstraHistoryItem['status'], string> = {
  new: '新增',
  update: '更新',
  running: '运行中',
}

export function AstraImportModal({
  open,
  onClose,
  onImported,
}: {
  open: boolean
  onClose: () => void
  onImported: (result: { imported: number; updated: number }) => void
}) {
  const [items, setItems] = useState<AstraHistoryItem[]>([])
  const [selected, setSelected] = useState<string[]>([])
  const [query, setQuery] = useState('')
  const [loading, setLoading] = useState(false)
  const [importing, setImporting] = useState(false)
  const [error, setError] = useState('')
  const requestRef = useRef(0)

  const load = useCallback(async () => {
    const request = ++requestRef.current
    setLoading(true)
    setError('')
    try {
      const next = await window.astraDesktop.listAstraHistory()
      if (request !== requestRef.current) return
      setItems(next)
      setSelected((current) => current.filter((sourcePath) => next.some((item) => item.sourcePath === sourcePath && item.status !== 'running')))
    } catch (cause) {
      if (request === requestRef.current) setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      if (request === requestRef.current) setLoading(false)
    }
  }, [])

  useEffect(() => {
    if (!open) {
      requestRef.current += 1
      return
    }
    setSelected([])
    setItems([])
    setQuery('')
    void load()
  }, [load, open])

  const filtered = useMemo(() => {
    const search = query.trim().toLocaleLowerCase()
    if (!search) return items
    return items.filter((item) => `${item.title}\n${item.preview}\n${item.id}`.toLocaleLowerCase().includes(search))
  }, [items, query])
  const selectablePaths = filtered.filter((item) => item.status !== 'running').map((item) => item.sourcePath)
  const selectedFilteredCount = selectablePaths.filter((sourcePath) => selected.includes(sourcePath)).length

  const toggle = (item: AstraHistoryItem) => {
    if (item.status === 'running' || importing || loading) return
    setSelected((current) => current.includes(item.sourcePath)
      ? current.filter((sourcePath) => sourcePath !== item.sourcePath)
      : [...current, item.sourcePath])
  }

  const importSelected = async () => {
    if (selected.length === 0 || importing) return
    setImporting(true)
    setError('')
    try {
      onImported(await window.astraDesktop.importHistory(selected))
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setImporting(false)
    }
  }

  return (
    <Modal
      title={<span><DownloadOutlined /> 导入 Astra 历史</span>}
      open={open}
      onCancel={() => !importing && onClose()}
      width={760}
      className="reference-modal astra-import-modal"
      closable={!importing}
      keyboard={!importing}
      mask={{ closable: !importing }}
      destroyOnHidden
      footer={[
        <Button key="cancel" disabled={importing} onClick={onClose}>取消</Button>,
        <Button key="import" type="primary" loading={importing} disabled={selected.length === 0} onClick={() => void importSelected()}>
          导入选中{selected.length ? `（${selected.length}）` : ''}
        </Button>,
      ]}
    >
      <div className="reference-controls">
        <Input
          autoFocus
          allowClear
          prefix={<SearchOutlined />}
          value={query}
          disabled={importing}
          onChange={(event) => setQuery(event.target.value)}
          placeholder="搜索标题、消息内容或会话 ID"
          aria-label="搜索可导入的 Astra 会话"
        />
        <Button icon={<ReloadOutlined />} loading={loading} disabled={importing} onClick={() => void load()}>刷新</Button>
      </div>
      {error && <Alert className="reference-error" type="error" showIcon title="Astra 历史操作失败" description={error} />}
      <div className="astra-import-selection">
        <Checkbox
          checked={selectablePaths.length > 0 && selectedFilteredCount === selectablePaths.length}
          indeterminate={selectedFilteredCount > 0 && selectedFilteredCount < selectablePaths.length}
          disabled={importing || loading || selectablePaths.length === 0}
          onChange={(event) => {
            const paths = new Set(selectablePaths)
            setSelected((current) => event.target.checked
              ? [...new Set([...current, ...selectablePaths])]
              : current.filter((sourcePath) => !paths.has(sourcePath)))
          }}
        >全选当前结果</Checkbox>
        <span>已选 {selected.length} 个 · 共 {items.length} 个会话</span>
      </div>
      <div className="reference-results astra-import-results" aria-busy={loading}>
        {loading && items.length === 0 ? <Skeleton active paragraph={{ rows: 5 }} /> : filtered.length === 0 ? (
          !error && <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={query ? '没有匹配的 Astra 会话' : '暂无可导入的 Astra 会话'} />
        ) : (
          <Listy items={filtered} rowKey="sourcePath" itemRender={(item) => (
            <div className={`reference-result-row ${selected.includes(item.sourcePath) ? 'is-selected' : ''} ${item.status === 'running' ? 'is-disabled' : ''}`}>
              <Checkbox
                checked={selected.includes(item.sourcePath)}
                disabled={importing || loading || item.status === 'running'}
                onChange={() => toggle(item)}
                aria-label={`选择导入 ${item.title}`}
              />
              <button type="button" className="reference-result-select" disabled={importing || loading || item.status === 'running'} onClick={() => toggle(item)}>
                <span className="reference-result-title">
                  <Tooltip title={item.title}><strong>{item.title}</strong></Tooltip>
                  <small>{statusLabels[item.status]}</small>
                </span>
                <span className="reference-result-snippet">{item.preview || '暂无消息摘要'}</span>
                <span className="reference-result-meta">{item.messageCount} 条消息 · {new Date(item.updatedAt).toLocaleString('zh-CN')} · {item.id}</span>
              </button>
            </div>
          )} />
        )}
      </div>
    </Modal>
  )
}
