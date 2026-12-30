import { useEffect, useState } from 'react'
import { Alert, Button, Input, Modal } from 'antd'
import { SendOutlined } from '@ant-design/icons'
import type { CollaborationTask, Conversation } from '@shared/types'

export function ConversationDispatchModal({
  origin,
  target,
  onClose,
  onDispatched,
}: {
  origin: Conversation
  target: Conversation | null
  onClose: () => void
  onDispatched: (task: CollaborationTask) => void
}) {
  const [instruction, setInstruction] = useState('')
  const [dispatching, setDispatching] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    setInstruction('')
    setError('')
  }, [target?.id])

  const submit = async () => {
    if (!target || !instruction.trim() || dispatching) return
    setDispatching(true)
    setError('')
    try {
      const task = await window.astraDesktop.dispatchConversationInstruction(origin.id, target.id, instruction.trim())
      if (task.status === 'failed') {
        setError(task.error || '派发失败，请检查目标对话后重试。')
        return
      }
      onDispatched(task)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setDispatching(false)
    }
  }

  return (
    <Modal
      title={<span><SendOutlined /> 派发协作任务</span>}
      open={Boolean(target)}
      onCancel={() => !dispatching && onClose()}
      width={560}
      destroyOnHidden
      footer={[
        <Button key="cancel" disabled={dispatching} onClick={onClose}>取消</Button>,
        <Button key="submit" type="primary" icon={<SendOutlined />} loading={dispatching} disabled={!instruction.trim()} onClick={() => void submit()}>
          派发任务
        </Button>,
      ]}
    >
      {target && (
        <div className="dispatch-editor">
          <div className="dispatch-route">
            <span>来源<strong title={origin.title}>{origin.title}</strong></span>
            <span>目标<strong title={target.title}>{target.title}</strong></span>
          </div>
          {error && <Alert type="error" showIcon title="派发失败" description={error} />}
          <Input.TextArea
            autoFocus
            aria-label="协作任务内容"
            value={instruction}
            onChange={(event) => setInstruction(event.target.value)}
            autoSize={{ minRows: 5, maxRows: 12 }}
            maxLength={12_000}
            placeholder="输入需要目标对话完成的任务"
          />
          <div className="dispatch-note">目标忙碌时会排队，结果将回传到来源对话。</div>
        </div>
      )}
    </Modal>
  )
}
