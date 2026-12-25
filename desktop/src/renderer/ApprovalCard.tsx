import { Button } from 'antd'
import { SafetyCertificateOutlined } from '@ant-design/icons'
import type { Approval } from '@shared/types'

interface Props {
  approval: Approval
  busy: boolean
  onRespond: (decision: 'allow_once' | 'always' | 'deny') => void
}

export function ApprovalCard({ approval, busy, onRespond }: Props) {
  return (
    <section className="approval-card" aria-label="工具执行审批" id={`approval-${approval.id}`} data-approval-id={approval.id}>
      <div className="approval-heading">
        <SafetyCertificateOutlined />
        <strong>Astra 请求使用工具</strong>
      </div>
      <div className="approval-title">{approval.header || approval.tool}</div>
      {approval.scheduledRunId && <div className="approval-scheduled-context">定时任务 · 仅允许单次批准或拒绝</div>}
      {approval.detail && <div className="approval-detail">{approval.detail}</div>}
      <div className="approval-reason">{approval.reason}</div>
      <pre className="approval-args">{JSON.stringify(approval.args, null, 2)}</pre>
      <div className="approval-actions">
        <Button danger disabled={busy} onClick={() => onRespond('deny')}>拒绝</Button>
        <Button disabled={busy} onClick={() => onRespond('allow_once')}>仅允许本次</Button>
        {!approval.scheduledRunId && <Button type="primary" disabled={busy} onClick={() => onRespond('always')}>始终允许</Button>}
      </div>
    </section>
  )
}
