import { MessageOutlined, StarFilled, StarOutlined } from '@ant-design/icons'
import { Modal } from 'antd'
import { AstraMark } from './AstraMark'
import { WorkspaceIcon } from './WorkspaceIcon'
import { AUTHOR_SIGNATURE, DISCOVERY_DETAILS, DISCOVERY_IDS, type DiscoveryId, type WycccMomentState } from './wyccc-secrets'

export function WycccObservatory({ open, discovered, onClose, onAuthorEcho }: {
  open: boolean
  discovered: ReadonlySet<DiscoveryId>
  onClose: () => void
  onAuthorEcho: () => void
}) {
  const complete = DISCOVERY_IDS.every((id) => discovered.has(id))
  return (
    <Modal
      title={<span><StarFilled /> 观星台</span>}
      open={open}
      onCancel={onClose}
      footer={null}
      width={440}
      className="wyccc-observatory"
      destroyOnHidden
    >
      <div className="wyccc-observatory-intro">
        <strong>你找到了 wyccc 藏起来的一颗星。</strong>
        <p>不赶进度的时候，也记得看看星星。</p>
      </div>
      <div className="wyccc-discovery-list" aria-label="彩蛋发现进度">
        {DISCOVERY_IDS.map((id) => {
          const found = discovered.has(id)
          const detail = DISCOVERY_DETAILS[id]
          return (
            <div className={`wyccc-discovery-row ${found ? 'is-found' : ''}`} key={id} data-discovery-id={id}>
              {found ? <StarFilled aria-label="已发现" /> : <StarOutlined aria-label="未发现" />}
              <span>{found ? detail.title : detail.hint}</span>
            </div>
          )
        })}
      </div>
      {complete && (
        <div className="wyccc-complete">
          <span>星图完整了。<br />最后一颗星，是找到它们的你。</span>
          <button type="button" className="wyccc-signature" aria-label="点亮作者签名" onClick={onAuthorEcho}>wyccc</button>
        </div>
      )}
      <div className="wyccc-author">Crafted by wyccc</div>
    </Modal>
  )
}

export function WycccMoment({ moment }: { moment: WycccMomentState | null }) {
  if (!moment) return null
  return (
    <div className="wyccc-moment" role="status" aria-live="polite">
      <div className="wyccc-moment-content">
        {moment.type === 'ignition' && (
          <>
            <div className="wyccc-ignition-icon"><WorkspaceIcon workspace={moment.workspace} size="preview" /></div>
            <span>✦ 已点火</span>
          </>
        )}
        {moment.type === 'handshake' && (
          <>
            <div className="wyccc-handshake-icons"><MessageOutlined /><StarFilled /><MessageOutlined /></div>
            <span>✦ 协作默契 +1</span>
          </>
        )}
        {moment.type === 'signature' && (
          <>
            <div className="wyccc-name-code" aria-hidden="true">
              {AUTHOR_SIGNATURE.split('').map((letter, index) => <span key={`${letter}-${index}`}>{letter}</span>)}
            </div>
            <span>暗号收到，作者在此。</span>
          </>
        )}
        {moment.type === 'note' && (
          <>
            <div className="wyccc-note-mark"><AstraMark size={30} /></div>
            <span>{moment.text}</span>
          </>
        )}
      </div>
    </div>
  )
}

export function BuildFossil({ open, onClose, build, cliVersion }: {
  open: boolean
  onClose: () => void
  build?: { commit: string; time: string; appVersion: string }
  cliVersion: string
}) {
  return (
    <Modal title={<span><StarFilled /> 版本化石</span>} open={open} onCancel={onClose} footer={null} width={440} destroyOnHidden>
      <div className="wyccc-fossil">
        <div><span>Astra Desktop</span><strong>{build?.appVersion || '0.1.0'}</strong></div>
        <div><span>Astra CLI</span><strong>{cliVersion || '未检测到'}</strong></div>
        <div><span>Commit</span><strong>{build?.commit || 'local'}</strong></div>
        <div><span>构建时间</span><strong>{build?.time ? new Date(build.time).toLocaleString('zh-CN') : '本地开发构建'}</strong></div>
        <p>Crafted by wyccc</p>
      </div>
    </Modal>
  )
}
