import { useEffect, useState } from 'react'
import { Button, Input, Modal, Radio, Tooltip } from 'antd'
import type { Workspace, WorkspaceColor, WorkspaceMetadataPatch, WorkspaceShape } from '@shared/types'
import { WORKSPACE_COLORS, WORKSPACE_EMOJIS, WORKSPACE_SHAPES } from '@shared/types'
import { WorkspaceIcon } from './WorkspaceIcon'

const colorLabels: Record<WorkspaceColor, string> = {
  terracotta: '陶土色',
  blue: '蓝色',
  green: '绿色',
  gold: '金色',
  purple: '紫色',
  cyan: '青色',
  pink: '粉色',
  slate: '石板色',
}

const shapeLabels: Record<WorkspaceShape, string> = {
  rounded: '圆角',
  circle: '圆形',
  square: '方形',
  diamond: '菱形',
}

type WorkspaceAppearanceModalProps = {
  workspace: Workspace | null
  busy: boolean
  onCancel: () => void
  onSave: (patch: WorkspaceMetadataPatch) => void
}

export function WorkspaceAppearanceModal({ workspace, busy, onCancel, onSave }: WorkspaceAppearanceModalProps) {
  const [emoji, setEmoji] = useState('')
  const [color, setColor] = useState<WorkspaceColor>('terracotta')
  const [shape, setShape] = useState<WorkspaceShape>('rounded')

  useEffect(() => {
    if (!workspace) return
    setEmoji(workspace.emoji || '')
    setColor(workspace.color || 'terracotta')
    setShape(workspace.shape || 'rounded')
  }, [workspace?.id])

  const preview = workspace ? { ...workspace, emoji: emoji || undefined, color, shape } : null
  return (
    <Modal
      title={`设置外观 · ${workspace?.name || '工作区'}`}
      open={Boolean(workspace)}
      onCancel={() => !busy && onCancel()}
      onOk={() => onSave({ emoji: emoji || null, color, shape })}
      okText="保存"
      cancelText="取消"
      confirmLoading={busy}
      width={460}
      wrapClassName="workspace-appearance-modal"
      destroyOnHidden
    >
      {preview && (
        <div className="workspace-appearance-layout">
          <div className="workspace-appearance-preview">
            <WorkspaceIcon workspace={preview} size="preview" />
            <strong>{preview.name}</strong>
            <Tooltip title={preview.path}><span className="workspace-appearance-path">{preview.path}</span></Tooltip>
          </div>
          <div className="workspace-appearance-field">
            <label htmlFor="workspace-emoji">表情</label>
            <Input
              id="workspace-emoji"
              aria-label="工作区表情"
              value={emoji}
              onChange={(event) => setEmoji(event.target.value)}
              placeholder="输入一个表情"
              maxLength={32}
              allowClear
            />
            <div className="workspace-emoji-grid" aria-label="常用表情">
              {WORKSPACE_EMOJIS.map((candidate) => (
                <Button
                  key={candidate}
                  type="text"
                  aria-label={`使用表情 ${candidate}`}
                  aria-pressed={emoji === candidate}
                  className={emoji === candidate ? 'selected' : ''}
                  onClick={() => setEmoji(candidate)}
                >
                  {candidate}
                </Button>
              ))}
            </div>
          </div>
          <div className="workspace-appearance-field">
            <label>形状</label>
            <Radio.Group
              aria-label="工作区形状"
              optionType="button"
              buttonStyle="outline"
              value={shape}
              onChange={(event) => setShape(event.target.value as WorkspaceShape)}
              options={WORKSPACE_SHAPES.map((candidate) => ({ value: candidate, label: shapeLabels[candidate] }))}
              className="workspace-shape-options"
            />
          </div>
          <div className="workspace-appearance-field">
            <label>颜色</label>
            <div className="workspace-color-options" aria-label="工作区颜色">
              {WORKSPACE_COLORS.map((candidate) => (
                <Tooltip key={candidate} title={colorLabels[candidate]}>
                  <Button
                    shape="circle"
                    aria-label={`使用颜色${colorLabels[candidate]}`}
                    aria-pressed={color === candidate}
                    className={`workspace-color-swatch workspace-color-${candidate} ${color === candidate ? 'selected' : ''}`}
                    onClick={() => setColor(candidate)}
                  />
                </Tooltip>
              ))}
            </div>
          </div>
        </div>
      )}
    </Modal>
  )
}
