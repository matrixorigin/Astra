import { FolderOutlined } from '@ant-design/icons'
import type { Workspace } from '@shared/types'

type WorkspaceIconProps = {
  workspace: Pick<Workspace, 'emoji' | 'color' | 'shape'>
  size?: 'list' | 'composer' | 'preview'
}

export function WorkspaceIcon({ workspace, size = 'list' }: WorkspaceIconProps) {
  const color = workspace.color || 'terracotta'
  const shape = workspace.shape || 'rounded'
  return (
    <span className={`workspace-icon workspace-icon-${size} workspace-color-${color} workspace-shape-${shape}`} aria-hidden="true">
      <span className="workspace-icon-content">{workspace.emoji || <FolderOutlined />}</span>
    </span>
  )
}
