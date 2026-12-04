import { Children, isValidElement, useEffect, useState, type ReactNode } from 'react'
import { Dropdown, Image, type MenuProps } from 'antd'
import { CopyOutlined, DownloadOutlined, FileTextOutlined, FolderOpenOutlined, GlobalOutlined, LinkOutlined } from '@ant-design/icons'
import ReactMarkdown from 'react-markdown'
import remarkGfm from 'remark-gfm'
import { canCopyDocumentContent, isExternalLink, resolveDocumentPath, type LinkAction, type LinkActionContext } from './links'
import { CodeBlock } from './CodeBlock'

function textContent(node: ReactNode): string {
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  if (Array.isArray(node)) return node.map(textContent).join('')
  if (isValidElement<{ children?: ReactNode }>(node)) return textContent(node.props.children)
  return ''
}

export function MarkdownContent({
  content,
  onOpenLink,
  baseDirectory = '',
  onLinkAction,
}: {
  content: string
  onOpenLink: (href: string) => void
  baseDirectory?: string
  onLinkAction?: (action: LinkAction, context: LinkActionContext) => void
}) {
  const [openLinkKey, setOpenLinkKey] = useState<string | null>(null)
  const restoreFocus = (linkKey: string) => {
    const encoded = encodeURIComponent(linkKey)
    requestAnimationFrame(() => {
      const target = [...document.querySelectorAll<HTMLAnchorElement>('a[data-link-key]')]
        .find((link) => link.dataset.linkKey === encoded)
      target?.focus()
    })
  }
  useEffect(() => {
    if (!openLinkKey) return
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      event.preventDefault()
      event.stopPropagation()
      setOpenLinkKey(null)
      restoreFocus(openLinkKey)
    }
    document.addEventListener('keydown', closeOnEscape, true)
    return () => document.removeEventListener('keydown', closeOnEscape, true)
  }, [openLinkKey])
  return (
    <div className="markdown-body">
      <ReactMarkdown
        remarkPlugins={[remarkGfm]}
        components={{
          pre: ({ children }) => {
            const child = Children.toArray(children)[0]
            if (!isValidElement<{ className?: string; children?: ReactNode }>(child)) return <pre>{children}</pre>
            const language = /language-([\w-]+)/.exec(child.props.className || '')?.[1] || ''
            return <CodeBlock code={textContent(child.props.children).replace(/\n$/, '')} language={language} />
          },
          p: ({ children }) => {
            const content = Children.toArray(children)
            if (content.length === 1 && isValidElement(content[0]) && content[0].type === 'img') {
              return <div className="markdown-image-paragraph">{children}</div>
            }
            return <p>{children}</p>
          },
          img: ({ src, alt }) => typeof src === 'string' ? (
            <Image rootClassName="markdown-image" src={src} alt={alt || '消息图片'} preview={{ destroyOnClose: true }} />
          ) : null,
          a: ({ href, children, node }) => {
            if (!href || !onLinkAction) {
              return <a href={href} onClick={(event) => {
                if (!href) return
                event.preventDefault()
                onOpenLink(href)
              }}>{children}</a>
            }
            const external = isExternalLink(href)
            const filePath = external ? null : resolveDocumentPath(href, baseDirectory)
            const linkKey = `${href}:${node?.position?.start?.offset ?? 0}`
            const items: MenuProps['items'] = external ? [
              { key: 'open-external', label: '打开链接', icon: <GlobalOutlined /> },
              { key: 'open-embedded', label: '在内置浏览器中打开', icon: <GlobalOutlined /> },
              { key: 'copy-link', label: '复制链接地址', icon: <LinkOutlined /> },
            ] : [
              { key: 'open-file', label: '打开文件', icon: <FileTextOutlined />, disabled: !filePath },
              { key: 'preview-app', label: '在 Preview 中打开', icon: <FileTextOutlined />, disabled: !filePath },
              { key: 'open-with', label: '打开方式', children: [{ key: 'choose-application', label: '选择应用…', disabled: !filePath }] },
              { key: 'save-as', label: '另存为…', icon: <DownloadOutlined />, disabled: !filePath },
              { key: 'copy-path', label: '复制路径', icon: <CopyOutlined /> },
              { key: 'copy-content', label: '复制文件内容', icon: <CopyOutlined />, disabled: !filePath || !canCopyDocumentContent(filePath) },
              { key: 'reveal', label: '在 Finder 中显示', icon: <FolderOpenOutlined />, disabled: !filePath },
            ]
            return (
              <Dropdown
                open={openLinkKey === linkKey}
                onOpenChange={(open) => {
                  if (!open && openLinkKey === linkKey) {
                    setOpenLinkKey(null)
                    restoreFocus(linkKey)
                    return
                  }
                  setOpenLinkKey((current) => open ? linkKey : current === linkKey ? null : current)
                }}
                trigger={['contextMenu']}
                destroyOnHidden
                classNames={{ root: 'markdown-link-menu-overlay' }}
                menu={{ items, onClick: ({ key }) => {
                  setOpenLinkKey(null)
                  onLinkAction(key as LinkAction, { href, filePath })
                } }}
              >
                <a
                  href={href}
                  data-link-key={encodeURIComponent(linkKey)}
                  aria-haspopup="menu"
                  aria-expanded={openLinkKey === linkKey}
                  onClick={(event) => {
                    event.preventDefault()
                    onOpenLink(href)
                  }}
                  onContextMenu={(event) => {
                    event.preventDefault()
                    setOpenLinkKey(linkKey)
                  }}
                  onKeyDown={(event) => {
                    if (event.shiftKey && event.key === 'F10') {
                      event.preventDefault()
                      setOpenLinkKey(linkKey)
                    }
                  }}
                >
                  {children}
                </a>
              </Dropdown>
            )
          },
        }}
      >
        {content}
      </ReactMarkdown>
    </div>
  )
}
