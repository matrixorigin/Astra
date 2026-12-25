import { useState } from 'react'
import { App as AntApp, Button, Tooltip } from 'antd'
import { CheckOutlined, CopyOutlined } from '@ant-design/icons'
import { diffLineKind } from './code-block-utils'

export function CodeBlock({ code, language = '', className = '' }: { code: string; language?: string; className?: string }) {
  const { message } = AntApp.useApp()
  const [copied, setCopied] = useState(false)
  const normalizedLanguage = language.toLowerCase()
  const isDiff = normalizedLanguage === 'diff' || normalizedLanguage === 'patch'

  const copy = async () => {
    try {
      await window.astraDesktop.writeClipboard(code)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1600)
    } catch (error) {
      message.error(error instanceof Error ? error.message : String(error))
    }
  }

  return (
    <div className={`code-block${isDiff ? ' is-diff' : ''}${className ? ` ${className}` : ''}`}>
      <div className="code-block-toolbar">
        <span>{language || 'code'}</span>
        <Tooltip title={copied ? '已复制' : '复制代码'}>
          <Button
            type="text"
            size="small"
            icon={copied ? <CheckOutlined /> : <CopyOutlined />}
            aria-label={copied ? '代码已复制' : '复制代码'}
            onClick={() => void copy()}
          />
        </Tooltip>
      </div>
      <pre className="code-block-content"><code>{isDiff ? code.split('\n').map((line, index) => (
        <span className={`diff-line diff-${diffLineKind(line)}`} key={`${index}:${line}`}>{line || ' '}</span>
      )) : code}</code></pre>
    </div>
  )
}
