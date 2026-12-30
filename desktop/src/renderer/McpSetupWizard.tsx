import { useEffect, useMemo, useState } from 'react'
import { Alert, Button, Drawer, Input, Segmented, Select, Steps, Switch } from 'antd'
import type { CapabilityCenterSnapshot, McpCredentialKind, McpScope, McpServerInfo } from '@shared/types'

type WizardTransport = 'stdio' | 'remote'
type AuthMethod = 'token' | 'oauth'

function parseConfig(server: McpServerInfo | null): Record<string, unknown> {
  if (!server) return {}
  try {
    return JSON.parse(server.editableConfig) as Record<string, unknown>
  } catch {
    return {}
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value)
}

export function McpSetupWizard({
  server,
  open,
  onClose,
  onSaved,
}: {
  server: McpServerInfo | null
  open: boolean
  onClose: () => void
  onSaved: (snapshot: CapabilityCenterSnapshot) => Promise<void> | void
}) {
  const initial = useMemo(() => parseConfig(server), [server])
  const [step, setStep] = useState(0)
  const [method, setMethod] = useState<AuthMethod>('token')
  const [name, setName] = useState('')
  const [scope, setScope] = useState<McpScope>('user')
  const [enabled, setEnabled] = useState(true)
  const [transport, setTransport] = useState<WizardTransport>('stdio')
  const [command, setCommand] = useState('')
  const [argsText, setArgsText] = useState('')
  const [url, setUrl] = useState('')
  const [credentialKind, setCredentialKind] = useState<McpCredentialKind>('env')
  const [credentialName, setCredentialName] = useState('API_TOKEN')
  const [credentialPrefix, setCredentialPrefix] = useState('Bearer ')
  const [secret, setSecret] = useState('')
  const [authorizationUrl, setAuthorizationUrl] = useState('')
  const [tokenUrl, setTokenUrl] = useState('')
  const [clientId, setClientId] = useState('')
  const [clientSecret, setClientSecret] = useState('')
  const [oauthScope, setOauthScope] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    if (!open) return
    const remote = typeof initial.url === 'string'
    const env = isRecord(initial.env) ? initial.env : {}
    const headers = isRecord(initial.headers) ? initial.headers : {}
    const credential = typeof initial.auth_token === 'string'
      ? { kind: 'auth_token' as const, name: 'auth_token' }
      : remote && Object.keys(headers).length > 0
        ? { kind: 'header' as const, name: Object.keys(headers)[0] }
        : remote
          ? { kind: 'header' as const, name: 'Authorization' }
          : { kind: 'env' as const, name: Object.keys(env)[0] || 'API_TOKEN' }
    setStep(0)
    setMethod('token')
    setName(server?.name || '')
    setScope(server?.scope || 'user')
    setEnabled(server?.enabled ?? true)
    setTransport(remote ? 'remote' : 'stdio')
    setCommand(typeof initial.command === 'string' ? initial.command : '')
    setArgsText(Array.isArray(initial.args) ? initial.args.filter((item): item is string => typeof item === 'string').join('\n') : '')
    setUrl(typeof initial.url === 'string' ? initial.url : '')
    setCredentialKind(credential.kind)
    setCredentialName(credential.name)
    setCredentialPrefix('Bearer ')
    setSecret('')
    setAuthorizationUrl('')
    setTokenUrl('')
    setClientId('')
    setClientSecret('')
    setOauthScope('')
    setBusy(false)
    setError('')
  }, [open, server, initial])

  const configJson = () => {
    const next = structuredClone(initial)
    if (transport === 'stdio') {
      delete next.url
      delete next.type
      delete next.headers
      delete next.auth_token
      next.command = command.trim()
      next.args = argsText.split(/\r?\n/).map((item) => item.trim()).filter(Boolean)
    } else {
      delete next.command
      delete next.args
      delete next.env
      next.type = typeof initial.type === 'string' ? initial.type : 'streamable_http'
      next.url = url.trim()
    }
    return `${JSON.stringify(next, null, 2)}\n`
  }

  const saveToken = async () => {
    setBusy(true)
    setError('')
    try {
      const snapshot = await window.astraDesktop.configureMcpCredential({
        name: name.trim(),
        scope,
        enabled,
        config: configJson(),
        credential: { kind: credentialKind, name: credentialName.trim(), value: secret, prefix: credentialKind === 'header' ? credentialPrefix : undefined },
      })
      setSecret('')
      await onSaved(snapshot)
      setStep(2)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusy(false)
    }
  }

  const startOAuth = async () => {
    setBusy(true)
    setError('')
    try {
      const snapshot = await window.astraDesktop.startMcpOAuth({
        name: name.trim(),
        scope,
        enabled,
        config: configJson(),
        oauth: { authorizationUrl: authorizationUrl.trim(), tokenUrl: tokenUrl.trim(), clientId: clientId.trim(), clientSecret: clientSecret || undefined, scope: oauthScope.trim() || undefined },
      })
      setClientSecret('')
      await onSaved(snapshot)
      setStep(2)
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusy(false)
    }
  }

  const close = () => {
    if (busy && method === 'oauth') void window.astraDesktop.cancelMcpOAuth(name)
    onClose()
  }

  const connectionReady = Boolean(name.trim() && (transport === 'stdio' ? command.trim() : url.trim()))
  const tokenReady = Boolean(secret.trim() && credentialName.trim())
  const oauthReady = Boolean(authorizationUrl.trim() && tokenUrl.trim() && clientId.trim())

  return (
    <Drawer
      title={server ? `配置 ${server.name}` : 'MCP 配置向导'}
      open={open}
      onClose={close}
      size="min(520px, 100vw)"
      destroyOnHidden
      footer={
        <div className="capability-drawer-footer">
          {step === 1 && <Button disabled={busy} onClick={() => setStep(0)}>上一步</Button>}
          {step < 2 && <Button disabled={busy} onClick={close}>取消</Button>}
          {step === 0 && <Button type="primary" disabled={!connectionReady} onClick={() => setStep(1)}>下一步</Button>}
          {step === 1 && method === 'token' && <Button type="primary" loading={busy} disabled={!tokenReady} onClick={() => void saveToken()}>保存凭据</Button>}
          {step === 1 && method === 'oauth' && <Button type="primary" loading={busy} disabled={!oauthReady} onClick={() => void startOAuth()}>开始浏览器授权</Button>}
          {step === 2 && <Button type="primary" onClick={close}>完成</Button>}
        </div>
      }
    >
      <div className="capability-editor mcp-wizard">
        <Steps
          size="small"
          current={step}
          items={[{ title: '连接信息' }, { title: method === 'oauth' ? 'OAuth 授权' : '访问凭据' }, { title: '完成' }]}
        />
        {error && <Alert type="error" showIcon title="配置失败" description={error} />}
        {step === 0 && (
          <>
            <label>名称<Input value={name} disabled={Boolean(server)} maxLength={64} onChange={(event) => setName(event.target.value)} aria-label="向导 MCP 名称" /></label>
            <label>范围<Select value={scope} disabled={Boolean(server)} options={[{ value: 'project', label: '项目级' }, { value: 'user', label: '用户级' }]} onChange={setScope} aria-label="向导 MCP 范围" /></label>
            <label>连接方式<Segmented block value={transport} options={[{ value: 'stdio', label: '本地命令' }, { value: 'remote', label: '远程服务' }]} onChange={(value) => { setTransport(value as WizardTransport); setCredentialKind(value === 'stdio' ? 'env' : 'header'); setCredentialName(value === 'stdio' ? 'API_TOKEN' : 'Authorization') }} /></label>
            {transport === 'stdio' ? (
              <>
                <label>启动命令<Input value={command} onChange={(event) => setCommand(event.target.value)} placeholder="/absolute/path/to/mcp-server" aria-label="MCP 启动命令" /></label>
                <label>启动参数<Input.TextArea value={argsText} onChange={(event) => setArgsText(event.target.value)} autoSize={{ minRows: 3, maxRows: 6 }} placeholder="每行一个参数，可留空" aria-label="MCP 启动参数" /></label>
              </>
            ) : (
              <label>服务 URL<Input value={url} onChange={(event) => setUrl(event.target.value)} placeholder="https://example.com/mcp" aria-label="MCP 服务 URL" /></label>
            )}
            <div><span>新建对话加载</span><Switch checked={enabled} onChange={setEnabled} aria-label="向导新建对话加载" /></div>
          </>
        )}
        {step === 1 && (
          <>
            <label>认证方式<Segmented block value={method} options={[{ value: 'token', label: 'API Key / Token' }, { value: 'oauth', label: 'OAuth 2.0 + PKCE', disabled: transport === 'stdio' }]} onChange={(value) => setMethod(value as AuthMethod)} /></label>
            {method === 'token' ? (
              <>
                <label>凭据位置<Select value={credentialKind} options={[{ value: 'env', label: '环境变量', disabled: transport !== 'stdio' }, { value: 'header', label: 'HTTP 请求头', disabled: transport !== 'remote' }, { value: 'auth_token', label: 'auth_token 字段', disabled: transport !== 'remote' }]} onChange={(value) => { setCredentialKind(value); setCredentialName(value === 'env' ? 'API_TOKEN' : value === 'header' ? 'Authorization' : 'auth_token') }} aria-label="MCP 凭据位置" /></label>
                <label>字段名称<Input value={credentialName} onChange={(event) => setCredentialName(event.target.value)} aria-label="MCP 凭据字段名称" /></label>
                {credentialKind === 'header' && <label>值前缀<Input value={credentialPrefix} onChange={(event) => setCredentialPrefix(event.target.value)} placeholder="Bearer " aria-label="MCP 凭据前缀" /></label>}
                <label>访问密钥<Input.Password value={secret} onChange={(event) => setSecret(event.target.value)} autoComplete="off" aria-label="MCP 访问密钥" /></label>
                <p>密钥只写入当前用户可读的 0600 MCP 配置。保存后界面只显示“已配置”，不会回显原值。</p>
              </>
            ) : (
              <>
                <label>授权地址<Input value={authorizationUrl} onChange={(event) => setAuthorizationUrl(event.target.value)} placeholder="https://provider.example/oauth/authorize" aria-label="OAuth 授权地址" /></label>
                <label>Token 地址<Input value={tokenUrl} onChange={(event) => setTokenUrl(event.target.value)} placeholder="https://provider.example/oauth/token" aria-label="OAuth Token 地址" /></label>
                <label>Client ID<Input value={clientId} onChange={(event) => setClientId(event.target.value)} aria-label="OAuth Client ID" /></label>
                <label>Client Secret（可选）<Input.Password value={clientSecret} onChange={(event) => setClientSecret(event.target.value)} autoComplete="off" aria-label="OAuth Client Secret" /></label>
                <label>Scope（可选）<Input value={oauthScope} onChange={(event) => setOauthScope(event.target.value)} placeholder="read write" aria-label="OAuth Scope" /></label>
                {busy && <Alert type="info" showIcon title="等待浏览器授权" description="授权完成后会自动交换 Token 并保存；取消向导会关闭本地回调。" />}
              </>
            )}
          </>
        )}
        {step === 2 && <Alert type="success" showIcon title="MCP 配置已完成" description="凭据已保存且不会回显。配置会在新建对话中加载，可返回列表测试连接与读取工具。" />}
      </div>
    </Drawer>
  )
}
