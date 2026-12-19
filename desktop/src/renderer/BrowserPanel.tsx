import { useEffect, useRef, useState } from 'react'
import { Button, Input, Tooltip } from 'antd'
import { ArrowLeftOutlined, ArrowRightOutlined, CloseOutlined, GlobalOutlined, LockOutlined, ReloadOutlined, StopOutlined } from '@ant-design/icons'
import type { BrowserSnapshot } from '@shared/types'

const EMPTY_BROWSER: BrowserSnapshot = {
  url: '',
  title: '',
  loading: false,
  canGoBack: false,
  canGoForward: false,
  error: '',
}

/** Used by the chat workspace to show and control the isolated embedded browser. */
export function BrowserPanel({ onClose }: { onClose: () => void }) {
  // Navigation events arrive asynchronously from the main-process WebContentsView.
  const [browser, setBrowser] = useState<BrowserSnapshot>(EMPTY_BROWSER)
  // The address field remains editable while navigation events update the page.
  const [address, setAddress] = useState('')
  const viewportRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    const unsubscribe = window.astraDesktop.onBrowserState(setBrowser)
    void window.astraDesktop.browser.open().then(setBrowser).catch((error: unknown) => {
      setBrowser((current) => ({ ...current, error: error instanceof Error ? error.message : String(error) }))
    })
    return () => {
      unsubscribe()
      void window.astraDesktop.browser.close()
    }
  }, [])

  useEffect(() => setAddress(browser.url), [browser.url])

  useEffect(() => {
    const viewport = viewportRef.current
    if (!viewport) return
    const resize = () => {
      const bounds = viewport.getBoundingClientRect()
      void window.astraDesktop.browser.resize({
        x: bounds.left,
        y: bounds.top,
        width: bounds.width,
        height: bounds.height,
      })
    }
    resize()
    const observer = new ResizeObserver(resize)
    observer.observe(viewport)
    window.addEventListener('resize', resize)
    return () => {
      observer.disconnect()
      window.removeEventListener('resize', resize)
    }
  }, [])

  const run = (action: () => Promise<unknown>) => {
    void action().catch((error: unknown) => {
      setBrowser((current) => ({ ...current, error: error instanceof Error ? error.message : String(error) }))
    })
  }

  return (
    <section className="browser-panel" aria-label="内置浏览器">
      <div className="browser-toolbar">
        <div className="browser-nav">
          <Tooltip title="后退"><Button type="text" size="small" icon={<ArrowLeftOutlined />} disabled={!browser.canGoBack} onClick={() => run(() => window.astraDesktop.browser.back())} aria-label="浏览器后退" /></Tooltip>
          <Tooltip title="前进"><Button type="text" size="small" icon={<ArrowRightOutlined />} disabled={!browser.canGoForward} onClick={() => run(() => window.astraDesktop.browser.forward())} aria-label="浏览器前进" /></Tooltip>
          <Tooltip title={browser.loading ? '停止加载' : '刷新'}>
            <Button type="text" size="small" icon={browser.loading ? <StopOutlined /> : <ReloadOutlined />} onClick={() => run(() => browser.loading ? window.astraDesktop.browser.stop() : window.astraDesktop.browser.reload())} aria-label={browser.loading ? '停止加载' : '刷新页面'} />
          </Tooltip>
        </div>
        <Input
          size="small"
          value={address}
          onChange={(event) => setAddress(event.target.value)}
          onPressEnter={() => run(() => window.astraDesktop.browser.navigate(address))}
          prefix={browser.url.startsWith('https://') ? <LockOutlined /> : <GlobalOutlined />}
          placeholder="输入网址"
          aria-label="浏览器地址"
          className="browser-address"
        />
        <Tooltip title="关闭浏览器"><Button type="text" size="small" icon={<CloseOutlined />} onClick={onClose} aria-label="关闭浏览器" /></Tooltip>
      </div>
      <div className="browser-caption"><GlobalOutlined /><span>{browser.title || '内置浏览器'}</span><span>{browser.loading ? '加载中…' : '独立配置'}</span></div>
      {browser.error && <div className="browser-error" role="alert">{browser.error}</div>}
      <div className="browser-viewport" ref={viewportRef} aria-label="浏览器页面" />
    </section>
  )
}
