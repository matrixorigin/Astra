const ALLOWED_PROTOCOLS = new Set(['http:', 'https:'])
export const DEFAULT_BROWSER_URL = 'https://www.google.com'

export function normalizeBrowserUrl(value: string): string {
  const input = value.trim()
  if (!input) throw new Error('请输入网址。')
  const candidate = /^[a-z][a-z\d+.-]*:/i.test(input) ? input : `https://${input}`
  let url: URL
  try {
    url = new URL(candidate)
  } catch {
    throw new Error('网址格式不正确。')
  }
  if (!ALLOWED_PROTOCOLS.has(url.protocol)) throw new Error('内置浏览器只支持 HTTP 和 HTTPS 网址。')
  if (url.username || url.password) throw new Error('网址不能包含登录凭据。')
  return url.href
}

export function isAllowedBrowserUrl(value: string): boolean {
  try {
    return ALLOWED_PROTOCOLS.has(new URL(value).protocol)
  } catch {
    return false
  }
}
