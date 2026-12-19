import { describe, expect, it } from 'vitest'
import { isAllowedBrowserUrl, normalizeBrowserUrl } from '../src/main/browser-policy'

describe('browser policy', () => {
  it('normalizes bare domains and allows HTTP navigation', () => {
    expect(normalizeBrowserUrl('example.com/path?q=1')).toBe('https://example.com/path?q=1')
    expect(normalizeBrowserUrl('http://localhost:3000')).toBe('http://localhost:3000/')
  })

  it('rejects unsafe schemes and embedded credentials', () => {
    expect(() => normalizeBrowserUrl('file:///etc/passwd')).toThrow('只支持 HTTP 和 HTTPS')
    expect(() => normalizeBrowserUrl('javascript:alert(1)')).toThrow('只支持 HTTP 和 HTTPS')
    expect(() => normalizeBrowserUrl('https://user:secret@example.com')).toThrow('不能包含登录凭据')
    expect(isAllowedBrowserUrl('astra-attachment://image/test.png')).toBe(false)
  })
})
