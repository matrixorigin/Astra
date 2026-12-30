import { describe, expect, it } from 'vitest'
import { isExternalLink, resolveDocumentPath } from '../src/renderer/links'

describe('chat links', () => {
  it('recognizes HTTP links', () => {
    expect(isExternalLink('https://example.com/docs')).toBe(true)
    expect(isExternalLink('http://example.com')).toBe(true)
    expect(isExternalLink('docs/验收清单.md')).toBe(false)
  })

  it('resolves workspace-relative document links', () => {
    expect(resolveDocumentPath('docs/验收清单.md', '/workspace')).toBe('/workspace/docs/验收清单.md')
    expect(resolveDocumentPath('docs/%E9%AA%8C%E6%94%B6%E6%B8%85%E5%8D%95.md', '/workspace')).toBe('/workspace/docs/验收清单.md')
    expect(resolveDocumentPath('./验收清单.md', '/workspace/')).toBe('/workspace/验收清单.md')
  })

  it('resolves absolute and file URL document links', () => {
    expect(resolveDocumentPath('/workspace/验收清单.md', '/other')).toBe('/workspace/验收清单.md')
    expect(resolveDocumentPath('file:///workspace/%E9%AA%8C%E6%94%B6%E6%B8%85%E5%8D%95.md', '/other')).toBe('/workspace/验收清单.md')
  })

  it('ignores anchors and external links for document preview', () => {
    expect(resolveDocumentPath('#section', '/workspace')).toBeNull()
    expect(resolveDocumentPath('https://example.com', '/workspace')).toBeNull()
  })
})
