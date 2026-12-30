import { describe, expect, it } from 'vitest'
import { attachmentProtocolUrl, parseFileDataUrl, parseImageDataUrl, sanitizeAttachmentName, withFilePrompt } from '../src/main/file-policy'

const PNG = 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9Z9ZkAAAAASUVORK5CYII='

describe('file policy', () => {
  it('accepts a valid PNG data URL', () => {
    const image = parseImageDataUrl(PNG)
    expect(image.mimeType).toBe('image/png')
    expect(image.extension).toBe('png')
    expect(image.buffer.length).toBeGreaterThan(8)
  })

  it('rejects mismatched content and unsupported formats', () => {
    expect(() => parseImageDataUrl('data:image/png;base64,' + Buffer.from('not an image').toString('base64'))).toThrow('内容与格式不匹配')
    expect(() => parseImageDataUrl('data:image/svg+xml;base64,PHN2Zz48L3N2Zz4=')).toThrow('仅支持')
  })

  it('accepts text and PDF files with size validation', () => {
    const text = Buffer.from('FILE_UPLOAD_OK')
    const textFile = parseFileDataUrl({ name: 'notes.txt', mimeType: 'text/plain', size: text.length, dataUrl: `data:text/plain;base64,${text.toString('base64')}` })
    expect(textFile.kind).toBe('text')
    expect(textFile.buffer.toString('utf8')).toBe('FILE_UPLOAD_OK')
    const pdf = Buffer.from('%PDF-1.4\n%test')
    const pdfFile = parseFileDataUrl({ name: 'guide.pdf', mimeType: 'application/pdf', size: pdf.length, dataUrl: `data:application/pdf;base64,${pdf.toString('base64')}` })
    expect(pdfFile.kind).toBe('document')
    expect(pdfFile.extension).toBe('pdf')
    expect(() => parseFileDataUrl({ name: 'notes.txt', mimeType: 'text/plain', size: text.length + 1, dataUrl: `data:text/plain;base64,${text.toString('base64')}` })).toThrow('大小校验失败')
  })

  it('keeps protocol URLs inside the image host and strips path components', () => {
    expect(attachmentProtocolUrl('abc.png')).toBe('astra-attachment://image/abc.png')
    expect(sanitizeAttachmentName('../../private/photo.png')).toBe('photo.png')
  })

  it('adds app-owned paths to the model prompt', () => {
    const prompt = withFilePrompt('看看这个文件', [{ id: '1', name: 'a.txt', mimeType: 'text/plain', size: 10, path: '/app/attachments/a.txt', kind: 'text' }])
    expect(prompt).toContain('Read 工具')
    expect(prompt).toContain('/app/attachments/a.txt')
  })

  it('prefers extracted document content when it is available', () => {
    const prompt = withFilePrompt('文件写了什么', [{ id: '1', name: 'a.txt', mimeType: 'text/plain', size: 10, path: '/app/attachments/a.txt', kind: 'text', extractedText: 'FILE_UPLOAD_OK' }])
    expect(prompt).toContain('FILE_UPLOAD_OK')
    expect(prompt).toContain('本机已提取')
    expect(prompt).toContain('不要调用 Read')
    expect(prompt).not.toContain('请使用 Read 工具')
  })

  it('prefers local Vision analysis when image text is available', () => {
    const prompt = withFilePrompt('图中写了什么', [{ id: '1', name: 'a.png', mimeType: 'image/png', size: 10, path: '/app/attachments/a.png', kind: 'image', url: 'astra-attachment://image/a.png', extractedText: 'ASTRA VISION OK', imageLabels: ['text', 'font'] }])
    expect(prompt).toContain('ASTRA VISION OK')
    expect(prompt).toContain('本机已提取')
    expect(prompt).toContain('不要调用 Read')
    expect(prompt).not.toContain('请使用 Read 工具')
  })
})
