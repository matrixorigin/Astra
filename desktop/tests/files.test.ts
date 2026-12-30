import { describe, expect, it } from 'vitest'
import { classifyFile, formatFileSize, maxBytesForFile } from '../src/shared/files'

describe('shared file classification', () => {
  it('classifies common documents, code and images', () => {
    expect(classifyFile('report.pdf', '')?.kind).toBe('document')
    expect(classifyFile('table.xlsx', 'application/octet-stream')?.kind).toBe('document')
    expect(classifyFile('main.ts', '')?.kind).toBe('text')
    expect(classifyFile('photo.jpeg', '')?.kind).toBe('image')
    expect(classifyFile('archive.zip', 'application/zip')).toBeNull()
  })

  it('applies image and document size limits', () => {
    expect(maxBytesForFile('photo.png')).toBe(5 * 1024 * 1024)
    expect(maxBytesForFile('report.pdf')).toBe(20 * 1024 * 1024)
    expect(formatFileSize(1536)).toBe('1.5 KB')
  })
})
