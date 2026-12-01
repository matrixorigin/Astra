import { execFile } from 'node:child_process'
import { access, mkdir, readFile, writeFile } from 'node:fs/promises'
import { constants } from 'node:fs'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'

const execFileAsync = promisify(execFile)
const PDF_SOURCE = `
import Foundation
import PDFKit
import AppKit
import Vision

struct Output: Codable {
  let text: String
  let pages: Int
}

let url = URL(fileURLWithPath: CommandLine.arguments[1])
guard let document = PDFDocument(url: url) else { exit(2) }
var sections: [String] = []
let limit = min(document.pageCount, 40)
for index in 0..<limit {
  guard let page = document.page(at: index) else { continue }
  let image = page.thumbnail(of: CGSize(width: 1400, height: 2000), for: .mediaBox)
  var content = page.string?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
  if content.isEmpty,
     let data = image.tiffRepresentation,
     let source = NSBitmapImageRep(data: data),
     let cgImage = source.cgImage {
    let request = VNRecognizeTextRequest()
    request.recognitionLevel = .fast
    request.usesLanguageCorrection = false
    let handler = VNImageRequestHandler(cgImage: cgImage)
    try? handler.perform([request])
    content = (request.results ?? []).compactMap { $0.topCandidates(1).first?.string }.joined(separator: "\\n")
  }
  if !content.isEmpty { sections.append("--- 第 \\(index + 1) 页 ---\\n\\(content)") }
}
if document.pageCount > limit { sections.append("[仅提取前 \\(limit) 页，共 \\(document.pageCount) 页]") }
let output = try JSONEncoder().encode(Output(text: sections.joined(separator: "\\n\\n"), pages: document.pageCount))
print(String(decoding: output, as: UTF8.self))
`

const OFFICE_SCRIPT = `
import sys, zipfile, re
import xml.etree.ElementTree as ET

path, kind = sys.argv[1], sys.argv[2]
output = []
with zipfile.ZipFile(path) as archive:
    if kind == 'xlsx':
        shared = []
        if 'xl/sharedStrings.xml' in archive.namelist():
            root = ET.fromstring(archive.read('xl/sharedStrings.xml'))
            shared = [''.join(node.itertext()) for node in root]
        sheets = sorted((name for name in archive.namelist() if re.fullmatch(r'xl/worksheets/sheet\\d+\\.xml', name)), key=lambda name: int(re.search(r'\\d+', name).group()))
        for sheet_index, name in enumerate(sheets, 1):
            root = ET.fromstring(archive.read(name))
            rows = []
            for row in root.iter('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}row'):
                values = []
                for cell in row.iter('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}c'):
                    value = ''
                    if cell.get('t') == 'inlineStr':
                        value = ''.join(cell.itertext())
                    else:
                        node = cell.find('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}v')
                        if node is not None and node.text:
                            value = shared[int(node.text)] if cell.get('t') == 's' and int(node.text) < len(shared) else node.text
                    values.append(value)
                if any(values):
                    rows.append('\\t'.join(values))
                if len(rows) >= 2000:
                    break
            output.append(f'=== Sheet {sheet_index} ===\\n' + '\\n'.join(rows))
    else:
        slides = sorted((name for name in archive.namelist() if re.fullmatch(r'ppt/slides/slide\\d+\\.xml', name)), key=lambda name: int(re.search(r'\\d+', name).group()))
        for slide_index, name in enumerate(slides, 1):
            root = ET.fromstring(archive.read(name))
            texts = [node.text or '' for node in root.iter('{http://schemas.openxmlformats.org/drawingml/2006/main}t')]
            output.append(f'=== Slide {slide_index} ===\\n' + '\\n'.join(text for text in texts if text))
print('\\n\\n'.join(output))
`

let pdfHelperPromise: Promise<string | null> | null = null

async function ensurePdfHelper(): Promise<string | null> {
  if (pdfHelperPromise) return pdfHelperPromise
  pdfHelperPromise = compilePdfHelper().catch(() => null)
  return pdfHelperPromise
}

async function compilePdfHelper(): Promise<string> {
  const directory = path.join(app.getPath('userData'), 'bin')
  const sourcePath = path.join(directory, 'astra-pdf-reader.swift')
  const binaryPath = path.join(directory, 'astra-pdf-reader')
  try {
    await access(binaryPath, constants.X_OK)
    return binaryPath
  } catch {
    await mkdir(directory, { recursive: true })
    await writeFile(sourcePath, PDF_SOURCE, 'utf8')
    await execFileAsync('/usr/bin/swiftc', ['-O', '-o', binaryPath, sourcePath], { timeout: 90_000 })
    return binaryPath
  }
}

export type DocumentAnalysis = {
  extractedText: string
  pageCount?: number
}

export async function analyzeDocument(filePath: string, extension: string): Promise<DocumentAnalysis> {
  try {
    if (extension === 'pdf') {
      const helper = await ensurePdfHelper()
      if (!helper) return { extractedText: '' }
      const { stdout } = await execFileAsync(helper, [filePath], { timeout: 120_000, maxBuffer: 8 * 1024 * 1024 })
      const result = JSON.parse(stdout) as { text?: unknown; pages?: unknown }
      return {
        extractedText: typeof result.text === 'string' ? result.text.slice(0, 100_000) : '',
        pageCount: typeof result.pages === 'number' ? result.pages : undefined,
      }
    }
    if (['doc', 'docx', 'rtf', 'odt'].includes(extension)) {
      const { stdout } = await execFileAsync('/usr/bin/textutil', ['-convert', 'txt', '-stdout', filePath], { timeout: 60_000, maxBuffer: 8 * 1024 * 1024 })
      return { extractedText: stdout.slice(0, 100_000) }
    }
    if (['xlsx', 'pptx'].includes(extension)) {
      const { stdout } = await execFileAsync('/usr/bin/python3', ['-c', OFFICE_SCRIPT, filePath, extension], { timeout: 60_000, maxBuffer: 8 * 1024 * 1024 })
      return { extractedText: stdout.slice(0, 100_000) }
    }
    const buffer = await readFile(filePath)
    return { extractedText: buffer.subarray(0, 100_000).toString('utf8') }
  } catch {
    return { extractedText: '' }
  }
}
