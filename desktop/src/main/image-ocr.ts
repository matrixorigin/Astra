import { execFile } from 'node:child_process'
import { access, mkdir, writeFile } from 'node:fs/promises'
import { constants } from 'node:fs'
import path from 'node:path'
import { promisify } from 'node:util'
import { app } from 'electron'

const execFileAsync = promisify(execFile)
const SWIFT_SOURCE = `
import Foundation
import Vision
import AppKit

struct Analysis: Codable {
  let text: [String]
  let labels: [String]
}

let path = CommandLine.arguments[1]
guard let image = NSImage(contentsOfFile: path),
      let data = image.tiffRepresentation,
      let source = NSBitmapImageRep(data: data),
      let cgImage = source.cgImage else {
  exit(2)
}
let textRequest = VNRecognizeTextRequest()
textRequest.recognitionLevel = .fast
textRequest.usesLanguageCorrection = false
let labelRequest = VNClassifyImageRequest()
let handler = VNImageRequestHandler(cgImage: cgImage)
try handler.perform([textRequest, labelRequest])
let text = (textRequest.results ?? []).compactMap { $0.topCandidates(1).first?.string }
let labels = (labelRequest.results ?? []).prefix(8).map { $0.identifier }
let output = try JSONEncoder().encode(Analysis(text: text, labels: labels))
print(String(decoding: output, as: UTF8.self))
`

let helperPromise: Promise<string | null> | null = null

async function ensureHelper(): Promise<string | null> {
  if (helperPromise) return helperPromise
  helperPromise = compileHelper().catch(() => null)
  return helperPromise
}

async function compileHelper(): Promise<string> {
  const directory = path.join(app.getPath('userData'), 'bin')
  const sourcePath = path.join(directory, 'astra-vision-ocr-v2.swift')
  const binaryPath = path.join(directory, 'astra-vision-ocr-v2')
  try {
    await access(binaryPath, constants.X_OK)
    return binaryPath
  } catch {
    await mkdir(directory, { recursive: true })
    await writeFile(sourcePath, SWIFT_SOURCE, 'utf8')
    await execFileAsync('/usr/bin/swiftc', ['-O', '-o', binaryPath, sourcePath], { timeout: 90_000 })
    return binaryPath
  }
}

export type LocalImageAnalysis = {
  extractedText: string
  imageLabels: string[]
}

export async function analyzeImage(filePath: string): Promise<LocalImageAnalysis> {
  const helper = await ensureHelper()
  if (!helper) return { extractedText: '', imageLabels: [] }
  try {
    const { stdout } = await execFileAsync(helper, [filePath], { timeout: 90_000, maxBuffer: 1024 * 1024 })
    const result = JSON.parse(stdout) as { text?: unknown; labels?: unknown }
    return {
      extractedText: Array.isArray(result.text) ? result.text.filter((item): item is string => typeof item === 'string').join('\n').slice(0, 4000) : '',
      imageLabels: Array.isArray(result.labels) ? result.labels.filter((item): item is string => typeof item === 'string').slice(0, 8) : [],
    }
  } catch {
    return { extractedText: '', imageLabels: [] }
  }
}
