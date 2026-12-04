import { spawnSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const outputDirectory = path.join(root, 'out', 'main')
const bundlePath = path.join(outputDirectory, 'astra-speech.app')
const executableDirectory = path.join(bundlePath, 'Contents', 'MacOS')
const output = path.join(executableDirectory, 'astra-speech')
const source = path.join(root, 'src', 'main', 'speech-helper.swift')
const workDirectory = mkdtempSync(path.join(tmpdir(), 'astra-speech-build-'))
rmSync(path.join(outputDirectory, 'astra-speech'), { force: true })
rmSync(bundlePath, { recursive: true, force: true })
mkdirSync(executableDirectory, { recursive: true })

function run(command, args) {
  const result = spawnSync(command, args, { stdio: 'inherit' })
  if (result.error) throw result.error
  if (result.status !== 0) throw new Error(`${command} exited with status ${result.status ?? 1}`)
}

try {
  const arm64 = path.join(workDirectory, 'astra-speech-arm64')
  const x86_64 = path.join(workDirectory, 'astra-speech-x86_64')
  run('xcrun', ['swiftc', '-O', '-target', 'arm64-apple-macosx13.0', '-framework', 'Speech', '-framework', 'AVFoundation', source, '-o', arm64])
  run('xcrun', ['swiftc', '-O', '-target', 'x86_64-apple-macosx13.0', '-framework', 'Speech', '-framework', 'AVFoundation', source, '-o', x86_64])
  run('xcrun', ['lipo', '-create', arm64, x86_64, '-output', output])
  writeFileSync(path.join(bundlePath, 'Contents', 'Info.plist'), `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDisplayName</key><string>Astra Speech Helper</string>
  <key>CFBundleExecutable</key><string>astra-speech</string>
  <key>CFBundleIdentifier</key><string>local.matrixorigin.astra-desktop.speech-helper</string>
  <key>CFBundleName</key><string>Astra Speech Helper</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>1.0</string>
  <key>CFBundleVersion</key><string>1</string>
  <key>LSBackgroundOnly</key><true/>
  <key>LSUIElement</key><true/>
  <key>NSMicrophoneUsageDescription</key><string>Astra Speech Helper records your voice only while voice input is active so it can be transcribed on this Mac.</string>
  <key>NSSpeechRecognitionUsageDescription</key><string>Astra Speech Helper uses on-device speech recognition to transcribe voice input. Audio is not sent to a cloud speech service.</string>
</dict>
</plist>
`)
  run('xcrun', ['codesign', '--force', '--sign', '-', bundlePath])
  const architectures = spawnSync('xcrun', ['lipo', '-archs', output], { encoding: 'utf8' }).stdout.trim().split(/\s+/).sort()
  if (architectures.join(' ') !== 'arm64 x86_64') throw new Error(`Unexpected helper architectures: ${architectures.join(' ')}`)
} catch (error) {
  console.error(error)
  process.exitCode = 1
} finally {
  rmSync(workDirectory, { recursive: true, force: true })
}
