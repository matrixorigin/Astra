import { spawnSync } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const output = path.join(root, 'out', 'main', 'desktop-input')
mkdirSync(path.dirname(output), { recursive: true })
const result = spawnSync('clang', [
  '-arch', 'x86_64', '-arch', 'arm64',
  '-framework', 'Cocoa', '-framework', 'ApplicationServices',
  path.join(root, 'src', 'main', 'desktop-input.m'),
  '-o', output,
], { stdio: 'inherit' })
if (result.error) throw result.error
if (result.status !== 0) process.exit(result.status || 1)
