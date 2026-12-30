import { rm } from 'node:fs/promises'
import path from 'node:path'

const root = path.resolve('release')
await Promise.all([
  rm(path.join(root, 'mac'), { recursive: true, force: true }),
  rm(path.join(root, 'mac-arm64'), { recursive: true, force: true }),
])
