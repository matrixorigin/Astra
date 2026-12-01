import { copyFile, mkdir, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { sha256File } from './release-utils.mjs'

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const releaseDir = path.join(repoRoot, 'release')
const outputDir = path.join(releaseDir, 'update-feed')
const manifestPath = path.join(releaseDir, 'release-manifest.json')
const manifest = JSON.parse(await readFile(manifestPath, 'utf8'))
const packageJson = JSON.parse(await readFile(path.join(repoRoot, 'package.json'), 'utf8'))
if (manifest.version !== packageJson.version) throw new Error('发布清单版本与 package.json 不一致，请重新生成清单。')
const files = ['latest-mac.yml', 'release-manifest.json', ...manifest.artifacts.map((artifact) => artifact.file).filter((file) => file.endsWith('.dmg') || file.endsWith('.zip'))]

for (const file of files) {
  try {
    await stat(path.join(releaseDir, file))
  } catch {
    throw new Error(`更新源缺少文件：${file}。请先运行 pnpm dist。`)
  }
}

await rm(outputDir, { recursive: true, force: true })
await mkdir(outputDir, { recursive: true })
for (const file of [...new Set(files)]) await copyFile(path.join(releaseDir, file), path.join(outputDir, file))

const artifacts = await Promise.all((await readdir(outputDir)).sort().map(async (file) => {
  const filePath = path.join(outputDir, file)
  const details = await stat(filePath)
  return { file, bytes: details.size, sha256: await sha256File(filePath) }
}))
const feedManifest = {
  schemaVersion: 1,
  productName: packageJson.build.productName,
  version: packageJson.version,
  commit: manifest.commit,
  generatedAt: new Date().toISOString(),
  artifacts,
}
await writeFile(path.join(outputDir, 'update-manifest.json'), `${JSON.stringify(feedManifest, null, 2)}\n`)
console.log(`更新源已生成：${outputDir}`)
console.log('将该目录内容上传到固定 HTTPS 地址后，在“工作台设置 → 应用更新”中填写地址。')
