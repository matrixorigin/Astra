const { execFileSync, spawnSync } = require('node:child_process')
const path = require('node:path')

exports.default = async function adhocSign(context) {
  if (context.electronPlatformName !== 'darwin') return

  const appPath = path.join(context.appOutDir, `${context.packager.appInfo.productFilename}.app`)
  const preview = process.env.ASTRA_DESKTOP_PREVIEW_SIGNING === '1'
  const signature = spawnSync('codesign', ['-dv', '--verbose=4', appPath], {
    encoding: 'utf8',
    env: { ...process.env, LC_ALL: 'C' },
  })
  if (signature.error) throw signature.error
  const details = signature.stderr || ''

  const previewNeedsSeal = preview && /^Signature=adhoc\s*$/m.test(details)
  if (signature.status === 0 && !previewNeedsSeal) {
    if (!preview && !/^Authority=Developer ID Application:/m.test(details)) {
      throw new Error('正式发布需要 Developer ID 签名。预览包请显式设置 ASTRA_DESKTOP_PREVIEW_SIGNING=1。')
    }
    execFileSync('codesign', ['--verify', '--deep', '--strict', appPath], { stdio: 'inherit' })
    return
  }

  if (signature.status !== 0
      && (signature.status !== 1 || !/code object is not signed at all\s*$/.test(details))) {
    throw new Error(`无法检查应用签名：${details.trim() || signature.signal || signature.status}`)
  }
  if (!preview) throw new Error('找不到 Developer ID 签名。预览包请显式设置 ASTRA_DESKTOP_PREVIEW_SIGNING=1。')

  // Electron can carry an ad-hoc signature over its original resources.
  // A preview needs a seal covering the actual packaged resources.
  execFileSync('codesign', ['--force', '--deep', '--sign', '-', appPath], { stdio: 'inherit' })
  execFileSync('codesign', ['--verify', '--deep', '--strict', appPath], { stdio: 'inherit' })
}
