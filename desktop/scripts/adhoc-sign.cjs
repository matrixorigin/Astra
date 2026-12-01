const { execFileSync } = require('node:child_process')
const path = require('node:path')

exports.default = async function adhocSign(context) {
  if (context.electronPlatformName !== 'darwin') return

  const appPath = path.join(context.appOutDir, `${context.packager.appInfo.productFilename}.app`)
  let hasDeveloperSignature = false

  try {
    const details = execFileSync('codesign', ['-dv', '--verbose=4', appPath], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    hasDeveloperSignature = /Authority=(Developer ID Application|Apple Development)/.test(details)
  } catch {
    hasDeveloperSignature = false
  }

  if (!hasDeveloperSignature) {
    execFileSync('codesign', ['--force', '--deep', '--sign', '-', appPath], { stdio: 'inherit' })
  }
}
