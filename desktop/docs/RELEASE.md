# Astra Desktop 本地发布与更新

本仓库不内置或托管远程更新服务器。应用支持通用 HTTPS 更新源；发布机可生成待托管目录，由使用者选择固定的静态站点或对象存储提供服务。

## 一键同步到安装版

预览构建通过 `ASTRA_DESKTOP_PREVIEW_SIGNING=1` 显式允许临时签名。正式构建使用有效的 Developer ID 签名并校验签名完整性。已有的正式签名会保留。

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync
```

默认流程：

1. 要求 Git 工作区干净并记录完整提交。
2. 运行 `pnpm typecheck` 和 `pnpm test`。
3. 重新构建 renderer、preload 和 main。
4. 使用 worktree 自己安装的 Electron，打包当前 Mac 架构的 DMG 与更新 ZIP。
5. 生成 `release/release-manifest.json`，记录版本、提交、构建时间、DMG、更新 ZIP 与 `latest-mac.yml` 的 SHA-256，以及应用 `app.asar` 的 SHA-256。
6. 生成 `release/update-feed/`，包含更新清单、当前架构 DMG、更新 ZIP 和校验元数据。
7. 正常退出旧应用，将旧包移动到 `$TMPDIR/astra-desktop-release-backups/`。
8. 安装到 `/Applications/Astra Desktop.app`，校验文件哈希和签名。
9. 通过 LaunchServices 启动安装版，在独立的 `ASTRA_LOCAL_STATE_ROOT` 与 `--user-data-dir` 中核对运行提交、版本，以及 1440px 与 390px 设置页。
10. 关闭验收实例并正常重新打开安装版。任何安装或运行核验失败都会恢复旧包。

只生成安装包、不替换正式应用：

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync -- --no-install
```

同时构建 Intel 与 Apple Silicon 的 DMG、更新 ZIP，并安装当前 Mac 架构：

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync -- --all-archs
```

重复构建且已单独完成检查时，可使用 `--skip-checks`。`--allow-dirty` 只用于开发验收，不作为正式发布依据。

## 独立核验

```sh
pnpm release:verify
```

该命令校验发布清单中的 DMG、更新 ZIP 和已安装应用。安装版运行核验的 JSON 与截图保存在 `release/verification/`。

标准 `pnpm dist` 也会在清理展开应用前生成发布清单和更新源目录。`scripts/cleanup-release.mjs` 保留 DMG、清单和验收证据，只删除展开应用目录。

## 在线更新源

`release/update-feed/` 是完整的待托管目录，至少包含 `latest-mac.yml`、`release-manifest.json`、更新 ZIP 和 DMG；`update-manifest.json` 额外记录每个文件的 SHA-256。macOS 自动更新实际下载 ZIP，DMG 用于首次安装和分享。发布时必须将该目录整体上传到固定 HTTPS 地址，不能只上传 YAML。

- 地址按版本保存，例如 `/astra/0.1.1/`，不要用同一个 `latest` 目录覆盖历史版本。
- 双架构分享包使用 `pnpm dist` 生成；`release:sync` 只适合当前 Mac 架构的本地安装。
- 用户可在设置页保存地址；发布者也可通过 `ASTRA_DESKTOP_UPDATE_FEED_URL` 将其写入构建。包内 `app-update.yml` 只提供不可路由的占位地址，运行时必须由上述配置覆盖。
- 应用启动时只检查更新。下载与安装均由用户明确触发，安装前再次确认。
- `latest-mac.yml` 的 SHA-512 由 electron-updater 校验；发布清单的 SHA-256 用于发布审计。
- 安装器会再次校验 ZIP 的 SHA-512，拒绝越界路径和符号链接，验证 `codesign`、应用标识与目标版本，然后原子替换应用；失败时恢复旧包，成功后保留启动参数并清理备份。
- 私有仓库不是匿名更新源。不要将 GitHub token 写入更新地址、构建变量或安装包。

## 发布检查清单

- `main` 工作区干净，发布提交就是准备交付的提交。
- 类型检查、全部测试和生产构建通过。
- DMG 与更新 ZIP 的 SHA-256 与发布清单一致。
- 安装版包含 `app-update.yml`，更新器缓存目录配置有效。
- 安装后的 `app.asar` 与打包产物一致。
- 应用快照中的 `build.appVersion` 和 `build.commit` 与清单一致。
- 设置 → 连接中直接显示“桌面版 版本号 · 提交”。
- 1440x900 和 390x844 设置页没有横向溢出。
- 安装失败时旧应用恢复且能够重新打开。
- `scripts/verify-update.mjs` 已在真实安装包上覆盖启动检查、禁止自动下载、损坏包拒绝、重试、确认取消、升级重启和临时文件清理。
