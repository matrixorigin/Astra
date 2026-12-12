# Astra Desktop 预览包发布

预览版通过 DMG 手动安装。使用者退出应用后，从发布渠道下载新版 DMG，核对 SHA-256 后安装。正式发布须具备 Developer ID 签名。预览验证可显式允许临时签名。

## 构建与核验

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync -- --no-install
```

本命令运行类型检查和测试，构建当前架构的 DMG，并输出 `release/release-manifest.json`。清单包含构建提交、DMG 的 SHA-256 和应用 `app.asar` 的 SHA-256。

使用 `--all-archs --no-install` 同时构建 Intel 和 Apple Silicon 的 DMG。使用 `pnpm release:verify` 核对发布清单。标准 `pnpm dist` 在清理展开应用前生成清单。清理只移除展开的应用，保留 DMG 和验证记录。

## 发布前检查

- 类型检查、测试和生产构建通过。
- 确认发布清单与交付的提交、DMG 和应用内容一致。
- 在隔离的桌面和 CLI 数据目录中启动安装包，检查版本、工作区、首轮对话和审批。
- 在两种架构的实机上验证对应的 DMG，正式分发前完成签名与公证验收。
