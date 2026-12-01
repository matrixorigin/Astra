# Astra Desktop

Astra Desktop 是一个运行在 macOS 上的本地 Agent 工作台。它通过 Astra CLI 执行模型任务，把多工作区会话、文件修改、子智能体、浏览器与桌面自动化、资源导入和版本发布集中在一个 Electron 应用中。

当前版本为 0.1.2，属于预览版本。

## 下载与安装

可从 [独立桌面项目的 0.1.2 发布页](https://github.com/matrixorigin/astra-desktop/releases/tag/v0.1.2)下载已有预览安装包。要体验本仓库当前的桌面代码，可以按下方说明构建本地预览包。

1. 在发布页的 **Assets** 中选择对应的 macOS DMG。M 系列芯片选择 **Apple Silicon（arm64）**，Intel 芯片选择 **Intel（x86_64）**。
2. 打开 DMG，将 **Astra Desktop** 拖到「应用程序」，再从「应用程序」打开。
3. 安装并登录 Astra CLI 0.2.15 或更新版本。打开桌面应用，在「设置 → 连接」确认 CLI 版本和登录状态，再选择工作区并新建对话。[运行要求](#运行要求)

0.1.2 的安装包使用临时签名，未通过 Apple 公证。首次打开时，macOS 可能拦截。确认安装包来自上方发布页后，可按 [Apple 的说明](https://support.apple.com/zh-cn/102445)在「系统设置 → 隐私与安全性」中允许打开。

## 核心能力

### Agent 工作流

- 多工作区、多会话、消息排队、编辑重发、重新生成和会话分支。
- 支持中文/英文本地语音转文字，录音结束后把可编辑文本插入当前输入栏。
- 定时任务支持每日、每周和间隔执行，保存独立工作区、模型、权限与运行历史。
- 子智能体活动展示、协作任务、工作区记忆和上下文压缩。
- 实时展示命令、文件读取、工具调用和任务状态。
- 支持 Astra CLI 提供的模型与推理强度，不把模型供应商写死在界面中。

### 文件修改与检查点

- 在任务开始时捕获 Git 工作区基线。
- 任务结束后展示文件变更、增删行数、Diff 和统计。
- 撤销任务修改前检查后续变更，避免覆盖新的用户内容。
- 在任务开始、工具步骤完成、任务完成、失败、中断和手动操作时创建检查点。
- 最新检查点可在原会话继续；历史检查点可创建分支，也可确认后恢复文件并继续。
- 检查点冻结消息快照并通过命名空间 Git ref 保留工作区与索引状态，支持崩溃恢复、80 条保留上限和跨对话恢复锁。

### 会话协作

- 每个 Astra 执行进程使用独立协作令牌，其他本机会话不能仅凭对话 ID 冒充来源。
- 不同目标可以并行执行；同一目标的多来源任务按队列顺序执行，重复请求 ID 不会重复创建任务。
- 应用重启后自动恢复尚未开始的协作队列；重启前已经运行的任务标记停止，由用户确认后重试，避免重复执行副作用。
- 能力中心显示本机协作服务状态和失败原因，并支持手动重新启动。

### 持久目标与 Work

- 通过 `astra work` 启动跨会话持久目标，记录完成标准、Task Graph、交付分支、验收进度和产物。
- 工作中心支持按工作区筛选、同步状态、查看时间线，并向运行中的目标补充说明继续执行。
- Work 记录独立持久化；应用重启后会将失联的运行标记为阻塞，避免误显示为仍在执行。
- 旧版状态文件缺少 `restrictWorkspaces` 时按非受限模式迁移，不再误归档原有工作区与会话；显式开启的限制仍然生效。

### 定时任务

- 每日、每周和间隔任务使用独立会话执行，不改变当前工作区、对话或全局模型/权限设置。
- 定时任务不提供“始终允许”；需要审批时只允许单次批准或拒绝，并在 120 秒无响应后自动拒绝。
- 应用关闭时调度停止；重启后只合并执行最近 24 小时内遗漏的一次任务，更早的遗漏记为跳过。

### Codex 能力对齐

以下对齐状态基于本机 Codex CLI `0.171.0-alpha.13.2`（2026-11-28 核对）：

- 已覆盖多工作区会话、子智能体、会话协作、消息排队与中断、MCP/OAuth、Skills 与插件诊断、内置浏览器、macOS 自动化、Codex 只读导入、检查点/继续/分支和本地发布。
- Astra Desktop 当前通过 Astra CLI 的本地 stdio App Server 执行任务，不直接兼容 Codex App Server 协议。
- 尚未对齐 Codex 的远程控制、Cloud Tasks、原生 fork/worktree、顶层 Agents 管理、独立 `review` 命令和 `migrate-rollouts`。
- Codex Hooks 与 Apps 目前仅做兼容性诊断，尚未提供运行时执行；在线更新也未接入。

### 自动化与资源兼容

- 内置浏览器支持后台读取、点击、输入、截图和下载。
- macOS 桌面自动化支持人工接管。
- 导入 Codex/Astra 会话、Skill、MCP 和插件资源。Codex 对话保存为 Astra 快照，普通工作区沿用原项目目录，续聊时的文件改动写入该目录。
- Codex 会话来自 Git worktree 时，Astra 为该来源创建独立 worktree，共享 Git 对象库，保留暂存、未提交改动和未忽略的成果。未跟踪的常见运行产物和指向外部的符号链接会跳过。
- 工作目录无法使用时，仍可查看已导入的对话。旧版已存在的 Astra 工作区副本继续可用，重新导入会沿用它们。
- 插件兼容性按 Skills、MCP、Hooks、Apps 和内置替代能力逐项诊断。

### MCP 配置

- 支持项目级和用户级配置、连接测试、工具清单和启停。
- 配置向导支持 API Key、Token、环境变量、请求头和 `auth_token`。
- 支持 OAuth 2.0 授权码 + PKCE、随机 state、本地 loopback 回调和 Token 交换。
- 高级 JSON 编辑保留脱敏字段，保存后不回显密钥。

### 桌面体验与发布

- 陶土、森林、薄荷、海洋四套主题，支持浅色、深色和跟随系统。
- 本地发布清单记录提交、构建时间、DMG、更新 ZIP 与 `app.asar` 的 SHA-256。
- 一键构建、备份、安装、运行版本核验和失败回滚。
- 设置页直接显示应用版本和构建提交，便于识别旧安装包。

## 运行要求

- macOS。当前真实安装与验收环境为 Apple Silicon（arm64）。
- 从源码构建需要 Node.js 26、pnpm 11 和 Xcode 命令行工具。
- Git。
- 可执行的 Astra CLI 0.2.15 或更新版本，以及可用的模型账号或供应商配置。

使用 MOI 托管版时，使用部署提供的 Astra / MOI 安装程序，然后运行 `astra --version` 和 `astra login` 检查版本并登录。已有安装可用 `astra update check` 检查更新。安装方式见 [MOI CLI 文档](https://github.com/matrixorigin/moi-cli#requirements-and-installation)。

应用会自动搜索 CLI，也支持显式指定路径。找不到 CLI 或版本过低时，「设置 → 连接」会显示安装或配置提示：

```sh
export ASTRA_DESKTOP_BIN=/absolute/path/to/astra
```

## 本地开发

安装依赖并确认 Electron 运行时：

```sh
pnpm install --frozen-lockfile
pnpm exec electron --version
```

启动开发版：

```sh
pnpm dev
```

Electron 使用 `electron-vite` 构建，React 渲染进程通过 preload 暴露受控 IPC API；主进程负责 Astra CLI、文件、Git、MCP、自动化和本地数据。

CLI 的 stdio 回执决定会话绑定和任务结果。桌面只保存本地对话视图、工作区和文件交互状态。主进程的通信、会话持久化和 IPC 分别位于 `src/main/turn-execution.ts`、`src/main/conversation-persistence.ts` 和 `src/main/desktop-ipc.ts`。

## 检查与测试

```sh
pnpm typecheck
pnpm test
pnpm build
```

真实 Electron/CDP 验收脚本位于 `tests/cdp-*.mjs`。并行验收必须为每个实例设置独立的 `--user-data-dir` 和 `ASTRA_LOCAL_STATE_ROOT`，不得共用正式应用的数据目录。

## 构建与更新安装版

### 一键本地发布

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync
```

默认流程包括：

1. 要求 Git 工作区干净并记录发布提交。
2. 执行类型检查和全部测试。
3. 构建应用并只打包当前 Mac 架构的 DMG。
4. 生成当前架构 DMG、更新 ZIP 和 `release/release-manifest.json`。
5. 正常退出旧应用，备份后安装到 `/Applications/Astra Desktop.app`。
6. 校验 DMG、更新 ZIP、安装文件、签名、运行提交和设置页。
7. 失败时恢复旧版本；成功后正常重新打开应用。

只打包、不替换正式应用：

```sh
ASTRA_DESKTOP_PREVIEW_SIGNING=1 pnpm release:sync -- --no-install
```

独立校验已有发布：

```sh
pnpm release:verify
```

标准 `pnpm dist` 会构建 Intel 与 Apple Silicon DMG，生成发布清单和 `release/update-feed/`。展开应用的清理、验收证据和发布检查清单见 [docs/RELEASE.md](docs/RELEASE.md)。

### 给其他用户提供更新

1. 在发布机上运行 `pnpm dist`。
2. 将 `release/update-feed/` 的**全部内容**上传到一个固定、可公开读取的 HTTPS 静态站点或对象存储目录。不同版本应使用不同的地址，例如按版本建立目录，避免旧版安装包覆盖后无法回退。
3. 将目录地址写入构建环境变量后重新打包，或让用户在“工作台设置 → 应用更新 → 更新源”中保存地址：
   ```sh
   ASTRA_DESKTOP_UPDATE_FEED_URL=https://updates.example.com/astra/0.1.1 pnpm dist
   ```
4. 用户启动应用时会自动检查；只有点击“下载更新”后才下载，下载完成后由用户确认“安装并重启”。

更新源地址优先级为：用户设置、运行时环境变量、打包时环境变量。除本机验收外只接受 HTTPS，地址不能携带账号、查询参数或片段。仓库和发布清单都不保存凭据。

本地验收可使用回环地址，不会向外部服务发布内容：

```sh
python3 -m http.server 18765 --bind 127.0.0.1 --directory release/update-feed
```

随后在设置页填写 `http://127.0.0.1:18765`。

## 配置与数据安全

- 默认桌面数据：`~/Library/Application Support/astra-desktop/`。
- 默认 Astra 状态：`~/.astra/`，可通过 `ASTRA_LOCAL_STATE_ROOT` 隔离。
- MCP 配置写入当前用户可读的 `0600` 文件，敏感字段在读取和界面中脱敏。
- OAuth 生产地址必须使用 HTTPS；HTTP 仅用于 `127.0.0.1`、`localhost` 或 `::1` 的本地测试。
- 登录态、Token、私钥和用户会话不得提交到仓库、测试截图或日志。
- Codex 导入保持来源只读，不回写原应用数据。

## 仓库结构

```text
src/
  main/        Electron 主进程、Astra CLI、Git、MCP、自动化与发布逻辑
  preload/     受控 IPC API
  renderer/    React/Ant Design 界面
  shared/      主进程、preload 和 renderer 共享类型与协议
scripts/       构建、发布、安装和验收脚本
tests/         单元测试与真实 Electron/CDP 验收
docs/          发布与维护文档
```

## 版本管理

推荐流程：

1. 从最新 `main` 创建功能分支和独立 worktree。
2. 完成实现、测试和真实界面验收。
3. 推送分支并创建 PR，检查通过后合并。
4. 基于合并提交生成发布清单和安装包。

桌面版按本仓库的 [Apache-2.0 许可证](../LICENSE) 提供。预览安装包和构建产物通过发布页分发。
