# Changelog（变更日志）

本文件记录 Kafka Monitor 各版本的重要变更。格式遵循 [Keep a Changelog 1.1.0](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning 2.0.0](https://semver.org/lang/zh-CN/)；版本号规则与发版检查单见 `docs/05-开发与构建指南.md` §6.7。

维护：由 Dev-Ops 汇总维护；各模块在里程碑收尾前向 Dev-Ops 提供本版本变更条目。发版时先把 `[Unreleased]` 段改为 `## [<version>] - <YYYY-MM-DD>` 并补上下方链接，再打 `v<version>` tag（CI 会从对应段落生成 Release Notes）。

## [0.2.0] - 2026-12-31

体验优化迭代（文件交互、大列表、常用操作、深色主题）与工程合规 / 发版规范落地（GitHub prerelease）。

### Added
- **OPT-01 原生文件对话框与拖拽**：保存消息、选择证书 / 私钥 / CA 路径、选择发送用 Key/Value 文件、批量发送从文本文件导入（命令 #35 `file_load_text`，4 MiB 上限）均使用系统原生打开 / 保存对话框；支持拖拽文件到对应控件；取消对话框不写入、不改状态。
- **OPT-02 消息列表虚拟滚动与列宽记忆**：接入 `@tanstack/react-virtual`，10,000 条级消息列表虚拟滚动；列宽可拖拽调整并写入 `ui_state.columnWidths`（按页面键持久化，重启恢复、不同 Topic / 分区互不串扰）。
- **OPT-03 表头排序**：点击列头升序 / 降序 / 取消，经后端命令 #33 `messages_sort` 对当前命中（过滤后）结果排序；offset 按数值排序。
- **OPT-04 消息复制与多选导出**：复制选中消息 Key / Value（当前显示格式）到剪贴板；勾选 / 全部导出为 KMB1 / CSV / JSON（命令 #32 `messages_export`，展示条数与负载摘要，受 64 MiB 数据集预算约束）。
- **OPT-06 发送前预览与文件加载发送**：发送前展示 Key / Value 字节长度、目标分区与内容摘要（null / 空字节串可区分）；支持从本地文件加载 Key / Value（命令 #34 `send_file_load`，拖拽 / 原生选择，16 MiB 上限 `file_too_large`）。
- **OPT-07 快捷键与深色主题**：常用操作快捷键与 F1 快捷键清单（输入框聚焦时不误触发）；`Settings.theme` 支持浅色 / 深色 / 跟随系统，即时生效并随系统变化，重启保留、旧配置兼容回写、首帧按系统预设渲染。
- 新增前端依赖 `@tanstack/react-virtual`（虚拟滚动）与 `@tauri-apps/plugin-dialog`（原生对话框）。

### Changed
- IPC 契约增补：命令 #32 `messages_export`、#33 `messages_sort`、#34 `send_file_load`、#35 `file_load_text`，`Settings.theme`；`tauri-specta` 绑定重新生成。
- 构建：前端启动配置显式启用 `dragDropEnabled`，`tauri-plugin-dialog` 注册与 capabilities 权限就位。

### Fixed
- 过滤无命中时仍可导出已勾选的隐藏行；`Ctrl+F` 统一拦截进入过滤框；首帧主题按系统预设，避免闪烁。
- 旧版设置（无 `theme` 字段）读取兼容并回写。

### Engineering
- **ENG-05 许可证统一与 CI 合规门禁**：项目许可证统一为 **Apache-2.0**（`LICENSE`、`Cargo.toml`、`package.json` 三处一致，各 crate 继承）；新增 `deny.toml`（宽松许可白名单；5 个 MPL-2.0 传递依赖按 crate 登记例外；advisories 严格；仅 crates.io / workspace 源）；CI `lint-test` 新增 `cargo deny check` 与 `cargo fmt --all -- --check` 门禁，并完成一次性 `cargo fmt --all` 格式化基线。
- **ENG-06 变更日志与发版规范**：新增本 `CHANGELOG.md`（Keep a Changelog）与发版规则（SemVer 版本号、三处版本号一致、发版检查单，见 `docs/05-开发与构建指南.md` §6.7）；GitHub Release 的预发布标记改为自动推导（`v0.x` 与带 `-` 后缀 tag 为预发布，`v1.0.0` 起为正式版）；Release Notes 由 CI 从 CHANGELOG 对应版本段落自动生成（附资产表与未签名安装提示）。

## [0.1.0] - 2026-12-31

首个 MVP 初步测试版（GitHub prerelease，三平台安装包）。

### Added
- 集群连接管理：新建 / 编辑 / 测试 / 删除连接；PLAINTEXT / SASL / TLS（证书仅支持 PEM）；连接参数校验与错误提示。
- 浏览：Brokers 列表、Topics 列表（搜索、内部 Topic 显示开关、创建 Topic 与配置项快捷预置）、Topic 属性与分区页签、消息数据页。
- 消息查看：按分区 / Offset / 时间范围拉取（可取消、取消保留旧数据集），关键字 / 正则过滤，Text / Hex / JSON / XML 自动识别与详情查看，Headers 查看，保存原始字节。
- 消息发送：单条（Null / String / Hex / Headers）与批量（模式、分隔符、行号级校验、部分失败与重试失败项）。
- 消费组：列表与详情（成员、分配分区、各分区 committed offset / log end offset / lag；无提交 / 已过期 / 异常分区标注）。
- 设置（读取 / 显示 / 连接 / 日志 / 关于）与滚动日志；本地配置 JSON 原子写入存储；敏感凭据存 OS 凭据库（不可用时降级为会话内保存）。
- 三平台安装包：Windows x64（MSI / NSIS）、macOS Universal（DMG）、Linux x64（deb / rpm / AppImage），由 GitHub Actions 构建并发布到 GitHub Release。
- 工程基线：Tauri 2 + React 19 + TypeScript + Vite 前端；Rust workspace（km-core / km-codec / km-kafka / km-store）+ 强类型 IPC（tauri-specta 生成绑定）。

[Unreleased]: https://github.com/hydrionz/kafkaMonitor/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/hydrionz/kafkaMonitor/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/hydrionz/kafkaMonitor/releases/tag/v0.1.0
