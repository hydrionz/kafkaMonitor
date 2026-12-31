# Changelog（变更日志）

本文件记录 Kafka Monitor 各版本的重要变更。格式遵循 [Keep a Changelog 1.1.0](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning 2.0.0](https://semver.org/lang/zh-CN/)；版本号规则与发版检查单见 `docs/05-开发与构建指南.md` §6.7。

维护：由 Dev-Ops 汇总维护；各模块在里程碑收尾前向 Dev-Ops 提供本版本变更条目。发版时先把 `[Unreleased]` 段改为 `## [<version>] - <YYYY-MM-DD>` 并补上下方链接，再打 `v<version>` tag（CI 会从对应段落生成 Release Notes）。

## [Unreleased]

### Added
- （v0.2.0 占位）体验优化（文件交互、大列表、常用操作）与工程项（许可证统一 Apache-2.0 与 `cargo deny` / `cargo fmt` CI 门禁、CHANGELOG 与发版规则）；里程碑收尾时由 Dev-Ops 按实际合入条目补全本节并改为 `## [0.2.0] - <日期>`。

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

[Unreleased]: https://github.com/hydrionz/kafkaMonitor/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/hydrionz/kafkaMonitor/releases/tag/v0.1.0
