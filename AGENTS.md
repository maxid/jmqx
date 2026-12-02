# AGENTS.md

本文件是本仓库 AI Agent 的统一入口。任何 Agent（不限定厂商、模型、IDE 或运行方式）进入本仓库后，
应先阅读本文件，再按任务读取 `.agents/skills/` 下对应的 skill。

## 1. 项目与目录约定

Jmqx 是 Maven 多模块 MQTT 项目，版本由 `jmqx-parent/pom.xml` 的 `<revision>` 统一管理。

```text
.agents/
  skills/
    release-prepare/SKILL.md    # 阶段 1：待版本调整
    release-publish/SKILL.md    # 阶段 2：发布（人工）
    release-next/SKILL.md       # 阶段 3：下个版本调整
AGENTS.md                       # 本文件：Agent 统一入口
docs/releasing.md               # 发布规范（唯一事实源）
scripts/release/                # 只读前置检查与制品校验脚本
```

约定：

- `.agents` 是项目级、工具无关的 Agent 资产目录，随仓库提交。
- `.claude/skills` 是指向 `.agents/skills` 的兼容符号链接，仅用于支持工具专用目录的环境；
  源文件与修改都必须落在 `.agents/skills`。
- 每个 skill 一个目录，入口固定为 `SKILL.md`。
- `SKILL.md` frontmatter 的 `name` / `description` 用于任务路由；执行前必须读取全文。
- `docs/releasing.md` 是流程的唯一事实源；skill 是可执行摘要，两者冲突时以规范为准。
- 本地工具配置（如 `.claude/settings.local.json`、IDE 配置）不入库。
- 不在 `.agents` 中存放凭据、个人路径或特定仓库厂商的硬编码配置。

## 2. 发布阶段与 skill 选择

```text
revision 以 -SNAPSHOT 结尾
  -> release-prepare
revision 为正式版本，tag 指向 HEAD，但制品尚不可校验
  -> release-publish
revision 为正式版本，tag 指向 HEAD，且制品已在仓库中校验通过
  -> release-next
revision 为正式版本，但 tag 缺失或未指向 HEAD
  -> 状态不一致：停止并让用户决定，不要自行修复历史
```

| 当前状态 / 用户意图 | 使用 skill | 关键动作 | 人工门禁 |
| --- | --- | --- | --- |
| 准备发版、待版本调整 | `.agents/skills/release-prepare/SKILL.md` | 汇总提交、草拟 changelog、去 SNAPSHOT、更新 README、验证、单提交 + 本地 tag | changelog 与摘要需人确认 |
| 发布、上传中央仓库、校验制品 | `.agents/skills/release-publish/SKILL.md` | 只读检查、输出人工 deploy 命令、控制台确认后校验、确认后推送 | **deploy 与上线确认必须由人完成** |
| 下个版本、bump snapshot | `.agents/skills/release-next/SKILL.md` | 默认 patch 升级到下一 `-SNAPSHOT`、编译验证、单提交、确认后推送 | 推送需人确认 |

发布配置由 Agent 从项目文件发现，不写死：

- release profile：包含签名/发布插件的 Maven profile；
- serverId：POM 的 `<publishingServerId>` 或 `<distributionManagement>`；
- 仓库地址：默认 `https://repo1.maven.org/maven2`，可覆盖。

当前项目示例：profile `nexus-central-release`、serverId `ossrh`、仓库为 Maven Central。

## 3. 各 Agent 如何加载 `.agents`

### 3.1 通用加载顺序（所有 Agent）

1. 读取本文件 `AGENTS.md`。
2. 根据第 2 节判断当前阶段，选择唯一对应的 skill。
3. 读取 `.agents/skills/<name>/SKILL.md` **全文**，不要只读摘要或凭记忆执行。
4. 按 skill 的步骤与门禁执行；需要细节时回到 `docs/releasing.md`。
5. 阶段不明确或状态不一致时停止询问用户，不要猜测或跳步。
6. 完成后按 skill 的交接格式输出结果。

### 3.2 编排 Agent（`release-manager`）

- `release-manager` 是通用编排 Agent，负责阶段判断、调用 skill、执行人工门禁。
- 它必须从 `.agents/skills/` 读取对应 skill，不得重复实现 skill 内部步骤。
- 它**绝不执行 `mvn deploy`**、绝不读取凭据、绝不操作仓库控制台。
- 推送 git 前必须获得用户明确确认。

### 3.3 支持 Skill 自动发现的环境

如果当前环境能把 `.agents/skills/` 注册为可调用 skill（或通过 Skill 工具枚举到
`release-prepare` / `release-publish` / `release-next`），优先直接调用对应 skill。

若环境只识别工具专用目录（例如 `.claude/skills/`），使用指向 `.agents/skills` 的兼容符号链接；
不要复制文件，也不要在链接目录中产生独立修改。

### 3.4 仅支持 `AGENTS.md` 的环境

部分工具会在会话开始时自动读取 `AGENTS.md`（如 Codex、部分 IDE Agent）。这类环境按以下方式使用：

1. 以本文件为入口了解 `.agents` 约定；
2. 在开始发布任务前，显式读取目标 `SKILL.md`；
3. 不要假定 skill 会被自动注册，也不要把本文件当作 skill 全文。

### 3.5 自研 / 其他 Agent

- 把 `.agents/skills/` 作为项目 skill 根目录。
- 用 `SKILL.md` frontmatter 的 `description` 做任务路由。
- 执行前读取全文；执行中遵守第 4 节硬性边界。
- 如需解析 frontmatter，只依赖 `name` / `description` 两个字段，保持向后兼容。

## 4. 硬性边界（所有 Agent）

- **绝不执行 `mvn deploy`、`mvn release:perform` 或任何上传/发布命令。**
- **绝不读取、打印或传递凭据**；`settings.xml` 只校验 serverId 是否存在。
- **绝不代替人工操作仓库控制台或点击“发布”。**
- 推送 git 前必须获得用户明确确认；禁止 force push，禁止删除已推送的 tag。
- 已发布版本不可变：不得覆盖、删除、重用。
- 发布前 `mvn clean verify` 必须通过；changelog 与发布摘要必须经人确认。
- 发布提交与 tag 必须对应同一 commit；准备动作与版本 bump 各自只允许一个提交。
- 不把源码变更混入版本 bump 提交。

## 5. 配套资源

| 资源 | 用途 |
| --- | --- |
| `docs/releasing.md` | 发布规范、检查清单、失败回滚、安全审计 |
| `scripts/release/check-prereqs.sh` | 只读前置检查：分支/工作区/revision/tag/profile/serverId/GPG/Java/Maven |
| `scripts/release/verify-artifacts.sh` | 只读校验仓库制品：metadata + pom/jar/sources/javadoc/asc/sha1 |
| 编排 Agent（`release-manager`） | 随工具环境放置（Claude Code 为 `~/.claude/agents/`）；负责阶段判断、调用 skill、人工门禁 |

## 6. 新增 skill 约定

1. 目录：`.agents/skills/<kebab-case-name>/SKILL.md`。
2. frontmatter 必须包含 `name` 与 `description`；`description` 写清触发词（`Use when ...`）。
3. `SKILL.md` 保持在 100 行以内；细节放到同目录引用文件或 `docs/`。
4. skill 只描述一个职责；跨阶段流程通过本文件的阶段表编排。
5. 更新本文件第 1、2 节的目录与阶段表。
6. 不写死仓库厂商、凭据、个人绝对路径；配置从项目文件中发现。
