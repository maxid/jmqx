# Jmqx 发布到 Maven Central 规范

本规范定义 Jmqx 从开发版本到 Maven Central 正式版本的完整流程。发布必须按
`release-prepare`（待版本调整）→ `release-publish`（人工发布）→ `release-next`（下个版本调整）
三个阶段执行，不允许跳步。

## 1. 版本模型

- **唯一版本源**：`jmqx-parent/pom.xml` 的 `<revision>` 属性；所有子模块通过 CI-Friendly 的
  `${revision}` 继承，禁止在子模块写死版本号。
- **开发版本**：`X.Y.Z-SNAPSHOT`。
- **发布版本**：`X.Y.Z`（无 `SNAPSHOT` 后缀）。
- **下一开发版本**：默认 patch 递增为 `X.Y.(Z+1)-SNAPSHOT`；功能版本用
  `X.(Y+1).0-SNAPSHOT`；破坏性版本用 `(X+1).0.0-SNAPSHOT`。
- **不可变**：已发布到 Maven Central 的版本不得重新部署、覆盖或删除。

## 2. 角色与权限边界

| 动作 | 人 | Agent |
| --- | --- | --- |
| 决定发版、确认 changelog 与发布摘要 | ✓ | 提供草稿 |
| 修改版本号/README/changelog、提交、打本地 tag | 可 | ✓ |
| 执行 `mvn deploy` | ✓ | **✗ 绝对禁止** |
| 在仓库控制台确认上线 | ✓ | **✗ 绝对禁止** |
| 发布后只读校验制品 | 可 | ✓ |
| 推送 main / tag / 版本分支 | 确认后 | ✓（需用户明确确认） |

**核心理由**：部署与上线是不可逆的外部动作，必须由人完成；Agent 负责可重复、可校验、
可回退的准备与验证工作。

### 工具入口

| 工具 | 位置 | 用途 |
| --- | --- | --- |
| `AGENTS.md` | 仓库根目录 | Agent 统一入口与 `.agents` 使用约定 |
| `release-prepare` skill | `.agents/skills/release-prepare/` | 阶段 1：待版本调整 |
| `release-publish` skill | `.agents/skills/release-publish/` | 阶段 2：人工发布检查、校验与交接 |
| `release-next` skill | `.agents/skills/release-next/` | 阶段 3：下个版本调整 |
| 编排 Agent | 随工具环境放置（通用名称 `release-manager`） | 阶段判断、调用 skill、人工门禁 |
| `check-prereqs.sh` | `scripts/release/` | 只读前置检查 |
| `verify-artifacts.sh` | `scripts/release/` | 发布后制品只读校验 |

Agent 与 skill 均不绑定具体仓库厂商：发布 profile、serverId、仓库地址从 POM 与 Maven
settings 中发现。`.claude/skills` 是指向 `.agents/skills` 的兼容符号链接，源文件仍以
`.agents/skills` 为准。

## 3. 流程总览

```text
 revision = X.Y.Z-SNAPSHOT
        │
        │ release-prepare：改版本 / README / changelog，mvn clean verify
        ▼
 revision = X.Y.Z，本地附注 tag X.Y.Z（不 push）
        │
        │ release-publish：人工执行 mvn clean deploy + 控制台确认上线
        ▼
 Maven Central 可解析
        │
        │ release-publish：只读校验制品，确认后推送 main / tag / X.Y.Z 分支
        ▼
 release-next：revision = 下一版本-SNAPSHOT，提交并推送
```

## 4. 前置条件

### 4.1 本机环境

```bash
java -version    # 必须为 17
mvn -v           # 必须为 3.9+
```

### 4.2 签名与凭据

```bash
gpg --list-secret-keys --keyid-format=long
```

- 必须存在可用的 GPG 私钥，公钥已上传到仓库认可的 keyserver。
- 签名密钥邮箱应与 POM `<developers>` 中的开发者邮箱一致；存在多个密钥时应显式指定
  `gpg.keyname` 或 `-Dgpg.keyname=<keyId>`，避免签错。
- `~/.m2/settings.xml` 中必须存在与 POM 发布配置同名的 `<server>`。当前项目
  `central-publishing-maven-plugin` 使用 `<publishingServerId>ossrh</publishingServerId>`，
  因此需要 id 为 `ossrh` 的 server，凭据为仓库访问令牌。
- 凭据只能放在 `~/.m2/settings.xml` 或环境变量中；**禁止写入仓库、脚本、日志或 Agent 输出**。

### 4.3 仓库权限与网络

- 对 `plus.jmqx.iot` 命名空间有发布权限。
- 能访问发布仓库与控制台。
- 工作区干净，当前分支为 `main`，且与 `origin/main` 同步。

统一只读检查：

```bash
bash scripts/release/check-prereqs.sh --phase prepare
```

## 5. 阶段 1：待版本调整（release-prepare）

### 5.1 确定版本

```bash
git fetch --tags origin
REV=$(sed -n 's:.*<revision>\(.*\)</revision>.*:\1:p' jmqx-parent/pom.xml | head -1)
V=${REV%-SNAPSHOT}
PREV=$(git describe --tags --abbrev=0)

# 发布版本对应的 tag 必须尚不存在
if git rev-parse -q --verify "refs/tags/$V" >/dev/null; then
  echo "tag $V 已存在，停止发布"
  exit 1
fi
```

### 5.2 汇总变更并人工确认

```bash
git log --oneline "$PREV"..HEAD
```

- 排除 `chore(release):`、`chore: bump`、`Revert` 等发布相关提交。
- 按“新增 / 增强 / 修复 / 重要 / 测试 / 文档”归类。
- 在根 `README.md` 的「改进点」列表末尾追加条目，编号接续最后一条：

  ```text
  N. <类型>：<摘要>（YYYY-M-D）（X.Y.Z）
  ```

- 提炼一句话作为发布摘要，用于发布提交信息与 tag message。

**人工门禁**：changelog 条目与发布摘要必须经用户确认后才能继续。

### 5.3 修改文件

1. `jmqx-parent/pom.xml`：

   ```xml
   <revision>X.Y.Z-SNAPSHOT</revision>
   ```

   改为：

   ```xml
   <revision>X.Y.Z</revision>
   ```

2. 更新依赖示例中的版本号（只改当前正式版本的引用，不改历史 changelog 条目）：

   ```bash
   grep -rn "<version>$PREV</version>" README.md jmqx-*/README.md
   ```

   需要覆盖的位置：
   - 根 `README.md` 2 处（broker、cluster 依赖示例）
   - `jmqx-broker/README.md` 1 处
   - `jmqx-client/README.md` 1 处
   - `jmqx-cluster/README.md` 1 处

3. 根 `README.md` 追加 5.2 中确认的 changelog 条目。

### 5.4 验证

```bash
mvn clean verify
```

必须全部通过。失败时停止发布，修复后重新执行本阶段；不得带失败发布。

建议额外执行发布 profile 预演，提前暴露 Javadoc/源码打包/GPG 签名问题（历史 1.4.14
曾因 Javadoc 生成错误在发布时才失败）：

```bash
mvn clean verify -P nexus-central-release
```

该命令会触发 GPG 签名但不执行上传；GPG passphrase 未缓存时必须由人执行，Agent 不得处理
passphrase。

### 5.5 一个提交 + 本地附注 tag

```bash
git add README.md jmqx-parent/pom.xml jmqx-*/README.md
git commit -m "chore(release): 准备发布 $V 版本，$SUMMARY"
git tag -a "$V" -m "$SUMMARY"
```

约束：

- 准备动作只允许**一个提交**。
- tag 必须指向该发布提交，且为附注 tag。
- **本阶段不 push**。

### 5.6 人工发布交接单

Agent 输出并等待人工执行：

```text
版本：$V
tag：$V（本地，未推送）
分支：main
人工命令：mvn clean deploy -P nexus-central-release
```

## 6. 阶段 2：发布（人工）（release-publish）

### 6.1 只读前置检查

```bash
bash scripts/release/check-prereqs.sh --phase publish --version "$V"
```

必须确认：

- `HEAD` 与 tag `$V` 指向同一提交；
- 工作区干净；
- 发布 profile 与 serverId 在 POM / `settings.xml` 中存在；
- GPG 私钥可用；
- Java 17、Maven 3.9+。

### 6.2 人工执行部署

由人在终端或本会话中使用 `!` 前缀执行：

```bash
mvn clean deploy -P nexus-central-release
```

- **Agent 不得执行该命令**。
- GPG passphrase 由人输入，不写入命令行参数、脚本或历史文件。
- 当前项目通过 Central Publishing 上传；若插件配置为人工上线，部署完成后需要人工在仓库控制台
  确认发布。

### 6.3 人工确认上线

人在仓库控制台检查 deployment 的校验状态与制品列表，确认无误后点击发布。完成后告知 Agent
“已上线”，再进行后续校验与推送。

### 6.4 发布后只读校验

```bash
bash scripts/release/verify-artifacts.sh \
  --version "$V" --group plus.jmqx.iot \
  --artifact jmqx-parent:pom \
  --artifact jmqx:pom \
  --artifact jmqx-broker:jar \
  --artifact jmqx-cluster:jar \
  --artifact jmqx-client:jar \
  --artifact jmqx-spring-boot:jar
```

校验每个构件的 `.pom`、`.jar`（jar 包装）、`-sources.jar`、`-javadoc.jar`、`.asc`、`.sha1`，
以及 `maven-metadata.xml` 中的版本信息。仓库索引可能有延迟，脚本默认重试；仍失败时按第 8 节处理。

### 6.5 推送 git

仅在**人工确认上线**且**制品校验通过**后，经用户明确确认执行：

```bash
git show-ref --verify --quiet "refs/heads/$V" || git branch "$V"   # 版本分支，便于后续 hotfix
git push origin main
git push origin "refs/tags/$V:refs/tags/$V"
git push origin "refs/heads/$V:refs/heads/$V"
```

禁止 force push；禁止删除已推送的 tag。

## 7. 阶段 3：下个版本调整（release-next）

前置条件：tag 已推送、制品校验通过、工作区干净、`revision` 仍为 `$V`。

```bash
bash scripts/release/check-prereqs.sh --phase next --version "$V"
```

默认 patch 升级；需要功能或破坏性版本时显式选择 `--minor` / `--major`：

```bash
NEXT=X.Y.(Z+1)
```

修改 `jmqx-parent/pom.xml`：

```xml
<revision>X.Y.(Z+1)-SNAPSHOT</revision>
```

README 依赖示例保持指向刚发布的正式版本，**不要**改成 SNAPSHOT。

```bash
mvn -q -DskipTests compile
git add jmqx-parent/pom.xml
git commit -m "chore(release): bump to $NEXT-SNAPSHOT 开始下一版研发"
git push origin main   # 经用户确认
```

## 8. 失败处理与回滚

| 失败时点 | 是否已上线 | 处置 |
| --- | --- | --- |
| `mvn clean verify` 失败 | 否 | 停止，修复后重新执行阶段 1 |
| deploy 校验失败 | 否 | 修复后重发同一版本；若本地 tag 未推送，可删除并重建 |
| 已上传、控制台待确认 | 否 | 在控制台丢弃 deployment，修复后重发同一版本 |
| 已上线但制品缺失 | 是 | 先重试校验；确认缺件后按“已上线”处理，不得覆盖 |
| 已上线 | 是 | 版本不可变；立即准备下一个 patch 版本 |
| tag 已推送但发布失败 | — | 不移动、不删除 tag；发布新 patch 版本 |
| 误 bump 下一版本 | 否 | 允许 revert 该 bump 提交；不得 revert 已发布提交 |

**硬性规则**：

- 已发布版本永不重用、覆盖、删除。
- 已推送 tag 永不删除、永不强推。
- 部分模块缺件时不得单独重发该模块覆盖已有版本；按新 patch 版本处理。

## 9. 安全与审计

1. 凭据不入库、不出现在日志或 Agent 输出；脚本只校验 serverId 是否存在，不读取内容。
2. 不在 Agent 中执行 `mvn deploy`，不代替人工操作仓库控制台。
3. 发布提交与 tag 必须对应同一 commit；准备动作与版本 bump 各自只允许一个提交。
4. 发布前 `mvn clean verify` 必须通过；minor/major 版本额外运行集成测试：

   ```bash
   mvn test -pl jmqx-broker -Djmqx.integration.tests=true
   mvn test -pl jmqx-cluster -am -Djmqx.integration.tests=true
   mvn test -pl jmqx-client -Djmqx.integration.tests=true
   ```

5. 每次发布保留可审计记录：版本、tag、发布摘要、deploy 时间、控制台确认人、制品校验结果。

## 10. 命令速查

| 阶段 | 命令 | 执行人 |
| --- | --- | --- |
| 前置检查 | `bash scripts/release/check-prereqs.sh --phase prepare` | Agent |
| 构建验证 | `mvn clean verify` | Agent |
| 发布提交 | `git commit -m "chore(release): 准备发布 $V 版本，$SUMMARY"` | Agent |
| 打 tag | `git tag -a "$V" -m "$SUMMARY"` | Agent |
| 部署 | `mvn clean deploy -P nexus-central-release` | **人** |
| 上线确认 | 仓库控制台操作 | **人** |
| 制品校验 | `bash scripts/release/verify-artifacts.sh ...` | Agent |
| 推送 | `git push origin main` + tag + 版本分支 | Agent（确认后） |
| 下一版本 | `git commit -m "chore(release): bump to $NEXT-SNAPSHOT 开始下一版研发"` | Agent |

## 11. 附录：历史提交对照

| 版本 | 历史做法 | 问题 | 本规范对应规则 |
| --- | --- | --- | --- |
| 1.4.14 | tag `7c12f62` 落在 Javadoc 修复提交，发布提交 `6dbd7d9` 仅改 pom | tag 未指向完整发布内容 | tag 必须指向唯一发布提交 |
| 1.4.16 | tag `2f426b1` 落在 changelog 措辞提交，发布提交 `e994275` 更早 | changelog 与版本未同提交 | changelog 必须包含在发布提交内 |
| 1.4.20 | 准备动作拆成 `7b11d3a`、`f939a1c`、`926d933` 三次重复提交 | 历史不清晰、难以回退 | 准备动作只允许一个提交 |
| 1.4.20 前后 | 出现 `8868955` revert bump 提交 | 版本状态混乱 | 误 bump 仅在未发布时允许 revert |
| 1.4.21 | `95aa572` 发布提交 + tag，`6634466` bump 下一版本 | 流程正确，作为正例 | 阶段 1 → 阶段 2 → 阶段 3 |
