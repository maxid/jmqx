---
name: release-publish
description: Maven 中央仓库发布（人工）的检查与交接：只读校验 tag/HEAD/工作区/GPG/仓库配置，输出人工部署命令，发布后校验 Central 制品完整性，并在确认后推送 git。绝不执行 deploy。Use when 用户说“发布”“上传中央仓库”“release publish”“验证发布”“制品是否齐”。
---

# 发布（人工）（release-publish）

完整规范见 `docs/releasing.md` 第 6 节。本 skill 的边界：

- **绝不执行 `mvn deploy`**，绝不操作仓库控制台，绝不读取或输出凭据。
- 部署与上线确认由人完成；本 skill 负责只读检查、交接、校验与确认后的推送。

## 步骤

1. **确定版本**

   ```bash
   V=$(sed -n 's:.*<revision>\(.*\)</revision>.*:\1:p' jmqx-parent/pom.xml | head -1)
   case "$V" in *-SNAPSHOT) echo "仍为 SNAPSHOT，先执行 release-prepare"; exit 1;; esac
   ```

2. **只读前置检查**

   ```bash
   bash scripts/release/check-prereqs.sh --phase publish --version "$V"
   ```

   必须全部 PASS：`HEAD` == tag `$V`、工作区干净、发布 profile 存在、serverId 在
   `~/.m2/settings.xml` 中存在、GPG 私钥可用、Java 17 + Maven 3.9+。
   失败项按提示让用户修复；不要尝试修改凭据或跳过检查。

3. **输出人工部署交接单**

   ```text
   版本：$V
   tag：$V
   人工执行：mvn clean deploy -P nexus-central-release
   ```

   明确告诉用户：

   - 该命令必须由人执行（可在本会话用 `!` 前缀，或在独立终端）。
   - GPG passphrase 由人输入，不要写入命令行参数或脚本。
   - 若发布插件配置为人工上线，deploy 完成后需在仓库控制台检查并点击发布。
   - 完成后回复“已上线”。

   **等待用户确认，不要自行执行部署。**

4. **人工上线后校验制品**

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

   脚本默认对仓库索引延迟做重试。校验失败时先等待并重跑；仍失败按
   `docs/releasing.md` 第 8 节处理，**不得**建议覆盖已发布版本。

5. **确认后推送 git**

   仅当用户确认“已上线”且第 4 步全部 PASS，向用户列出以下命令并请求确认后执行：

   ```bash
   git show-ref --verify --quiet "refs/heads/$V" || git branch "$V"
   git push origin main
   git push origin "refs/tags/$V:refs/tags/$V"
   git push origin "refs/heads/$V:refs/heads/$V"
   ```

   禁止 force push；禁止删除或移动 tag。

6. **交接下一阶段**

   输出：制品校验结果、推送结果、下一步建议（执行 `release-next`，默认 patch 升级）。

## 失败处理速查

| 时点 | 处置 |
| --- | --- |
| deploy 校验失败（未上线） | 修复后重发同版本；本地 tag 未推送时可删除重建 |
| 已上传、控制台待确认 | 控制台丢弃 deployment，修复后重发同版本 |
| 已上线 | 版本不可变，准备下一个 patch 版本 |
| tag 已推送但发布失败 | 不移动/不删除 tag，发布新 patch |
