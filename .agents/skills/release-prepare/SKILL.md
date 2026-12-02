---
name: release-prepare
description: 准备 Maven Central 发布版本（待版本调整）：分析上次 tag 后的提交、草拟 changelog、移除 SNAPSHOT、更新 README 依赖版本、验证构建，并创建唯一的发布提交与本地附注 tag。Use when 用户说“准备发布”“待版本调整”“release prepare”“发版前准备”“发布 X.Y.Z”。
---

# 待版本调整（release-prepare）

完整规范见 `docs/releasing.md` 第 5 节。本 skill 只做本阶段工作，**不得执行 `mvn deploy`，不得 push**。

## 前置检查

```bash
bash scripts/release/check-prereqs.sh --phase prepare
```

必须满足：当前分支 `main`、工作区干净、`jmqx-parent/pom.xml` 的 `<revision>` 以 `-SNAPSHOT` 结尾、
目标 tag 尚不存在。任何 FAIL 都停止，不做修改。

## 步骤

1. **确定版本**

   ```bash
   REV=$(sed -n 's:.*<revision>\(.*\)</revision>.*:\1:p' jmqx-parent/pom.xml | head -1)
   V=${REV%-SNAPSHOT}
   PREV=$(git describe --tags --abbrev=0)
   if git rev-parse -q --verify "refs/tags/$V" >/dev/null; then
     echo "tag $V 已存在，停止"; exit 1
   fi
   ```

2. **汇总变更并让人确认**

   ```bash
   git log --oneline "$PREV"..HEAD
   ```

   - 排除 `chore(release):`、`chore: bump`、`Revert` 提交。
   - 按“新增 / 增强 / 修复 / 重要 / 测试 / 文档”归类。
   - 在根 `README.md`「改进点」末尾追加编号条目（编号接续最后一条）：
     `N. <类型>：<摘要>（YYYY-M-D）（X.Y.Z）`
   - 提炼一句话发布摘要，用于 commit 与 tag message。
   - **停止并让用户确认 changelog 与摘要**；确认前不要改文件。

3. **修改文件（仅以下变更）**

   - `jmqx-parent/pom.xml`：`<revision>X.Y.Z-SNAPSHOT</revision>` → `<revision>X.Y.Z</revision>`。
   - 依赖示例版本，只替换上一正式版本引用：
     ```bash
     grep -rn "<version>$PREV</version>" README.md jmqx-*/README.md
     ```
     应覆盖根 README 2 处、broker/client/cluster README 各 1 处。
   - 根 README 追加 changelog 条目。
   - 不修改历史 changelog、不改子模块 POM 的 `${revision}`、不升依赖版本。
   - 修改后确认 5 处依赖示例都已指向新版本：
     ```bash
     grep -rn "<version>$V</version>" README.md jmqx-*/README.md
     ```

4. **验证**

   ```bash
   mvn clean verify
   # 建议同时预演发布 profile（触发 Javadoc/GPG，验证历史 1.4.14 类问题）
   mvn clean verify -P nexus-central-release
   ```

   失败立即停止；修复后从头执行本 skill。profile 预演若 GPG passphrase 未缓存，由人执行；
   Agent 不得处理 passphrase。

5. **一个提交 + 本地附注 tag**

   ```bash
   git add README.md jmqx-parent/pom.xml jmqx-*/README.md
   git commit -m "chore(release): 准备发布 $V 版本，$SUMMARY"
   git tag -a "$V" -m "$SUMMARY"
   git status --short
   ```

   要求：提交后工作区干净；`git rev-parse "$V^{commit}"` 等于 `HEAD`。**不要 push。**

6. **输出交接单**

   ```text
   版本：$V
   tag：$V（本地，未推送）
   下一步（人工）：mvn clean deploy -P nexus-central-release
   然后：在仓库控制台确认上线，再运行 release-publish 校验
   ```

## 禁止事项

- 禁止执行 `mvn deploy` 或任何上传命令。
- 禁止 push commit/tag/分支。
- 禁止把准备动作拆成多个提交。
- 禁止在 tag 创建后再修改发布文件；如有修改，删除本地 tag 后重做本阶段。
