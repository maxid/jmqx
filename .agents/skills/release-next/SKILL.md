---
name: release-next
description: 发布成功后开启下一个开发版本：将 revision 升级为下一个 -SNAPSHOT（默认 patch，可选 minor/major），验证编译，提交并推送。Use when 用户说“下个版本”“bump snapshot”“开始下一版研发”“release next”。
---

# 下个版本调整（release-next）

完整规范见 `docs/releasing.md` 第 7 节。仅在发布成功且制品校验通过后执行。

## 前置检查

```bash
bash scripts/release/check-prereqs.sh --phase next
```

要求：工作区干净、`revision` 不是 SNAPSHOT、对应 tag 已在当前历史中。
如果制品尚未校验，先执行 `release-publish` 第 4 步。

## 步骤

1. **确定版本**

   ```bash
   V=$(sed -n 's:.*<revision>\(.*\)</revision>.*:\1:p' jmqx-parent/pom.xml | head -1)
   ```

   默认 patch：

   ```text
   X.Y.Z -> X.Y.(Z+1)-SNAPSHOT
   ```

   用户明确要求时：

   - `--minor`：`X.(Y+1).0-SNAPSHOT`
   - `--major`：`(X+1).0.0-SNAPSHOT`

   执行前向用户确认目标版本。

2. **只改父 POM**

   `jmqx-parent/pom.xml`：

   ```xml
   <revision>X.Y.Z</revision>   ->   <revision>X.Y.(Z+1)-SNAPSHOT</revision>
   ```

   - 不改子模块 POM（统一使用 `${revision}`）。
   - 不改 README 依赖示例；它们保持指向刚发布的正式版本。
   - 不改任何源码。

3. **验证编译**

   ```bash
   mvn -q -DskipTests compile
   ```

4. **一个提交**

   ```bash
   git add jmqx-parent/pom.xml
   git commit -m "chore(release): bump to $NEXT-SNAPSHOT 开始下一版研发"
   ```

5. **确认后推送**

   ```bash
   git push origin main
   ```

   推送前向用户确认；禁止 force push。

6. **输出结果**

   ```text
   当前开发版本：$NEXT-SNAPSHOT
   发布版本：$V（tag 已推送）
   下一步：正常开发，准备下一轮 release-prepare
   ```

## 禁止事项

- 禁止在发布未成功/未校验时 bump。
- 禁止把 README 示例版本改成 SNAPSHOT。
- 禁止一次提交混合源码变更与版本 bump。
