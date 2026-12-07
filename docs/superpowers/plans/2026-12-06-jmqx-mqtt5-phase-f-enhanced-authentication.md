# Phase F Enhanced Authentication Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为 jmqx broker 实现 MQTT 5 Enhanced Authentication：CONNECT 阶段多轮 AUTH、连接后重认证、可插拔 Provider SPI，以及内置 SCRAM-SHA-256 参考方法。

**Architecture:** AUTH 状态挂在 `MqttConnection`（连接级），状态机限定在连接 EventLoop；`ConnectProcessor` 在 CONNECT 带 Authentication Method 时启动交换，`AuthProcessor` 续接 AUTH 报文，Provider 通过 `EnhancedAuthExecutor` 按需卸载；认证成功后才调用现有 `afterAuthenticated` 建会话/接管。

**Tech Stack:** Java 17、Netty 4.1.119 `netty-codec-mqtt`（AUTH 编解码）、Reactor Netty、JUnit 5、Maven。

**Spec:** `docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication-design.md`

---

## 文件结构

新增：

```text
jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/
  EnhancedAuthProvider.java
  EnhancedAuthSession.java
  EnhancedAuthContext.java
  AuthStep.java
  EnhancedAuthRegistry.java
  EnhancedAuthExecutor.java
  EnhancedAuthState.java
  EnhancedAuthCoordinator.java
  EnhancedAuthCompletion.java
  ScramCredential.java
  ScramCredentialStore.java
  ScramCredentials.java
  impl/InMemoryScramCredentialStore.java
  impl/ScramSha256AuthProvider.java
jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/AuthProcessor.java
```

修改：

```text
MqttConfiguration.java           超时/轮次配置
ReceiveContext.java              暴露 registry/executor
AbstractReceiveContext.java      装配与 shutdown
ContextHolder.java               保存 provider 列表
Bootstrap.java                   provider 重载
ConnectProcessor.java            ClientProperties + CONNECT 增强认证分支 + CONNACK 属性
MqttConnection.java              连接级 EnhancedAuthState
MqttReceiveContext.java          认证期报文守卫
MqttMessageBuilder.java          AUTH 构造
MetricsManager.java              新指标默认方法
resources/META-INF/services/plus.jmqx.broker.mqtt.message.MessageProcessor  注册 AuthProcessor
jmqx-broker/README.md
```

约定：`EnhancedAuthState` 只表示“正在使用增强认证”的连接；未使用增强认证的连接 `getEnhancedAuthState() == null`，相当于设计中的 `NONE`。

---

### Task 1: SPI 基础类型与注册表

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthProvider.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthSession.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthContext.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/AuthStep.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthRegistry.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/AuthStepTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthRegistryTest.java`

- [x] **Step 1: 写失败测试**

`AuthStepTest`：

```java
package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class AuthStepTest {

    @Test
    void continueAndSuccessCarryDataWithoutReasonCode() {
        AuthStep step = AuthStep.cont(new byte[]{1, 2});
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        assertArrayEquals(new byte[]{1, 2}, step.data());
        assertEquals(0, step.reasonCode());

        AuthStep success = AuthStep.success(new byte[]{3});
        assertEquals(AuthStep.Status.SUCCESS, success.status());
        assertArrayEquals(new byte[]{3}, success.data());
        assertEquals(0, success.reasonCode());
    }

    @Test
    void failureAllowsOnlyMalformedAndNotAuthorized() {
        assertEquals((byte) 0x81, AuthStep.failure((byte) 0x81).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x87).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x00).reasonCode());
        assertEquals((byte) 0x87, AuthStep.failure((byte) 0x50).reasonCode());
    }

    @Test
    void dataIsDefensivelyCopied() {
        byte[] data = {1};
        AuthStep step = AuthStep.cont(data);
        data[0] = 9;
        assertArrayEquals(new byte[]{1}, step.data());
    }
}
```

`EnhancedAuthRegistryTest`：

```java
package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EnhancedAuthRegistryTest {

    static EnhancedAuthProvider provider(String method) {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return method;
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.failure((byte) 0x87);
            }
        };
    }

    @Test
    void findsProviderByMethod() {
        EnhancedAuthProvider p = provider("M1");
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(List.of(p));
        assertSame(p, registry.find("M1"));
        assertNull(registry.find("m1"));
        assertEquals(List.of("M1"), List.copyOf(registry.methods()));
    }

    @Test
    void nullCollectionYieldsEmptyRegistry() {
        EnhancedAuthRegistry registry = new EnhancedAuthRegistry(null);
        assertNull(registry.find("M"));
        assertEquals(0, registry.methods().size());
    }

    @Test
    void duplicateOrBlankMethodFailsFast() {
        assertThrows(IllegalStateException.class,
                () -> new EnhancedAuthRegistry(List.of(provider("M"), provider("M"))));
        assertThrows(IllegalArgumentException.class,
                () -> new EnhancedAuthRegistry(List.of(provider(" "))));
        assertThrows(IllegalArgumentException.class,
                () -> new EnhancedAuthRegistry(List.of(provider(null))));
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='AuthStepTest,EnhancedAuthRegistryTest' test`

Expected: 编译失败（类型不存在）。

- [x] **Step 3: 实现**

`EnhancedAuthProvider`：

```java
package plus.jmqx.broker.auth.enhanced;

/**
 * 增强认证方法提供者。
 * <p>实现必须无状态或线程安全；每个连接每次交换通过 {@link #start} 创建新会话。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthProvider {

    /**
     * 方法名，必须与 CONNECT/AUTH 的 Authentication Method 完全一致。
     *
     * @return 方法名
     */
    String method();

    /**
     * 为一次认证交换创建会话。
     *
     * @param context 认证上下文
     * @return 会话
     */
    EnhancedAuthSession start(EnhancedAuthContext context);

    /**
     * start/next 是否可能阻塞；true 时核心卸载到认证线程池。
     *
     * @return 是否需要卸载
     */
    default boolean requiresOffload() {
        return false;
    }
}
```

`EnhancedAuthSession`：

```java
package plus.jmqx.broker.auth.enhanced;

/**
 * 一次增强认证交换的会话；由核心在连接 EventLoop（或认证线程池）调用。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthSession {

    /**
     * 处理客户端数据并返回下一步；不得返回 null。
     *
     * @param clientData 客户端数据，允许空数组
     * @return 下一步
     */
    AuthStep next(byte[] clientData);

    /**
     * 交换中止/连接关闭时释放状态。
     */
    default void close() {
    }
}
```

`EnhancedAuthContext`：

```java
package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * 一次认证交换的只读上下文。
 *
 * @param clientId         客户端 ID
 * @param username         CONNECT username，可空
 * @param method           认证方法
 * @param protocolVersion  协议版本
 * @param reauthentication 是否为连接后重认证
 * @author maxid
 * @since 2026/12/6
 */
public record EnhancedAuthContext(String clientId, String username, String method,
                                  byte protocolVersion, boolean reauthentication) {

    public EnhancedAuthContext {
        Objects.requireNonNull(method, "method");
        if (method.isBlank()) {
            throw new IllegalArgumentException("method must not be blank");
        }
    }
}
```

`AuthStep`：

```java
package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * 认证交换的下一步。
 *
 * @param status     状态
 * @param data       发送给客户端的数据；失败时为空数组
 * @param reasonCode 失败原因码，仅允许 0x81/0x87
 * @author maxid
 * @since 2026/12/6
 */
public record AuthStep(Status status, byte[] data, byte reasonCode) {

    public enum Status {
        CONTINUE, SUCCESS, FAILURE
    }

    public AuthStep {
        Objects.requireNonNull(status, "status");
        data = data == null ? new byte[0] : data.clone();
        if (status == Status.FAILURE) {
            if (reasonCode != (byte) 0x81 && reasonCode != (byte) 0x87) {
                reasonCode = (byte) 0x87;
            }
        } else {
            reasonCode = 0;
        }
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    public static AuthStep cont(byte[] data) {
        return new AuthStep(Status.CONTINUE, data, (byte) 0);
    }

    public static AuthStep success(byte[] data) {
        return new AuthStep(Status.SUCCESS, data, (byte) 0);
    }

    public static AuthStep failure(byte reasonCode) {
        return new AuthStep(Status.FAILURE, new byte[0], reasonCode);
    }
}
```

`EnhancedAuthRegistry`：

```java
package plus.jmqx.broker.auth.enhanced;

import plus.jmqx.broker.spi.DynamicLoader;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 按方法名索引的增强认证 Provider 注册表。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthRegistry {

    private final Map<String, EnhancedAuthProvider> providers = new LinkedHashMap<>();

    /**
     * 创建注册表；重复方法名直接失败。
     *
     * @param providers provider 集合，可空
     */
    public EnhancedAuthRegistry(Collection<EnhancedAuthProvider> providers) {
        if (providers == null) {
            return;
        }
        for (EnhancedAuthProvider provider : providers) {
            Objects.requireNonNull(provider, "provider");
            String method = provider.method();
            if (method == null || method.isBlank()) {
                throw new IllegalArgumentException("enhanced auth provider method must not be blank");
            }
            if (this.providers.putIfAbsent(method, provider) != null) {
                throw new IllegalStateException("duplicate enhanced auth method: " + method);
            }
        }
    }

    /**
     * 通过 SPI 加载全部 provider。
     *
     * @return 注册表
     */
    public static EnhancedAuthRegistry load() {
        return new EnhancedAuthRegistry(DynamicLoader.findAll(EnhancedAuthProvider.class).toList());
    }

    /**
     * 查找 provider。
     *
     * @param method 方法名
     * @return provider；不存在返回 null
     */
    public EnhancedAuthProvider find(String method) {
        return method == null ? null : providers.get(method);
    }

    /**
     * 已注册方法名。
     *
     * @return 方法名集合
     */
    public Set<String> methods() {
        return Set.copyOf(providers.keySet());
    }
}
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='AuthStepTest,EnhancedAuthRegistryTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/
git commit -m "feat(v5): 增加增强认证 SPI 与注册表"
```

---

### Task 2: SCRAM 凭据模型、Store 与生成工具

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredential.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredentialStore.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredentials.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/impl/InMemoryScramCredentialStore.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramCredentialsTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScramCredentialsTest {

    private static final byte[] SALT = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==");

    @Test
    void derivesVerifierFromPasswordDeterministically() {
        ScramCredential first = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        ScramCredential second = ScramCredentials.fromPassword("user", "pencil", SALT, 4096);
        assertArrayEquals(first.storedKey(), second.storedKey());
        assertArrayEquals(first.serverKey(), second.serverKey());
        assertEquals(4096, first.iterations());
        assertArrayEquals(SALT, first.salt());
        assertEquals(32, first.storedKey().length);
        assertEquals(32, first.serverKey().length);
    }

    @Test
    void saltAndKeysAreDefensivelyCopied() {
        byte[] salt = SALT.clone();
        ScramCredential credential = ScramCredentials.fromPassword("user", "pencil", salt, 4096);
        salt[0] = 0;
        assertArrayEquals(SALT, credential.salt());
        byte[] accessor = credential.salt();
        accessor[0] = 0;
        assertArrayEquals(SALT, credential.salt());
    }

    @Test
    void rejectsWeakOrMalformedCredential() {
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[15], 4096, new byte[32], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4095, new byte[32], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4096, new byte[31], new byte[32]));
        assertThrows(IllegalArgumentException.class,
                () -> new ScramCredential(new byte[16], 4096, new byte[32], new byte[31]));
    }

    @Test
    void inMemoryStoreReturnsRegisteredCredential() {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        ScramCredential credential = ScramCredentials.fromPassword("u", "p", SALT, 4096);
        assertNull(store.lookup("u"));
        assertNull(store.lookup(null));
        store.put("u", credential);
        assertSame(credential, store.lookup("u"));
        store.remove("u");
        assertNull(store.lookup("u"));
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ScramCredentialsTest test`

Expected: 编译失败。

- [x] **Step 3: 实现**

`ScramCredential`：

```java
package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * SCRAM 服务端 verifier；不包含明文密码。
 *
 * @param salt       随机盐，至少 16 字节
 * @param iterations PBKDF2 迭代次数，至少 4096
 * @param storedKey  H(ClientKey)，32 字节
 * @param serverKey  HMAC(SaltedPassword, "Server Key")，32 字节
 * @author maxid
 * @since 2026/12/6
 */
public record ScramCredential(byte[] salt, int iterations, byte[] storedKey, byte[] serverKey) {

    public ScramCredential {
        Objects.requireNonNull(salt, "salt");
        Objects.requireNonNull(storedKey, "storedKey");
        Objects.requireNonNull(serverKey, "serverKey");
        salt = salt.clone();
        storedKey = storedKey.clone();
        serverKey = serverKey.clone();
        if (salt.length < 16) {
            throw new IllegalArgumentException("scram salt must be at least 16 bytes");
        }
        if (iterations < 4096) {
            throw new IllegalArgumentException("scram iterations must be >= 4096");
        }
        if (storedKey.length != 32 || serverKey.length != 32) {
            throw new IllegalArgumentException("scram keys must be 32 bytes");
        }
    }

    @Override
    public byte[] salt() {
        return salt.clone();
    }

    @Override
    public byte[] storedKey() {
        return storedKey.clone();
    }

    @Override
    public byte[] serverKey() {
        return serverKey.clone();
    }
}
```

`ScramCredentialStore`：

```java
package plus.jmqx.broker.auth.enhanced;

/**
 * SCRAM verifier 存储。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface ScramCredentialStore {

    /**
     * 按用户名查找 verifier。
     *
     * @param username 用户名
     * @return verifier；不存在返回 null
     */
    ScramCredential lookup(String username);
}
```

`ScramCredentials`：

```java
package plus.jmqx.broker.auth.enhanced;

import javax.crypto.Mac;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Objects;

/**
 * SCRAM 派生工具；仅用于凭据生成/测试，不进入连接热路径。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class ScramCredentials {

    private static final int KEY_BYTES = 32;

    private ScramCredentials() {
    }

    /**
     * 从明文密码生成 verifier。
     *
     * @param username   用户名（不参与派生，仅用于调用点可读性）
     * @param password   明文密码
     * @param salt       盐
     * @param iterations 迭代次数
     * @return verifier
     */
    public static ScramCredential fromPassword(String username, String password,
                                               byte[] salt, int iterations) {
        Objects.requireNonNull(username, "username");
        Objects.requireNonNull(password, "password");
        byte[] salted = saltedPassword(password, salt, iterations);
        byte[] clientKey = hmac(salted, "Client Key");
        byte[] storedKey = sha256(clientKey);
        byte[] serverKey = hmac(salted, "Server Key");
        return new ScramCredential(salt, iterations, storedKey, serverKey);
    }

    /**
     * PBKDF2-HMAC-SHA-256 派生 SaltedPassword。
     *
     * @param password   明文密码
     * @param salt       盐
     * @param iterations 迭代次数
     * @return SaltedPassword（32 字节）
     */
    public static byte[] saltedPassword(String password, byte[] salt, int iterations) {
        try {
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iterations, KEY_BYTES * 8);
            return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256")
                    .generateSecret(spec).getEncoded();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("PBKDF2WithHmacSHA256 unavailable", e);
        }
    }

    /**
     * HMAC-SHA-256。
     *
     * @param key  密钥
     * @param data UTF-8 数据
     * @return MAC
     */
    public static byte[] hmac(byte[] key, String data) {
        return hmac(key, data.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * HMAC-SHA-256。
     *
     * @param key  密钥
     * @param data 数据
     * @return MAC
     */
    public static byte[] hmac(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    /**
     * SHA-256。
     *
     * @param data 数据
     * @return 摘要
     */
    public static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Base64 编码（无换行）。
     *
     * @param data 数据
     * @return 编码字符串
     */
    public static String base64(byte[] data) {
        return Base64.getEncoder().encodeToString(data);
    }
}
```

`InMemoryScramCredentialStore`：

```java
package plus.jmqx.broker.auth.enhanced.impl;

import plus.jmqx.broker.auth.enhanced.ScramCredential;
import plus.jmqx.broker.auth.enhanced.ScramCredentialStore;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存 SCRAM verifier 存储；默认空，供测试/示例使用。
 *
 * @author maxid
 * @since 2026/12/6
 */
public class InMemoryScramCredentialStore implements ScramCredentialStore {

    private final ConcurrentHashMap<String, ScramCredential> credentials = new ConcurrentHashMap<>();

    /**
     * 注册/覆盖 verifier。
     *
     * @param username   用户名
     * @param credential verifier
     */
    public void put(String username, ScramCredential credential) {
        credentials.put(Objects.requireNonNull(username, "username"),
                Objects.requireNonNull(credential, "credential"));
    }

    /**
     * 移除 verifier。
     *
     * @param username 用户名
     */
    public void remove(String username) {
        credentials.remove(username);
    }

    @Override
    public ScramCredential lookup(String username) {
        return username == null ? null : credentials.get(username);
    }
}
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ScramCredentialsTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredential.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredentialStore.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/ScramCredentials.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/impl/InMemoryScramCredentialStore.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramCredentialsTest.java
git commit -m "feat(v5): 增加 SCRAM 凭据模型与存储"
```

---

### Task 3: SCRAM-SHA-256 Provider

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/impl/ScramSha256AuthProvider.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramTestSupport.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramSha256AuthProviderTest.java`

- [x] **Step 1: 写失败测试**

`ScramTestSupport`：

```java
package plus.jmqx.broker.auth.enhanced;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

final class ScramTestSupport {

    private static final int KEY_BYTES = 32;

    private ScramTestSupport() {
    }

    static String utf8(byte[] data) {
        return new String(data, StandardCharsets.UTF_8);
    }

    static byte[] utf8(String data) {
        return data.getBytes(StandardCharsets.UTF_8);
    }

    static String attribute(String message, String name) {
        for (String part : message.split(",", -1)) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).equals(name)) {
                return part.substring(eq + 1);
            }
        }
        throw new IllegalArgumentException("missing attribute " + name + " in " + message);
    }

    static Exchange exchange(String password, byte[] salt, int iterations,
                             String clientFirst, String serverFirst) {
        String combined = attribute(serverFirst, "r");
        String clientFirstBare = clientFirst.substring(clientFirst.indexOf(",,") + 2);
        String withoutProof = "c=biws,r=" + combined;
        String authMessage = clientFirstBare + "," + serverFirst + "," + withoutProof;

        byte[] salted = ScramCredentials.saltedPassword(password, salt, iterations);
        byte[] clientKey = ScramCredentials.hmac(salted, "Client Key");
        byte[] storedKey = ScramCredentials.sha256(clientKey);
        byte[] clientSignature = ScramCredentials.hmac(storedKey, authMessage);
        byte[] proof = xor(clientKey, clientSignature);
        byte[] serverKey = ScramCredentials.hmac(salted, "Server Key");
        byte[] serverSignature = ScramCredentials.hmac(serverKey, authMessage);

        return new Exchange(withoutProof + ",p=" + Base64.getEncoder().encodeToString(proof),
                Base64.getEncoder().encodeToString(serverSignature));
    }

    private static byte[] xor(byte[] a, byte[] b) {
        byte[] out = new byte[KEY_BYTES];
        for (int i = 0; i < KEY_BYTES; i++) {
            out[i] = (byte) (a[i] ^ b[i]);
        }
        return out;
    }

    record Exchange(String clientFinal, String serverSignature) {
    }
}
```

`ScramSha256AuthProviderTest`：

```java
package plus.jmqx.broker.auth.enhanced;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.impl.ScramSha256AuthProvider;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static plus.jmqx.broker.auth.enhanced.ScramTestSupport.utf8;

class ScramSha256AuthProviderTest {

    static final String USER = "user";
    static final String PASSWORD = "pencil";
    static final byte[] SALT = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==");
    static final String CLIENT_NONCE = "rOprNGfwEbeRWgbNEkqO";
    static final String CLIENT_FIRST = "n,,n=user,r=" + CLIENT_NONCE;

    static ScramSha256AuthProvider provider() {
        return provider(USER, PASSWORD);
    }

    static ScramSha256AuthProvider provider(String user, String password) {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        store.put(user, ScramCredentials.fromPassword(user, password, SALT, 4096));
        return new ScramSha256AuthProvider(store);
    }

    static EnhancedAuthContext context(String username) {
        return new EnhancedAuthContext("c1", username, ScramSha256AuthProvider.METHOD, (byte) 5, false);
    }

    static AuthStep startAndFirst(EnhancedAuthSession session) {
        return session.next(utf8(CLIENT_FIRST));
    }

    @Test
    void completesExchangeAndVerifiesServerSignature() {
        EnhancedAuthSession session = provider().start(context(USER));
        AuthStep serverFirstStep = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, serverFirstStep.status());

        String serverFirst = utf8(serverFirstStep.data());
        assertTrue(serverFirst.startsWith("r=" + CLIENT_NONCE));
        assertTrue(serverFirst.contains(",s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"));

        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        AuthStep success = session.next(utf8(exchange.clientFinal()));

        assertEquals(AuthStep.Status.SUCCESS, success.status());
        assertEquals("v=" + exchange.serverSignature(), utf8(success.data()));
    }

    @Test
    void wrongPasswordFailsWithNotAuthorized() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                "wrong", SALT, 4096, CLIENT_FIRST, serverFirst);
        AuthStep step = session.next(utf8(exchange.clientFinal()));
        assertEquals(AuthStep.Status.FAILURE, step.status());
        assertEquals((byte) 0x87, step.reasonCode());
    }

    @Test
    void unknownUserUsesFakeVerifierAndFailsAtFinal() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        EnhancedAuthSession session = provider.start(context(USER));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        String serverFirst = utf8(step.data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        assertEquals(AuthStep.Status.FAILURE,
                session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void unknownUserSaltIsStableAcrossSessions() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        AuthStep first = provider.start(context(USER)).next(utf8("n,,n=" + USER + ",r=nonce-a"));
        AuthStep second = provider.start(context(USER)).next(utf8("n,,n=" + USER + ",r=nonce-b"));
        assertEquals(ScramTestSupport.attribute(utf8(first.data()), "s"),
                ScramTestSupport.attribute(utf8(second.data()), "s"));
    }

    @Test
    void differentUnknownUsersHaveDifferentSalts() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider(username -> null);
        String alice = utf8(provider.start(context("alice"))
                .next(utf8("n,,n=alice,r=nonce-a")).data());
        String bob = utf8(provider.start(context("bob"))
                .next(utf8("n,,n=bob,r=nonce-b")).data());
        assertNotEquals(ScramTestSupport.attribute(alice, "s"),
                ScramTestSupport.attribute(bob, "s"));
    }

    @Test
    void usernameMismatchWithConnectUsernameFails() {
        EnhancedAuthSession session = provider().start(context("other"));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.FAILURE, step.status());
        assertEquals((byte) 0x87, step.reasonCode());
    }

    @Test
    void channelBindingAndMalformedMessagesFail() {
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("p=tls,,n=user,r=abc")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("n,,n=user")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(utf8("n,,n=user,r=abc,x=1")).status());
        assertEquals(AuthStep.Status.FAILURE,
                provider().start(context(USER)).next(new byte[]{(byte) 0xFF}).status());
    }

    @Test
    void proofNonceMismatchFails() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        String tampered = exchange.clientFinal().replace(
                "r=" + ScramTestSupport.attribute(serverFirst, "r"), "r=wrong-nonce");
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(tampered)).status());
    }

    @Test
    void sessionRejectsCallAfterSuccess() {
        EnhancedAuthSession session = provider().start(context(USER));
        String serverFirst = utf8(startAndFirst(session).data());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, serverFirst);
        assertEquals(AuthStep.Status.SUCCESS, session.next(utf8(exchange.clientFinal())).status());
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void emptyStoreStillContinuesWithFakeVerifier() {
        ScramSha256AuthProvider provider = new ScramSha256AuthProvider();
        EnhancedAuthSession session = provider.start(context(USER));
        AuthStep step = startAndFirst(session);
        assertEquals(AuthStep.Status.CONTINUE, step.status());
        ScramTestSupport.Exchange exchange = ScramTestSupport.exchange(
                PASSWORD, SALT, 4096, CLIENT_FIRST, utf8(step.data()));
        assertEquals(AuthStep.Status.FAILURE, session.next(utf8(exchange.clientFinal())).status());
    }

    @Test
    void scramRequiresOffload() {
        assertTrue(provider().requiresOffload());
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ScramSha256AuthProviderTest test`

Expected: 编译失败。

- [x] **Step 3: 实现**

```java
package plus.jmqx.broker.auth.enhanced.impl;

import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.ScramCredential;
import plus.jmqx.broker.auth.enhanced.ScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.ScramCredentials;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * SCRAM-SHA-256（无 channel binding）。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class ScramSha256AuthProvider implements EnhancedAuthProvider {

    public static final String METHOD = "SCRAM-SHA-256";

    private static final SecureRandom RANDOM = new SecureRandom();
    /**
     * 进程级假 verifier 密钥：使同一未知用户名的盐在不同连接间稳定，
     * 避免攻击者通过重连比较 s= 判断用户是否存在。
     */
    private static final byte[] FAKE_SECRET = new byte[32];

    static {
        RANDOM.nextBytes(FAKE_SECRET);
    }
    private static final byte[] EMPTY = new byte[0];
    private static final int MAX_AUTH_DATA_BYTES = 8192;
    private static final int MAX_PARSED_CHARS = 8192;
    private static final int MAX_ATTRIBUTE_LENGTH = 1024;
    private static final int MAX_ATTRIBUTES = 4;
    private static final int MAX_USERNAME_CHARS = 256;
    private static final int MAX_NONCE_CHARS = 256;
    private static final Set<String> CLIENT_FIRST_ATTRIBUTES = Set.of("n", "r");
    private static final Set<String> CLIENT_FINAL_ATTRIBUTES = Set.of("c", "r", "p");

    private final ScramCredentialStore store;

    /**
     * 使用空凭据存储（永不认证成功），仅用于 SPI 占位。
     */
    public ScramSha256AuthProvider() {
        this(username -> null);
    }

    /**
     * @param store verifier 存储
     */
    public ScramSha256AuthProvider(ScramCredentialStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    @Override
    public String method() {
        return METHOD;
    }

    /**
     * PBKDF2（含未知用户的假 verifier 路径）不得在 EventLoop 执行。
     *
     * @return true
     */
    @Override
    public boolean requiresOffload() {
        return true;
    }

    @Override
    public EnhancedAuthSession start(EnhancedAuthContext context) {
        return new Session(store, context);
    }

    private static final class Session implements EnhancedAuthSession {

        private final ScramCredentialStore store;
        private final EnhancedAuthContext context;

        private String clientFirstBare;
        private String gs2Header;
        private String serverFirst;
        private String combinedNonce;
        private byte[] storedKey;
        private byte[] serverKey;
        private boolean awaitingFinal;
        private boolean finished;

        private Session(ScramCredentialStore store, EnhancedAuthContext context) {
            this.store = store;
            this.context = context;
        }

        @Override
        public AuthStep next(byte[] clientData) {
            if (clientData != null && clientData.length > MAX_AUTH_DATA_BYTES) {
                finished = true;
                return AuthStep.failure(AuthStep.MALFORMED_PACKET);
            }
            if (finished) {
                return AuthStep.failure((byte) 0x81);
            }
            String text = new String(clientData == null ? EMPTY : clientData, StandardCharsets.UTF_8);
            try {
                AuthStep step = awaitingFinal ? second(text) : first(text);
                if (step.status() == AuthStep.Status.CONTINUE) {
                    awaitingFinal = true;
                } else {
                    finished = true;
                }
                return step;
            } catch (RuntimeException e) {
                finished = true;
                return AuthStep.failure((byte) 0x81);
            }
        }

        private AuthStep first(String text) {
            int first = text.indexOf(',');
            int second = text.indexOf(',', first + 1);
            if (first <= 0 || second <= first) {
                throw new IllegalArgumentException("bad gs2 header");
            }
            String flag = text.substring(0, first);
            String authzid = text.substring(first + 1, second);
            if (!"n".equals(flag) && !"y".equals(flag)) {
                throw new IllegalArgumentException("unsupported channel binding");
            }
            if (!authzid.isEmpty()) {
                throw new IllegalArgumentException("authzid not supported");
            }
            String gs2 = text.substring(0, second + 1);
            String bare = text.substring(second + 1);
            Map<String, String> attributes = parseAttributes(bare, CLIENT_FIRST_ATTRIBUTES);
            if (attributes.size() != 2) {
                throw new IllegalArgumentException("bad client-first");
            }
            String username = unescape(attributes.get("n"));
            String nonce = attributes.get("r");
            if (username == null || username.isEmpty() || nonce == null || nonce.isEmpty()) {
                throw new IllegalArgumentException("bad client-first");
            }
            if (context.username() != null && !context.username().equals(username)) {
                return AuthStep.failure((byte) 0x87);
            }

            ScramCredential credential = store.lookup(username);
            if (credential == null) {
                credential = fakeCredential(username);
            }

            String serverNonce = randomNonce();
            String combined = nonce + serverNonce;
            String value = "r=" + combined + ",s="
                    + Base64.getEncoder().encodeToString(credential.salt())
                    + ",i=" + credential.iterations();

            this.clientFirstBare = bare;
            this.gs2Header = gs2;
            this.serverFirst = value;
            this.combinedNonce = combined;
            this.storedKey = credential.storedKey();
            this.serverKey = credential.serverKey();
            return AuthStep.cont(value.getBytes(StandardCharsets.UTF_8));
        }

        private AuthStep second(String text) {
            Map<String, String> attributes = parseAttributes(text, CLIENT_FINAL_ATTRIBUTES);
            if (attributes.size() != 3) {
                throw new IllegalArgumentException("bad client-final");
            }
            String channelBinding = attributes.get("c");
            String nonce = attributes.get("r");
            String proofValue = attributes.get("p");
            if (channelBinding == null || nonce == null || proofValue == null) {
                throw new IllegalArgumentException("bad client-final");
            }
            String expectedBinding = Base64.getEncoder()
                    .encodeToString(gs2Header.getBytes(StandardCharsets.UTF_8));
            if (!expectedBinding.equals(channelBinding) || !combinedNonce.equals(nonce)) {
                return AuthStep.failure((byte) 0x87);
            }

            byte[] proof = Base64.getDecoder().decode(proofValue);
            if (proof.length != 32) {
                throw new IllegalArgumentException("bad proof length");
            }
            String withoutProof = "c=" + channelBinding + ",r=" + nonce;
            String authMessage = clientFirstBare + "," + serverFirst + "," + withoutProof;

            byte[] clientSignature = ScramCredentials.hmac(storedKey, authMessage);
            byte[] clientKey = xor(proof, clientSignature);
            byte[] computed = ScramCredentials.sha256(clientKey);
            if (!MessageDigest.isEqual(computed, storedKey)) {
                return AuthStep.failure((byte) 0x87);
            }
            byte[] serverSignature = ScramCredentials.hmac(serverKey, authMessage);
            return AuthStep.success(("v=" + Base64.getEncoder().encodeToString(serverSignature))
                    .getBytes(StandardCharsets.UTF_8));
        }

        private static ScramCredential fakeCredential(String username) {
            byte[] salt = java.util.Arrays.copyOf(
                    ScramCredentials.hmac(FAKE_SECRET, "salt:" + username), 16);
            byte[] storedKey = ScramCredentials.hmac(FAKE_SECRET, "stored:" + username);
            byte[] serverKey = ScramCredentials.hmac(FAKE_SECRET, "server:" + username);
            // 不执行 PBKDF2：已知/未知用户 start/next 成本一致，避免时序枚举；
            // 同一未知用户名在进程内盐稳定，避免重连比较枚举用户
            return new ScramCredential(salt, 4096, storedKey, serverKey);
        }

        private static String randomNonce() {
            byte[] bytes = new byte[18];
            RANDOM.nextBytes(bytes);
            return Base64.getEncoder().withoutPadding().encodeToString(bytes);
        }

        private static Map<String, String> parseAttributes(String text, Set<String> allowed) {
            if (text.length() > MAX_PARSED_CHARS) {
                throw new IllegalArgumentException("scram message too long");
            }
            Map<String, String> attributes = new LinkedHashMap<>();
            int start = 0;
            while (true) {
                int comma = text.indexOf(',', start);
                int end = comma < 0 ? text.length() : comma;
                int eq = text.indexOf('=', start);
                if (eq <= start || eq >= end) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
                String key = text.substring(start, eq);
                String value = text.substring(eq + 1, end);
                if (key.length() != 1 || value.isEmpty()
                        || value.length() > MAX_ATTRIBUTE_LENGTH
                        || !allowed.contains(key)
                        || attributes.size() >= MAX_ATTRIBUTES
                        || attributes.putIfAbsent(key, value) != null) {
                    throw new IllegalArgumentException("bad scram attribute");
                }
                if (comma < 0) {
                    return attributes;
                }
                start = comma + 1;
            }
        }

        private static String unescape(String value) {
            if (value == null) {
                return null;
            }
            StringBuilder out = new StringBuilder(value.length());
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c != '=') {
                    out.append(c);
                    continue;
                }
                if (i + 2 >= value.length()) {
                    throw new IllegalArgumentException("bad username escape");
                }
                String hex = value.substring(i + 1, i + 3);
                if ("2C".equals(hex)) {
                    out.append(',');
                } else if ("3D".equals(hex)) {
                    out.append('=');
                } else {
                    throw new IllegalArgumentException("unsupported username escape");
                }
                i += 2;
            }
            return out.toString();
        }

        private static byte[] xor(byte[] a, byte[] b) {
            byte[] out = new byte[32];
            for (int i = 0; i < 32; i++) {
                out[i] = (byte) (a[i] ^ b[i]);
            }
            return out;
        }
    }
}
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=ScramSha256AuthProviderTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/impl/ScramSha256AuthProvider.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramTestSupport.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/ScramSha256AuthProviderTest.java
git commit -m "feat(v5): 增加 SCRAM-SHA-256 认证方法"
```

---

### Task 4: 连接级状态、卸载执行器与协调器

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCompletion.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthState.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthExecutor.java`
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinator.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java`（仅超时/轮次字段）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java`（仅 `authMessage`）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java`（仅增强认证默认方法）
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinatorTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.auth.enhanced;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.netty.Connection;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnhancedAuthCoordinatorTest {

    private static MqttConfiguration config(int timeout, int maxRounds) {
        MqttConfiguration config = new MqttConfiguration();
        config.setEnhancedAuthTimeoutSeconds((long) timeout);
        config.setEnhancedAuthMaxRounds(maxRounds);
        return config;
    }

    private static EnhancedAuthCoordinator coordinator(MqttConfiguration config,
                                                       EnhancedAuthProvider provider) {
        return new EnhancedAuthCoordinator(new EnhancedAuthRegistry(List.of(provider)),
                new EnhancedAuthExecutor(config, 5), config);
    }

    private static MqttProperties properties(String method, String data) {
        MqttProperties properties = new MqttProperties();
        if (method != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
        }
        if (data != null) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
                    data.getBytes(StandardCharsets.UTF_8)));
        }
        return properties;
    }

    private static MqttMessage readAuth(EmbeddedChannel channel) {
        MqttMessage message = channel.readOutbound();
        assertNotNull(message, "expected AUTH outbound");
        assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
        return message;
    }

    private static String method(MqttMessage message) {
        MqttProperties properties = ((MqttReasonCodeAndPropertiesVariableHeader)
                message.variableHeader()).properties();
        return properties == null ? null : (String) properties
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value();
    }

    private static String data(MqttMessage message) {
        MqttProperties properties = ((MqttReasonCodeAndPropertiesVariableHeader)
                message.variableHeader()).properties();
        byte[] bytes = properties == null ? null : (byte[]) properties
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    @Test
    void continueThenSuccessCompletesConnect() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont("server-1".getBytes(StandardCharsets.UTF_8)),
                        AuthStep.success("final".getBytes(StandardCharsets.UTF_8))));

        coordinator.startConnect(connection, "M", "first".getBytes(StandardCharsets.UTF_8),
                "client", "user", completion);

        MqttMessage first = readAuth(channel);
        assertEquals((byte) 0x18,
                ((MqttReasonCodeAndPropertiesVariableHeader) first.variableHeader()).reasonCode());
        assertEquals("M", method(first));
        assertEquals("server-1", data(first));
        assertEquals(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT,
                connection.getEnhancedAuthState().phase());

        coordinator.onAuth(connection, (byte) 0x18, properties("M", "final-input"));

        assertTrue(completion.success);
        assertArrayEquals("final".getBytes(StandardCharsets.UTF_8), completion.data);
        assertEquals(EnhancedAuthState.Phase.CONNECTED,
                connection.getEnhancedAuthState().phase());
    }

    @Test
    void failureStepFailsAndClearsState() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1}),
                        AuthStep.failure((byte) 0x81)));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));

        assertTrue(completion.failure);
        assertEquals((byte) 0x81, completion.reasonCode);
        assertNull(connection.getEnhancedAuthState());
    }

    @Test
    void maxRoundsFailsExchange() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 2),
                new ScriptedProvider(AuthStep.cont(new byte[]{1}), AuthStep.cont(new byte[]{2}),
                        AuthStep.cont(new byte[]{3})));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));
        readAuth(channel);
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));

        assertTrue(completion.failure);
        assertEquals((byte) 0x87, completion.reasonCode);
    }

    @Test
    void timeoutFailsConnect() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(1, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1})));

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        readAuth(channel);
        assertTrue(completion.await(3, TimeUnit.SECONDS));
        assertEquals((byte) 0x87, completion.reasonCode);
    }

    @Test
    void pipelinedAuthWhileOffloadedIsProtocolError() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        EnhancedAuthProvider provider = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> {
                    entered.countDown();
                    try {
                        release.await(3, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return AuthStep.cont(new byte[]{1});
                };
            }

            @Override
            public boolean requiresOffload() {
                return true;
            }
        };
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10), provider);

        coordinator.startConnect(connection, "M", new byte[0], "client", "user", completion);
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        coordinator.onAuth(connection, (byte) 0x18, properties("M", "x"));
        release.countDown();
        channel.runPendingTasks();

        assertFalse(channel.isActive());
        assertFalse(completion.success);
        assertFalse(completion.failure);
    }

    @Test
    void unknownMethodFailsWithoutWritingAuth() {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        TestCompletion completion = new TestCompletion();
        EnhancedAuthCoordinator coordinator = coordinator(config(30, 10),
                new ScriptedProvider(AuthStep.cont(new byte[]{1})));

        coordinator.startConnect(connection, "other", new byte[0], "client", "user", completion);

        assertTrue(completion.failure);
        assertEquals((byte) 0x87, completion.reasonCode);
        assertNull(channel.readOutbound());
    }

    private static final class ScriptedProvider implements EnhancedAuthProvider {
        private final Deque<AuthStep> steps = new ArrayDeque<>();

        private ScriptedProvider(AuthStep... steps) {
            this.steps.addAll(List.of(steps));
        }

        @Override
        public String method() {
            return "M";
        }

        @Override
        public EnhancedAuthSession start(EnhancedAuthContext context) {
            return data -> steps.isEmpty() ? AuthStep.failure((byte) 0x87) : steps.poll();
        }
    }

    private static final class TestCompletion implements EnhancedAuthCompletion {
        private final CountDownLatch latch = new CountDownLatch(1);
        private volatile boolean success;
        private volatile boolean failure;
        private volatile byte reasonCode;
        private volatile byte[] data;

        @Override
        public void success(byte[] finalData) {
            this.data = finalData;
            this.success = true;
            latch.countDown();
        }

        @Override
        public void failure(byte reasonCode) {
            this.reasonCode = reasonCode;
            this.failure = true;
            latch.countDown();
        }

        private boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return latch.await(timeout, unit);
        }
    }
}
```

**注意**：`EmbeddedChannel` 的 EventLoop 与主线程不同，`MqttConnection.write` 会正常入队；`writeAndClose` 的关闭监听可能需要 `channel.runPendingTasks()`。若断言不稳定，改为断言 outbound 最后一个报文为 DISCONNECT `0x82`，语义不得放宽。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=EnhancedAuthCoordinatorTest test`

Expected: 编译失败。

- [x] **Step 3: 实现**

`EnhancedAuthCompletion`：

```java
package plus.jmqx.broker.auth.enhanced;

/**
 * 一次认证交换的完成回调；由 ConnectProcessor/AuthProcessor 提供。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthCompletion {

    /**
     * 认证成功。
     *
     * @param finalData 最终服务端数据，可空
     */
    void success(byte[] finalData);

    /**
     * 认证失败。
     *
     * @param reasonCode 0x81 或 0x87
     */
    void failure(byte reasonCode);
}
```

`EnhancedAuthState`：

```java
package plus.jmqx.broker.auth.enhanced;

import java.util.concurrent.ScheduledFuture;

/**
 * 连接级增强认证状态；只在连接 EventLoop 上读写。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthState {

    public enum Phase {
        CONNECT_WAIT_CLIENT, CONNECTED, REAUTH_WAIT_CLIENT, CLOSED
    }

    private final String method;
    private final EnhancedAuthProvider provider;
    private final EnhancedAuthCompletion completion;
    private final String clientId;
    private final String username;
    private EnhancedAuthSession session;
    private Phase phase;
    private int rounds;
    private boolean inFlight;
    private ScheduledFuture<?> timeoutTask;

    public EnhancedAuthState(String method, EnhancedAuthProvider provider,
                             EnhancedAuthCompletion completion, Phase phase,
                             String clientId, String username) {
        this.method = method;
        this.provider = provider;
        this.completion = completion;
        this.phase = phase;
        this.clientId = clientId;
        this.username = username;
    }

    public String method() {
        return method;
    }

    public EnhancedAuthProvider provider() {
        return provider;
    }

    public EnhancedAuthCompletion completion() {
        return completion;
    }

    public String clientId() {
        return clientId;
    }

    public String username() {
        return username;
    }

    public EnhancedAuthSession session() {
        return session;
    }

    public void session(EnhancedAuthSession session) {
        this.session = session;
    }

    public Phase phase() {
        return phase;
    }

    public void phase(Phase phase) {
        this.phase = phase;
    }

    public int rounds() {
        return rounds;
    }

    public int incrementRounds() {
        return ++rounds;
    }

    public boolean inFlight() {
        return inFlight;
    }

    public void inFlight(boolean inFlight) {
        this.inFlight = inFlight;
    }

    public ScheduledFuture<?> timeoutTask() {
        return timeoutTask;
    }

    public void timeoutTask(ScheduledFuture<?> timeoutTask) {
        this.timeoutTask = timeoutTask;
    }

    /**
     * 释放 Provider 会话与超时任务，保留状态对象。
     */
    public void releaseSession() {
        if (session != null) {
            try {
                session.close();
            } catch (RuntimeException ignored) {
                // 会话释放为 best-effort
            }
            session = null;
        }
        if (timeoutTask != null) {
            timeoutTask.cancel(false);
            timeoutTask = null;
        }
    }

    /**
     * 终止状态机。
     */
    public void closeSession() {
        releaseSession();
        phase = Phase.CLOSED;
    }
}
```

`EnhancedAuthExecutor`：

```java
package plus.jmqx.broker.auth.enhanced;

import plus.jmqx.broker.concurrent.OffloadExecutor;
import plus.jmqx.broker.config.Configuration;

import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 阻塞型 Provider 的卸载执行器；复用认证线程池配置，独立线程名与队列指标。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthExecutor {

    private static final int DEFAULT_THREADS = Math.max(Runtime.getRuntime().availableProcessors() * 4, 16);
    private static final int DEFAULT_QUEUE = 200000;

    private final OffloadExecutor offloadExecutor;

    /**
     * @param config         配置
     * @param timeoutSeconds 单轮超时（秒），用于卸载任务兜底
     */
    public EnhancedAuthExecutor(Configuration config, int timeoutSeconds) {
        Integer configuredThreads = config.getAuthThreadSize();
        Integer configuredQueue = config.getAuthQueueSize();
        this.offloadExecutor = new OffloadExecutor("enhanced-auth",
                config.getClusterConfig().getNamespace(),
                Math.max(timeoutSeconds * 1000L + 1000L, 1000L),
                configuredThreads == null ? DEFAULT_THREADS : Math.max(configuredThreads, 1),
                configuredQueue == null ? DEFAULT_QUEUE : Math.max(configuredQueue, 1),
                DEFAULT_THREADS, DEFAULT_QUEUE, "enhanced_auth_queue_full");
    }

    /**
     * 按需卸载执行，并把结果回投。
     *
     * @param offload  是否卸载
     * @param task     Provider 调用
     * @param callback 结果回调
     */
    public void execute(boolean offload, Supplier<AuthStep> task, Consumer<AuthStep> callback) {
        Supplier<AuthStep> safe = () -> {
            try {
                return task.get();
            } catch (IllegalArgumentException e) {
                return AuthStep.failure((byte) 0x81);
            } catch (RuntimeException e) {
                return AuthStep.failure((byte) 0x87);
            }
        };
        if (!offload) {
            callback.accept(safe.get());
            return;
        }
        offloadExecutor.supply(safe, AuthStep.failure((byte) 0x87), "enhanced-auth")
                .thenAccept(callback);
    }

    /**
     * 释放线程池。
     */
    public void shutdown() {
        offloadExecutor.shutdown();
    }
}
```

`EnhancedAuthCoordinator`：

```java
package plus.jmqx.broker.auth.enhanced;

import io.netty.handler.codec.mqtt.MqttProperties;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.util.MqttPropertiesUtils;

import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 增强认证协调器：连接级状态机、轮次、超时与 Provider 卸载。
 * <p>Provider 会话状态只在连接 EventLoop 上推进；卸载结果通过 EventLoop 回投。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public final class EnhancedAuthCoordinator {

    private static final byte AUTH_SUCCESS = 0x00;
    private static final byte AUTH_CONTINUE = 0x18;
    private static final byte AUTH_REAUTHENTICATE = 0x19;
    private static final byte REASON_PROTOCOL_ERROR = (byte) 0x82;
    private static final byte REASON_NOT_AUTHORIZED = (byte) 0x87;
    private static final int DEFAULT_TIMEOUT_SECONDS = 30;
    private static final int DEFAULT_MAX_ROUNDS = 10;

    private final EnhancedAuthRegistry registry;
    private final EnhancedAuthExecutor executor;
    private final MqttConfiguration config;

    public EnhancedAuthCoordinator(EnhancedAuthRegistry registry, EnhancedAuthExecutor executor,
                                   MqttConfiguration config) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.config = config;
    }

    /**
     * 启动 CONNECT 阶段的认证交换。
     *
     * @param connection 来源连接
     * @param method     方法名
     * @param data       CONNECT Authentication Data
     * @param clientId   已解析的 clientId
     * @param username   CONNECT username，可空
     * @param completion 完成回调
     */
    public void startConnect(MqttConnection connection, String method, byte[] data,
                             String clientId, String username,
                             EnhancedAuthCompletion completion) {
        EnhancedAuthProvider provider = registry.find(method);
        if (provider == null) {
            completion.failure(REASON_NOT_AUTHORIZED);
            return;
        }
        EnhancedAuthState state = new EnhancedAuthState(method, provider, completion,
                EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT, clientId, username);
        connection.setEnhancedAuthState(state);
        start(connection, state, data);
    }

    /**
     * 启动连接后重认证。
     *
     * @param connection 连接
     * @param method     AUTH 中的方法名，可空（沿用 CONNECT）
     * @param data       Authentication Data
     */
    public void startReauth(MqttConnection connection, String method, byte[] data) {
        EnhancedAuthState current = connection.getEnhancedAuthState();
        if (current == null || current.phase() != EnhancedAuthState.Phase.CONNECTED) {
            protocolError(connection);
            return;
        }
        String effective = method == null || method.isEmpty() ? current.method() : method;
        if (!effective.equals(current.method())) {
            protocolError(connection);
            return;
        }
        EnhancedAuthProvider provider = registry.find(effective);
        if (provider == null) {
            protocolError(connection);
            return;
        }
        MqttSession session = connection.currentSession();
        EnhancedAuthState state = new EnhancedAuthState(effective, provider,
                new ReauthCompletion(connection, effective),
                EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT,
                current.clientId(), session == null ? current.username() : session.getUsername());
        connection.setEnhancedAuthState(state);
        MetricsManagerHolder.get().recordReauthStarted();
        start(connection, state, data);
    }

    /**
     * 处理 AUTH 报文。
     *
     * @param connection 来源连接
     * @param reasonCode AUTH reason code
     * @param properties AUTH 属性
     */
    public void onAuth(MqttConnection connection, byte reasonCode, MqttProperties properties) {
        if (connection == null) {
            return;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        if (state == null || state.phase() == EnhancedAuthState.Phase.CLOSED) {
            protocolError(connection);
            return;
        }
        if (reasonCode == AUTH_REAUTHENTICATE) {
            if (state.phase() != EnhancedAuthState.Phase.CONNECTED) {
                protocolError(connection);
                return;
            }
            startReauth(connection, authMethod(properties), authData(properties));
            return;
        }
        if (reasonCode != AUTH_CONTINUE) {
            protocolError(connection);
            return;
        }
        if (state.phase() != EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                && state.phase() != EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT) {
            protocolError(connection);
            return;
        }
        if (state.inFlight()) {
            protocolError(connection);
            return;
        }
        String method = authMethod(properties);
        if (method != null && !method.equals(state.method())) {
            protocolError(connection);
            return;
        }
        advance(connection, state, authData(properties));
    }

    private void start(MqttConnection connection, EnhancedAuthState state, byte[] data) {
        EnhancedAuthContext context = new EnhancedAuthContext(state.clientId(), state.username(),
                state.method(), (byte) 5,
                state.phase() == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT);
        invoke(connection, state, () -> {
            EnhancedAuthSession session = state.provider().start(context);
            if (session == null) {
                return AuthStep.failure(REASON_NOT_AUTHORIZED);
            }
            state.session(session);
            return session.next(data == null ? new byte[0] : data);
        });
    }

    private void advance(MqttConnection connection, EnhancedAuthState state, byte[] data) {
        EnhancedAuthSession session = state.session();
        if (session == null) {
            protocolError(connection);
            return;
        }
        invoke(connection, state, () -> session.next(data == null ? new byte[0] : data));
    }

    private void invoke(MqttConnection connection, EnhancedAuthState state,
                        Supplier<AuthStep> action) {
        state.inFlight(true);
        executor.execute(state.provider().requiresOffload(), action, step -> {
            AuthStep safe = step == null ? AuthStep.failure(REASON_NOT_AUTHORIZED) : step;
            runOnEventLoop(connection, () -> handleStep(connection, state, safe));
        });
    }

    private void handleStep(MqttConnection connection, EnhancedAuthState state, AuthStep step) {
        state.inFlight(false);
        if (state.phase() == EnhancedAuthState.Phase.CLOSED
                || connection.getEnhancedAuthState() != state) {
            return;
        }
        cancelTimeout(state);
        switch (step.status()) {
            case CONTINUE:
                if (state.incrementRounds() > maxRounds()) {
                    MetricsManagerHolder.get().recordEnhancedAuthRoundExceeded();
                    fail(connection, state, REASON_NOT_AUTHORIZED);
                    return;
                }
                if (!sendAuth(connection, state, AUTH_CONTINUE, step.data())) {
                    fail(connection, state, REASON_NOT_AUTHORIZED);
                    return;
                }
                scheduleTimeout(connection, state);
                return;
            case SUCCESS:
                state.releaseSession();
                state.phase(EnhancedAuthState.Phase.CONNECTED);
                MetricsManagerHolder.get().recordEnhancedAuthSucceeded();
                state.completion().success(step.data());
                return;
            case FAILURE:
            default:
                MetricsManagerHolder.get().recordEnhancedAuthFailed();
                fail(connection, state, step.reasonCode());
        }
    }

    private void fail(MqttConnection connection, EnhancedAuthState state, byte reasonCode) {
        cancelTimeout(state);
        state.closeSession();
        if (connection.getEnhancedAuthState() == state) {
            connection.setEnhancedAuthState(null);
        }
        state.completion().failure(reasonCode);
    }

    private boolean sendAuth(MqttConnection connection, EnhancedAuthState state,
                             byte reasonCode, byte[] data) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), state.method()));
        if (data != null && data.length > 0) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), data));
        }
        return connection.write(MqttMessageBuilder.authMessage(reasonCode, properties), false);
    }

    private void scheduleTimeout(MqttConnection connection, EnhancedAuthState state) {
        cancelTimeout(state);
        if (connection.getConnection() == null) {
            return;
        }
        state.timeoutTask(connection.getConnection().channel().eventLoop().schedule(() -> {
            if (connection.getEnhancedAuthState() != state
                    || state.phase() == EnhancedAuthState.Phase.CLOSED) {
                return;
            }
            MetricsManagerHolder.get().recordEnhancedAuthTimeout();
            state.inFlight(false);
            fail(connection, state, REASON_NOT_AUTHORIZED);
        }, timeoutSeconds(), TimeUnit.SECONDS));
    }

    private static void cancelTimeout(EnhancedAuthState state) {
        ScheduledFuture<?> task = state.timeoutTask();
        if (task != null) {
            task.cancel(false);
            state.timeoutTask(null);
        }
    }

    private static void runOnEventLoop(MqttConnection connection, Runnable task) {
        if (connection.getConnection() == null) {
            task.run();
            return;
        }
        if (connection.getConnection().channel().eventLoop().inEventLoop()) {
            task.run();
        } else {
            connection.getConnection().channel().eventLoop().execute(task);
        }
    }

    private void protocolError(MqttConnection connection) {
        MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
        if (connection != null) {
            // CONNECT 阶段 placeholder 尚未写入 protocolVersion，不能依赖 connection.isV5()
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(REASON_PROTOCOL_ERROR,
                    MqttProperties.NO_PROPERTIES));
        }
    }

    private static String authMethod(MqttProperties properties) {
        return properties == null ? null : MqttPropertiesUtils.getString(properties,
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD);
    }

    private static byte[] authData(MqttProperties properties) {
        if (properties == null) {
            return new byte[0];
        }
        byte[] data = MqttPropertiesUtils.getBinary(properties,
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA);
        return data == null ? new byte[0] : data;
    }

    private int timeoutSeconds() {
        Long value = config == null ? null : config.getEnhancedAuthTimeoutSeconds();
        if (value == null || value <= 0) {
            return DEFAULT_TIMEOUT_SECONDS;
        }
        return (int) Math.min(value, Integer.MAX_VALUE);
    }

    private int maxRounds() {
        Integer value = config == null ? null : config.getEnhancedAuthMaxRounds();
        return value == null || value <= 0 ? DEFAULT_MAX_ROUNDS : value;
    }

    /**
     * 重认证成功回 AUTH 0x00，失败回 DISCONNECT 0x87。
     */
    private final class ReauthCompletion implements EnhancedAuthCompletion {

        private final MqttConnection connection;
        private final String method;

        private ReauthCompletion(MqttConnection connection, String method) {
            this.connection = connection;
            this.method = method;
        }

        @Override
        public void success(byte[] finalData) {
            MqttProperties properties = new MqttProperties();
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
            if (finalData != null && finalData.length > 0) {
                properties.add(new MqttProperties.BinaryProperty(
                        MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), finalData));
            }
            connection.write(MqttMessageBuilder.authMessage(AUTH_SUCCESS, properties), false);
            MetricsManagerHolder.get().recordReauthSucceeded();
        }

        @Override
        public void failure(byte reasonCode) {
            MetricsManagerHolder.get().recordReauthFailed();
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(REASON_NOT_AUTHORIZED,
                    MqttProperties.NO_PROPERTIES));
        }
    }
}
```

前置 API（从 Task 5/6/10 提前，只加本任务所需部分）：

`MqttConfiguration`：

```java
    /**
     * 增强认证单轮超时（秒）；null/<=0 回退 30
     */
    private Long                enhancedAuthTimeoutSeconds = 30L;
    /**
     * 增强认证最大轮次；null/<=0 回退 10
     */
    private Integer             enhancedAuthMaxRounds      = 10;
```

`MqttMessageBuilder`：

```java
    /**
     * 创建 MQTT 5 AUTH 报文。
     *
     * @param reasonCode 原因码
     * @param properties 属性
     * @return AUTH 消息
     */
    public static MqttMessage authMessage(byte reasonCode, MqttProperties properties) {
        return MqttMessageBuilders.auth()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
    }
```

`MetricsManager`：加入 Task 10 的 8 个空默认方法
（`recordEnhancedAuthStarted/Succeeded/Failed/Timeout/RoundExceeded`、
`recordReauthStarted/Succeeded/Failed`）。

`MqttConnection`（Task 4 先加入连接级状态，Task 7 只加接收守卫）：
- 字段（`connectReserved` 后）：
```java
    /** 连接级增强认证状态；null 表示未使用增强认证 */
    private volatile EnhancedAuthState enhancedAuthState;
```
- 方法（`currentSession()` 后）：
```java
    /**
     * 当前增强认证状态
     *
     * @return 状态；未使用增强认证返回 null
     */
    public EnhancedAuthState getEnhancedAuthState() {
        return enhancedAuthState;
    }

    /**
     * 设置增强认证状态
     *
     * @param state 状态
     */
    public void setEnhancedAuthState(EnhancedAuthState state) {
        this.enhancedAuthState = state;
    }

    /**
     * 关闭连接时清理增强认证会话与超时任务。
     */
    public void clearEnhancedAuth() {
        EnhancedAuthState state = this.enhancedAuthState;
        this.enhancedAuthState = null;
        if (state != null) {
            state.closeSession();
        }
    }
```
- `close()` 开头调用 `clearEnhancedAuth();`。
- 补 import `plus.jmqx.broker.auth.enhanced.EnhancedAuthState`。

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=EnhancedAuthCoordinatorTest test`

Expected: BUILD SUCCESS。若 `EmbeddedChannel` 关闭断言受异步影响，先 `channel.runPendingTasks()` 再断言；语义不得放宽。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCompletion.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthState.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthExecutor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinator.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/channel/MqttConnection.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinatorTest.java
git commit -m "feat(v5): 增加增强认证状态机与卸载执行器"
```

---

### Task 5: 配置与上下文装配

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ContextHolder.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/EnhancedAuthWiringTest.java`

- [x] **Step 1: 写失败测试**

通过 `Bootstrap` 启动后从 `NamespaceContextHolder` 读取装配结果：

```java
package plus.jmqx.broker.mqtt.context;

import org.junit.jupiter.api.Test;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class EnhancedAuthWiringTest {

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.getClusterConfig().setNamespace("jmqx-wiring-" + UUID.randomUUID());
        return config;
    }

    private static EnhancedAuthProvider provider() {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "WIRING";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.failure((byte) 0x87);
            }
        };
    }

    @Test
    void explicitProvidersOverrideSpiDiscovery() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap bootstrap = new Bootstrap(config, null, null, null, List.of(provider()));
        bootstrap.start().block(Duration.ofSeconds(5));
        try {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(),
                            config.getClusterConfig().getNode())
                    .getContext();
            assertNotNull(context.getEnhancedAuthRegistry().find("WIRING"));
            assertNull(context.getEnhancedAuthRegistry().find("SCRAM-SHA-256"));
            assertNotNull(context.getEnhancedAuthExecutor());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void absentProviderListFallsBackToSpiRegistry() throws Exception {
        MqttConfiguration config = config(randomPort());
        Bootstrap bootstrap = new Bootstrap(config);
        bootstrap.start().block(Duration.ofSeconds(5));
        try {
            ReceiveContext<?> context = NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(),
                            config.getClusterConfig().getNode())
                    .getContext();
            // 测试 classpath 未注册 SPI provider，因此为空
            assertEquals(0, context.getEnhancedAuthRegistry().methods().size());
            assertNotNull(context.getEnhancedAuthExecutor());
        } finally {
            bootstrap.shutdown();
        }
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=EnhancedAuthWiringTest test`

Expected: 编译失败（方法/字段不存在）。

- [x] **Step 3: 实现**

`MqttConfiguration` 增加（Task 4 已提前加入；若已存在则跳过）：

```java
    /**
     * 增强认证单轮超时（秒）；null/<=0 回退 30
     */
    private Long                enhancedAuthTimeoutSeconds = 30L;
    /**
     * 增强认证最大轮次；null/<=0 回退 10
     */
    private Integer             enhancedAuthMaxRounds      = 10;
```

`ContextHolder` 增加：

```java
    /**
     * 增强认证 Provider 列表；null 表示通过 SPI 自动发现
     */
    private List<EnhancedAuthProvider> enhancedAuthProviders;
```

补 import：`plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider`、`java.util.List`。

`ReceiveContext` 增加：

```java
    /**
     * 增强认证 Provider 注册表
     *
     * @return 注册表
     */
    EnhancedAuthRegistry getEnhancedAuthRegistry();

    /**
     * 增强认证卸载执行器
     *
     * @return 执行器
     */
    EnhancedAuthExecutor getEnhancedAuthExecutor();
```

`AbstractReceiveContext`：
- import `EnhancedAuthExecutor`、`EnhancedAuthProvider`、`EnhancedAuthRegistry`、`java.util.List`。
- 字段（`sessionManager` 前）：
```java
    /**
     * 增强认证 Provider 注册表
     */
    private final EnhancedAuthRegistry   enhancedAuthRegistry;
    /**
     * 增强认证卸载执行器
     */
    private final EnhancedAuthExecutor   enhancedAuthExecutor;
```
- 构造器在 `this.authExecutor = authExecutor();` 后：
```java
        this.enhancedAuthRegistry = enhancedAuthRegistry();
        this.enhancedAuthExecutor = new EnhancedAuthExecutor(configuration,
                enhancedAuthTimeoutSeconds());
```
- 方法：
```java
    /**
     * 创建增强认证注册表
     *
     * @return 注册表
     */
    private EnhancedAuthRegistry enhancedAuthRegistry() {
        List<EnhancedAuthProvider> providers = contextHolder().getEnhancedAuthProviders();
        return providers == null ? EnhancedAuthRegistry.load() : new EnhancedAuthRegistry(providers);
    }

    /**
     * 增强认证超时秒数
     *
     * @return 超时秒数
     */
    private int enhancedAuthTimeoutSeconds() {
        if (configuration instanceof MqttConfiguration mqttConfig
                && mqttConfig.getEnhancedAuthTimeoutSeconds() != null
                && mqttConfig.getEnhancedAuthTimeoutSeconds() > 0) {
            return (int) Math.min(mqttConfig.getEnhancedAuthTimeoutSeconds(), Integer.MAX_VALUE);
        }
        return 30;
    }
```
- `shutdown()` 在 auth executor 之后：
```java
        runQuietly("enhanced auth executor shutdown", () -> {
            if (enhancedAuthExecutor != null) {
                enhancedAuthExecutor.shutdown();
            }
        });
```

`Bootstrap`：
- 字段：`private final List<EnhancedAuthProvider> enhancedAuthProviders;`
- 4 参构造器委托到 5 参：
```java
    public Bootstrap(MqttConfiguration config, AclManager aclManager,
                     AuthManager authManager, PlatformDispatcher platformDispatcher) {
        this(config, aclManager, authManager, platformDispatcher, null);
    }

    /**
     * 创建服务入口（显式增强认证 Provider）
     *
     * @param config                MQTT 配置
     * @param aclManager            ACL 管理器
     * @param authManager           鉴权管理器
     * @param platformDispatcher    平台分发器
     * @param enhancedAuthProviders 增强认证 Provider 列表；null 表示 SPI 发现
     */
    public Bootstrap(MqttConfiguration config, AclManager aclManager,
                     AuthManager authManager, PlatformDispatcher platformDispatcher,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this.config = config;
        this.aclManager = aclManager;
        this.authManager = authManager;
        this.platformDispatcher = platformDispatcher;
        this.enhancedAuthProviders = enhancedAuthProviders;
    }
```
- 便捷重载：
```java
    /**
     * 创建服务入口（配置 + Provider 列表）
     *
     * @param config                MQTT 配置
     * @param enhancedAuthProviders Provider 列表
     */
    public Bootstrap(MqttConfiguration config,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this(config, null, null, null, enhancedAuthProviders);
    }

    /**
     * 创建服务入口（配置 + 鉴权 + Provider 列表）
     *
     * @param config                MQTT 配置
     * @param authManager           鉴权管理器
     * @param enhancedAuthProviders Provider 列表
     */
    public Bootstrap(MqttConfiguration config, AuthManager authManager,
                     List<EnhancedAuthProvider> enhancedAuthProviders) {
        this(config, null, authManager, null, enhancedAuthProviders);
    }
```
- `start()` 在 `holder.setAuthManager(authManager);` 后：`holder.setEnhancedAuthProviders(enhancedAuthProviders);`

- [x] **Step 4: 运行测试与编译**

Run: `mvn -pl jmqx-broker -Dtest=EnhancedAuthWiringTest test`
Run: `mvn -pl jmqx-broker -DskipTests test-compile`

Expected: BUILD SUCCESS。所有 `ReceiveContext` 的测试 fake 需补 `getEnhancedAuthRegistry()`/`getEnhancedAuthExecutor()`（返回 null 即可），编译错误会逐一列出。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/MqttConfiguration.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/AbstractReceiveContext.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/ContextHolder.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/Bootstrap.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/EnhancedAuthWiringTest.java
git commit -m "feat(v5): 装配增强认证上下文"
```

---

### Task 6: CONNECT 属性解析与 AUTH 构造辅助

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`（内部 `ClientProperties`）
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java`

- [x] **Step 1: 写失败测试**

`ConnectProcessorTest` 增加（并把现有 `new ConnectProcessor.ClientProperties(0, 65535, 0, false, true)` 改为 7 参并追加 `null, null`）：

```java
    @Test
    void parseClientPropertiesReadsAuthenticationMethodAndData() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), "SCRAM-SHA-256"));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), new byte[]{1, 2}));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertEquals("SCRAM-SHA-256", parsed.authenticationMethod());
        assertArrayEquals(new byte[]{1, 2}, parsed.authenticationData());
    }

    @Test
    void parseClientPropertiesRejectsEmptyAuthenticationMethod() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), ""));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        assertNull(ConnectProcessor.ClientProperties.parse(header));
    }

    @Test
    void parseClientPropertiesKeepsAuthenticationDataWithoutMethod() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), new byte[]{1}));
        MqttConnectVariableHeader header = new MqttConnectVariableHeader(
                MqttVersion.MQTT_5.protocolName(), MqttVersion.MQTT_5.protocolLevel(),
                false, false, false, 0, false, true, 60, properties);

        ConnectProcessor.ClientProperties parsed = ConnectProcessor.ClientProperties.parse(header);

        assertNull(parsed.authenticationMethod());
        assertArrayEquals(new byte[]{1}, parsed.authenticationData());
    }
```

`MqttMessageBuilderTest` 增加：

```java
    @Test
    void authMessageCarriesReasonCodeAndProperties() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), "M"));

        MqttMessage message = MqttMessageBuilder.authMessage((byte) 0x18, properties);

        assertEquals(MqttMessageType.AUTH, message.fixedHeader().messageType());
        MqttReasonCodeAndPropertiesVariableHeader header =
                (MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader();
        assertEquals((byte) 0x18, header.reasonCode());
        assertEquals("M", header.properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value());
    }
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest='ConnectProcessorTest,MqttMessageBuilderTest' test`

Expected: 编译失败。

- [x] **Step 3: 实现**

`ClientProperties`：

```java
    record ClientProperties(int maximumPacketSize, int receiveMaximum, int topicAliasMaximum,
                            boolean requestProblemInformation,
                            boolean requestResponseInformation,
                            String authenticationMethod,
                            byte[] authenticationData) {

        static final ClientProperties DEFAULT = new ClientProperties(0,
                ServerCapabilities.DEFAULT_RECEIVE_MAXIMUM, 0, true, false, null, null);
```

`parse` 末尾：

```java
            String authenticationMethod = MqttPropertiesUtils.getString(properties,
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD);
            if (authenticationMethod != null && authenticationMethod.isEmpty()) {
                return null;
            }
            byte[] authenticationData = MqttPropertiesUtils.getBinary(properties,
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA);
            return new ClientProperties(maxPacket, receive, alias,
                    requestProblem == null || requestProblem == 1,
                    requestResponse != null && requestResponse == 1,
                    authenticationMethod, authenticationData);
```

`MqttMessageBuilder` 增加（Task 4 已提前加入；本任务只补测试与验证）：

```java
    /**
     * 创建 MQTT 5 AUTH 报文。
     *
     * @param reasonCode 原因码
     * @param properties 属性
     * @return AUTH 消息
     */
    public static MqttMessage authMessage(byte reasonCode, MqttProperties properties) {
        return MqttMessageBuilders.auth()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build();
    }
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='ConnectProcessorTest,MqttMessageBuilderTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/MqttMessageBuilder.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorTest.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/MqttMessageBuilderTest.java
git commit -m "feat(v5): 解析增强认证属性并构造 AUTH 报文"
```

---

### Task 7: 连接状态与接收守卫

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/MqttReceiveContextAuthGuardTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.context;

import io.netty.handler.codec.mqtt.MqttMessageType;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCompletion;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttReceiveContextAuthGuardTest {

    private static EnhancedAuthProvider provider() {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.cont(new byte[0]);
            }
        };
    }

    private static EnhancedAuthState state(EnhancedAuthState.Phase phase) {
        return new EnhancedAuthState("M", provider(), new EnhancedAuthCompletion() {
            @Override
            public void success(byte[] finalData) {
            }

            @Override
            public void failure(byte reasonCode) {
            }
        }, phase, "client", "user");
    }

    @Test
    void blocksNonAuthWhileWaitingForClient() {
        assertTrue(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.SUBSCRIBE));
        assertTrue(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT), MqttMessageType.PUBLISH));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.AUTH));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(
                state(EnhancedAuthState.Phase.CONNECTED), MqttMessageType.SUBSCRIBE));
        assertFalse(MqttReceiveContext.enhancedAuthBlocks(null, MqttMessageType.SUBSCRIBE));
    }

    @Test
    void allowsAuthThroughInitSessionEvenWithoutState() {
        assertTrue(MqttReceiveContext.enhancedAuthAllowsAuth(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.AUTH));
        assertTrue(MqttReceiveContext.enhancedAuthAllowsAuth(null, MqttMessageType.AUTH));
        assertFalse(MqttReceiveContext.enhancedAuthAllowsAuth(
                state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT), MqttMessageType.CONNECT));
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=MqttReceiveContextAuthGuardTest test`

Expected: 编译失败。

- [x] **Step 3: 实现**

`MqttConnection`：Task 4 已加入 `enhancedAuthState` 字段、`get/setEnhancedAuthState` 与 `clearEnhancedAuth()`；本任务只确认存在，不再修改该文件。

`MqttReceiveContext`：
- 在 `accept(MqttConnection, ...)` 的 `session == null` 检查后加入：
```java
        MqttMessageType messageType = message.getMessage().fixedHeader().messageType();
        EnhancedAuthState authState = connection.getEnhancedAuthState();
        if (enhancedAuthBlocks(authState, messageType)) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            // CONNECT 阶段 placeholder 尚未写入 protocolVersion，直接构造 v5 DISCONNECT
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(
                    MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
                    MqttProperties.NO_PROPERTIES));
            return;
        }
```
- 原门禁改为：
```java
        if (session.getStatus() != SessionStatus.ONLINE
                && messageType != MqttMessageType.CONNECT
                && !enhancedAuthAllowsAuth(authState, messageType)) {
            // CONNECT 尚未完成或会话不在线（resume 前 OFFLINE 窗口）：丢弃流水线报文
            return;
        }
```
- 方法：
```java
    /**
     * 认证等待期是否拒绝该报文。
     *
     * @param state 增强认证状态，可空
     * @param type  报文类型
     * @return true 表示应以 0x82 断开
     */
    static boolean enhancedAuthBlocks(EnhancedAuthState state, MqttMessageType type) {
        return state != null
                && (state.phase() == EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                        || state.phase() == EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT)
                && type != MqttMessageType.AUTH;
    }

    /**
     * INIT 会话是否应放行 AUTH。
     * <p>AUTH 一律进入处理器：无增强状态（v3/普通 v5）由处理器按协议错误关闭。</p>
     *
     * @param state 增强认证状态，可空
     * @param type  报文类型
     * @return true 表示放行
     */
    static boolean enhancedAuthAllowsAuth(EnhancedAuthState state, MqttMessageType type) {
        return type == MqttMessageType.AUTH;
    }
```
- 补 import：`EnhancedAuthState`、`MqttMessageBuilder`（若未导入）、`MqttProperties`（已导入）。

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=MqttReceiveContextAuthGuardTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/context/MqttReceiveContext.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/context/MqttReceiveContextAuthGuardTest.java
git commit -m "feat(v5): 增加增强认证接收守卫"
```

---

### Task 8: AuthProcessor 与处理器注册

**Files:**
- Create: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/AuthProcessor.java`
- Modify: `jmqx-broker/src/main/resources/META-INF/services/plus.jmqx.broker.mqtt.message.MessageProcessor`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/AuthProcessorTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCompletion;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.netty.Connection;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AuthProcessorTest {

    private static EnhancedAuthProvider provider() {
        return new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "M";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.cont(new byte[0]);
            }
        };
    }

    private static EnhancedAuthState state(EnhancedAuthState.Phase phase) {
        return new EnhancedAuthState("M", provider(), new EnhancedAuthCompletion() {
            @Override
            public void success(byte[] finalData) {
            }

            @Override
            public void failure(byte reasonCode) {
            }
        }, phase, "client", "user");
    }

    private static MqttReasonCodeAndPropertiesVariableHeader header(byte reasonCode) {
        return new MqttReasonCodeAndPropertiesVariableHeader(reasonCode, new MqttProperties());
    }

    @Test
    void rejectsWhenNoEnhancedState() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
    }

    @Test
    void rejectsNullConnection() {
        assertTrue(AuthProcessor.shouldRejectHeader(null, header((byte) 0x18)));
    }

    @Test
    void rejectsReauthDuringConnectWait() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x19)));
        assertFalse(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
    }

    @Test
    void rejectsContinueAfterConnected() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECTED));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x18)));
        assertFalse(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x19)));
    }

    @Test
    void rejectsUnknownReasonCode() {
        MqttConnection connection = MqttConnection.init(Connection.from(new EmbeddedChannel()), null);
        connection.setEnhancedAuthState(state(EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x00)));
        assertTrue(AuthProcessor.shouldRejectHeader(connection, header((byte) 0x87)));
    }
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=AuthProcessorTest test`

Expected: 编译失败。

- [x] **Step 3: 实现**

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import lombok.extern.slf4j.Slf4j;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthCoordinator;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthState;
import plus.jmqx.broker.metrics.MetricsManagerHolder;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import plus.jmqx.broker.mqtt.channel.MqttSession;
import plus.jmqx.broker.mqtt.context.MqttReceiveContext;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.mqtt.message.MessageWrapper;
import plus.jmqx.broker.mqtt.message.MqttMessageBuilder;
import plus.jmqx.broker.mqtt.message.NamespceMessageProcessor;
import reactor.util.context.ContextView;

import java.util.ArrayList;
import java.util.List;

/**
 * AUTH 报文处理。
 *
 * @author maxid
 * @since 2026/12/6
 */
@Slf4j
public class AuthProcessor extends NamespceMessageProcessor<MqttMessage> {

    private static final List<MqttMessageType> MESSAGE_TYPES = new ArrayList<>();

    static {
        MESSAGE_TYPES.add(MqttMessageType.AUTH);
    }

    @Override
    public List<MqttMessageType> getMqttMessageTypes() {
        return MESSAGE_TYPES;
    }

    @Override
    public Class<AuthMessageType> getMessageType() {
        return AuthMessageType.class;
    }

    @Override
    public void process(MessageWrapper<MqttMessage> wrapper, MqttSession session, ContextView view) {
        MqttReceiveContext context = (MqttReceiveContext) view.get(ReceiveContext.class);
        MqttConnection connection = wrapper.getConnection() != null
                ? wrapper.getConnection() : session.getMqttConnection();
        MqttMessage message = wrapper.getMessage();
        if (!(message.variableHeader() instanceof MqttReasonCodeAndPropertiesVariableHeader header)
                || shouldRejectHeader(connection, header)) {
            protocolError(connection);
            return;
        }
        try {
            new EnhancedAuthCoordinator(context.getEnhancedAuthRegistry(),
                    context.getEnhancedAuthExecutor(), context.getConfiguration())
                    .onAuth(connection, header.reasonCode(),
                            header.properties() == null
                                    ? MqttProperties.NO_PROPERTIES : header.properties());
        } catch (RuntimeException e) {
            log.warn("AUTH process failed clientId={}", session.getClientId(), e);
            protocolError(connection);
        }
    }

    /**
     * AUTH 入口判定：无状态、v3、原因码非法、重认证时机错误时拒绝。
     *
     * @param connection 来源连接
     * @param header     AUTH 可变头
     * @return true 表示应关闭连接
     */
    static boolean shouldRejectHeader(MqttConnection connection,
                                      MqttReasonCodeAndPropertiesVariableHeader header) {
        if (connection == null || header == null) {
            return true;
        }
        EnhancedAuthState state = connection.getEnhancedAuthState();
        if (state == null) {
            return true;
        }
        byte reason = header.reasonCode();
        if (reason == (byte) 0x19) {
            return state.phase() != EnhancedAuthState.Phase.CONNECTED;
        }
        if (reason != (byte) 0x18) {
            return true;
        }
        return state.phase() != EnhancedAuthState.Phase.CONNECT_WAIT_CLIENT
                && state.phase() != EnhancedAuthState.Phase.REAUTH_WAIT_CLIENT;
    }

    private static void protocolError(MqttConnection connection) {
        MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
        if (connection == null) {
            return;
        }
        if (connection.getEnhancedAuthState() != null) {
            connection.writeAndClose(MqttMessageBuilder.disconnectMessage(
                    MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue(),
                    MqttProperties.NO_PROPERTIES));
        } else {
            connection.close();
        }
    }

    /**
     * AUTH 处理器消息类型标记（仅用于处理器分类，不实例化）。
     */
    public static final class AuthMessageType {
        private AuthMessageType() {
        }
    }
}
```

服务文件追加一行：

```text
plus.jmqx.broker.mqtt.message.impl.AuthProcessor
```

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest=AuthProcessorTest test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/AuthProcessor.java \
        jmqx-broker/src/main/resources/META-INF/services/plus.jmqx.broker.mqtt.message.MessageProcessor \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/AuthProcessorTest.java
git commit -m "feat(v5): 接入 AUTH 报文处理"
```

---

### Task 9: ConnectProcessor 增强认证分支

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorEnhancedAuthTest.java`

- [x] **Step 1: 写失败测试**

单元测试覆盖纯映射与属性判定；完整 CONNECT 成功/失败、会话不创建、CONNACK auth 属性由 Task 11 的网络用例覆盖（测试代码在 Task 11 中给出）：

```java
package plus.jmqx.broker.mqtt.message.impl;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ConnectProcessorEnhancedAuthTest {

    @Test
    void authFailureCodeMapsMalformedPacket() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET,
                ConnectProcessor.authFailureCode((byte) 0x81));
    }

    @Test
    void authFailureCodeMapsCredentialsToNotAuthorized() {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ConnectProcessor.authFailureCode((byte) 0x87));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                ConnectProcessor.authFailureCode((byte) 0x00));
    }
}
```

Task 11 的网络用例必须覆盖以下端到端断言（代码见 Task 11）：
- `unknownMethodReturnsBadAuthenticationMethod`：CONNACK `0x8C`；
- `dataWithoutMethodReturnsProtocolError`：CONNACK `0x82`；
- `failedAuthenticationDoesNotCreateSession`：CONNACK `0x87`，且 `SessionRegistry` 无该 clientId；
- `successfulExchangeCreatesSessionAndConnAckCarriesAuthData`：CONNACK 成功且含 Method/Data。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=ConnectProcessorEnhancedAuthTest test`

Expected: 失败/编译失败。

- [x] **Step 3: 实现**

在 `process` 中，`clientProperties == null` 校验与 `applyRequestInformationFlags` 之后加入：

```java
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && clientProperties.authenticationData() != null
                && clientProperties.authenticationMethod() == null) {
            MetricsManagerHolder.get().recordDroppedMessage("protocol_error");
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, session, mqttVersion,
                    MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    context.getConfiguration());
            return;
        }
```

在速率限制块之后、读取 `username`/`password` 之前加入：

```java
        if (mqttVersion == MqttVersion.MQTT_5.protocolLevel()
                && clientProperties.authenticationMethod() != null) {
            startEnhancedAuth(message, session, source, context, header, payload, clientId,
                    assignedClientId, payload.userName(), eventClientId, eventUsername, mqttVersion,
                    clientProperties);
            return;
        }
```

新增方法：

```java
    /**
     * 启动 CONNECT 增强认证；成功后才进入既有 afterAuthenticated。
     */
    private void startEnhancedAuth(MqttConnectMessage message, MqttSession placeholder,
                                   MqttConnection source, MqttReceiveContext context,
                                   MqttConnectVariableHeader header, MqttConnectPayload payload,
                                   String clientId, String assignedClientId, String username,
                                   String eventClientId, String eventUsername, byte mqttVersion,
                                   ClientProperties clientProperties) {
        String method = clientProperties.authenticationMethod();
        if (source == null || context.getEnhancedAuthRegistry().find(method) == null) {
            MetricsManagerHolder.get().recordDroppedMessage("enhanced_auth_failed");
            MetricsManagerHolder.get().recordEnhancedAuthFailed();
            dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.INIT);
            rejected(source, placeholder, mqttVersion,
                    source == null
                            ? MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR
                            : MqttConnectReturnCode.CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD,
                    context.getConfiguration());
            return;
        }
        MetricsManagerHolder.get().recordEnhancedAuthStarted();
        EnhancedAuthCompletion completion = new EnhancedAuthCompletion() {
            @Override
            public void success(byte[] finalData) {
                afterAuthenticated(message, placeholder, source, context, header, payload, clientId,
                        assignedClientId, username, eventClientId, eventUsername, mqttVersion,
                        method, finalData);
            }

            @Override
            public void failure(byte reasonCode) {
                markAuthFailed(placeholder);
                dispatchConnectionLost(eventClientId, eventUsername, context, SessionStatus.AUTH_FAILED);
                rejected(source, placeholder, mqttVersion, authFailureCode(reasonCode),
                        context.getConfiguration());
            }
        };
        new EnhancedAuthCoordinator(context.getEnhancedAuthRegistry(),
                context.getEnhancedAuthExecutor(), context.getConfiguration())
                .startConnect(source, method, clientProperties.authenticationData(),
                        clientId, username, completion);
    }

    /**
     * 增强认证失败原因码映射到 CONNACK。
     *
     * @param reasonCode 0x81 或 0x87
     * @return CONNACK 返回码
     */
    static MqttConnectReturnCode authFailureCode(byte reasonCode) {
        return reasonCode == (byte) 0x81
                ? MqttConnectReturnCode.CONNECTION_REFUSED_MALFORMED_PACKET
                : MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5;
    }
```

修改 `afterAuthenticated`/`doAfterAuthenticated`/`ok` 增加 `String authMethod, byte[] authData` 参数；现有两处 `afterAuthenticated(...)` 调用（inline/offload）末尾追加 `null, null`。

`doAfterAuthenticated` 末尾调用改为：

```java
        ok(session, source, context, mqttVersion, result, capabilities, authMethod, authData);
```

`ok` 增加参数并传给 `successConnAck`：

```java
    private void ok(MqttSession session, MqttConnection connection, MqttReceiveContext context,
                    byte mqttVersion, ConnectResult result, ServerCapabilities capabilities,
                    String authMethod, byte[] authData) {
        ...
        MqttConnAckMessage ack = successConnAck(connection, session, result, capabilities, mqttVersion,
                context.getConfiguration().getResponseInformation(), authMethod, authData);
```

`successConnAck` 改为重载：

```java
    static MqttConnAckMessage successConnAck(MqttConnection connection, MqttSession session,
                                             ConnectResult result, ServerCapabilities capabilities,
                                             byte mqttVersion, String responseInformation) {
        return successConnAck(connection, session, result, capabilities, mqttVersion,
                responseInformation, null, null);
    }

    static MqttConnAckMessage successConnAck(MqttConnection connection, MqttSession session,
                                             ConnectResult result, ServerCapabilities capabilities,
                                             byte mqttVersion, String responseInformation,
                                             String authMethod, byte[] authData) {
        ...
        boolean includeAuth = authMethod != null || (authData != null && authData.length > 0);
        if (assignedClientId != null || expiryChanged || includeAuth) {
            extra = new MqttProperties();
            ...
            if (authMethod != null) {
                extra.add(new MqttProperties.StringProperty(
                        MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), authMethod));
            }
            if (authData != null && authData.length > 0) {
                extra.add(new MqttProperties.BinaryProperty(
                        MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), authData));
            }
        }
```

其余逻辑（Response Information 合并超限检查）不变；6 参 `successConnAck` 保留，现有测试无需改。

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='ConnectProcessorEnhancedAuthTest,ConnectProcessorTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessor.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/message/impl/ConnectProcessorEnhancedAuthTest.java
git commit -m "feat(v5): 接入 CONNECT 增强认证流程"
```

---

### Task 10: 重认证、指标与 README

**Files:**
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinator.java`
- Modify: `jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java`
- Modify: `jmqx-broker/README.md`
- Test: `jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthReauthTest.java`

- [x] **Step 1: 写失败测试**

```java
package plus.jmqx.broker.auth.enhanced;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import org.junit.jupiter.api.Test;
import plus.jmqx.broker.mqtt.MqttConfiguration;
import plus.jmqx.broker.mqtt.channel.MqttConnection;
import reactor.netty.Connection;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class EnhancedAuthReauthTest {

    private static MqttConfiguration config() {
        MqttConfiguration config = new MqttConfiguration();
        config.setEnhancedAuthTimeoutSeconds(30L);
        config.setEnhancedAuthMaxRounds(10);
        return config;
    }

    private static EnhancedAuthCoordinator coordinator(EnhancedAuthProvider provider) {
        MqttConfiguration config = config();
        return new EnhancedAuthCoordinator(new EnhancedAuthRegistry(List.of(provider)),
                new EnhancedAuthExecutor(config, 5), config);
    }

    private static MqttProperties properties(String method, String data) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.StringProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
        properties.add(new MqttProperties.BinaryProperty(
                MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(),
                data.getBytes(StandardCharsets.UTF_8)));
        return properties;
    }

    private static MqttMessage read(EmbeddedChannel channel) {
        MqttMessage message = channel.readOutbound();
        assertNotNull(message);
        return message;
    }

    private static byte reason(MqttMessage message) {
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader()).reasonCode();
    }

    private static String data(MqttMessage message) {
        byte[] data = (byte[]) ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader())
                .properties().getProperty(
                        MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        return new String(data, StandardCharsets.UTF_8);
    }

    private static Fixture connected(EnhancedAuthProvider provider) {
        EmbeddedChannel channel = new EmbeddedChannel();
        MqttConnection connection = MqttConnection.init(Connection.from(channel), null);
        connection.setEnhancedAuthState(new EnhancedAuthState("M", provider, new NoopCompletion(),
                EnhancedAuthState.Phase.CONNECTED, "client", "user"));
        return new Fixture(channel, connection);
    }

    private record Fixture(EmbeddedChannel channel, MqttConnection connection) {
    }

    private static final class NoopCompletion implements EnhancedAuthCompletion {
        @Override
        public void success(byte[] finalData) {
        }

        @Override
        public void failure(byte reasonCode) {
        }
    }

    @Test
    void reauthStartsNewSessionAndSucceedsWithAuthSuccess() {
        ScriptedProvider provider = new ScriptedProvider(
                AuthStep.cont("server-first".getBytes(StandardCharsets.UTF_8)),
                AuthStep.success("server-final".getBytes(StandardCharsets.UTF_8)));
        Fixture fixture = connected(provider);
        EnhancedAuthCoordinator coordinator = coordinator(provider);

        coordinator.onAuth(fixture.connection(), (byte) 0x19, properties("M", "client-first"));

        MqttMessage serverFirst = read(fixture.channel());
        assertEquals(MqttMessageType.AUTH, serverFirst.fixedHeader().messageType());
        assertEquals((byte) 0x18, reason(serverFirst));
        assertEquals("server-first", data(serverFirst));

        coordinator.onAuth(fixture.connection(), (byte) 0x18, properties("M", "client-final"));

        MqttMessage success = read(fixture.channel());
        assertEquals(MqttMessageType.AUTH, success.fixedHeader().messageType());
        assertEquals((byte) 0x00, reason(success));
        assertEquals("server-final", data(success));
        assertEquals(EnhancedAuthState.Phase.CONNECTED,
                fixture.connection().getEnhancedAuthState().phase());
    }

    @Test
    void reauthFailureClosesWithNotAuthorized() {
        ScriptedProvider provider = new ScriptedProvider(AuthStep.failure((byte) 0x87));
        Fixture fixture = connected(provider);
        EnhancedAuthCoordinator coordinator = coordinator(provider);

        coordinator.onAuth(fixture.connection(), (byte) 0x19, properties("M", "client-first"));

        MqttMessage disconnect = read(fixture.channel());
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x87, reason(disconnect));
        assertNull(fixture.connection().getEnhancedAuthState());
    }

    @Test
    void reauthMethodMismatchIsProtocolError() {
        ScriptedProvider provider = new ScriptedProvider(AuthStep.cont(new byte[]{1}));
        Fixture fixture = connected(provider);
        EnhancedAuthCoordinator coordinator = coordinator(provider);

        coordinator.onAuth(fixture.connection(), (byte) 0x19, properties("OTHER", "x"));

        MqttMessage disconnect = read(fixture.channel());
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x82, reason(disconnect));
    }

    @Test
    void reauthNonAuthReasonCodeIsProtocolError() {
        ScriptedProvider provider = new ScriptedProvider(AuthStep.cont(new byte[]{1}));
        Fixture fixture = connected(provider);
        EnhancedAuthCoordinator coordinator = coordinator(provider);

        coordinator.onAuth(fixture.connection(), (byte) 0x00, properties("M", "x"));

        MqttMessage disconnect = read(fixture.channel());
        assertEquals(MqttMessageType.DISCONNECT, disconnect.fixedHeader().messageType());
        assertEquals((byte) 0x82, reason(disconnect));
    }

    private static final class ScriptedProvider implements EnhancedAuthProvider {
        private final Deque<AuthStep> steps = new ArrayDeque<>();

        private ScriptedProvider(AuthStep... steps) {
            this.steps.addAll(List.of(steps));
        }

        @Override
        public String method() {
            return "M";
        }

        @Override
        public EnhancedAuthSession start(EnhancedAuthContext context) {
            return data -> steps.isEmpty() ? AuthStep.failure((byte) 0x87) : steps.poll();
        }
    }
}
```

**注意**：
- `connected()` 把 `EmbeddedChannel` 包装为 `reactor.netty.Connection`，并用 `Fixture` 同时持有 channel 与 connection。
- 重认证成功由 `ReauthCompletion` 回 `AUTH 0x00`，不使用传入的初始 completion；初始 completion 只用于满足 `EnhancedAuthState` 构造。
- `reauthRejectsSecondAuthWhileInFlight` 已由 Task 4 的 `pipelinedAuthWhileOffloadedIsProtocolError` 覆盖同一 `onAuth` 路径，本类不重复。

- [x] **Step 2: 运行测试确认失败**

Run: `mvn -pl jmqx-broker -Dtest=EnhancedAuthReauthTest test`

Expected: 失败（指标方法缺失/行为未覆盖）。

- [x] **Step 3: 实现**

- `EnhancedAuthCoordinator` 的重认证路径已在 Task 4 实现；本任务验证失败语义。若测试暴露 `ReauthCompletion.success` 取不到 method，使用构造时保存的 `method`（Task 4 已保存）。
- `MetricsManager` 增加默认方法（Task 4 已提前加入；若已存在则跳过，只补验证）：

```java
    /**
     * 增强认证开始。
     */
    default void recordEnhancedAuthStarted() {
    }

    /**
     * 增强认证成功。
     */
    default void recordEnhancedAuthSucceeded() {
    }

    /**
     * 增强认证失败。
     */
    default void recordEnhancedAuthFailed() {
    }

    /**
     * 增强认证超时。
     */
    default void recordEnhancedAuthTimeout() {
    }

    /**
     * 增强认证轮次耗尽。
     */
    default void recordEnhancedAuthRoundExceeded() {
    }

    /**
     * 重认证开始。
     */
    default void recordReauthStarted() {
    }

    /**
     * 重认证成功。
     */
    default void recordReauthSucceeded() {
    }

    /**
     * 重认证失败。
     */
    default void recordReauthFailed() {
    }
```

- README 增加：
  - 特性表 `Enhanced Authentication (AUTH)`：✅，说明 CONNECT 多轮、连接后重认证、SCRAM-SHA-256、错误码 0x8C/0x81/0x82/0x87；
  - 配置表 `enhancedAuthTimeoutSeconds`（默认 30）、`enhancedAuthMaxRounds`（默认 10）；
  - 认证失败不建会话；重认证期间仅接受 AUTH，其他报文 0x82，失败 0x87；
  - 生产凭据存储说明：默认 `InMemoryScramCredentialStore` 为空，需自行实现 `ScramCredentialStore`；
  - 限制说明：SCRAM 用户名按 UTF-8 原样比较，不做 SASLprep；不支持 channel binding（`SCRAM-SHA-256-PLUS`）。

- [x] **Step 4: 运行测试确认通过**

Run: `mvn -pl jmqx-broker -Dtest='EnhancedAuthReauthTest,EnhancedAuthCoordinatorTest' test`

Expected: BUILD SUCCESS。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/main/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthCoordinator.java \
        jmqx-broker/src/main/java/plus/jmqx/broker/metrics/MetricsManager.java \
        jmqx-broker/README.md \
        jmqx-broker/src/test/java/plus/jmqx/broker/auth/enhanced/EnhancedAuthReauthTest.java
git commit -m "feat(v5): 接入增强认证重认证与指标"
```

---

### Task 11: 网络闭环测试

**Files:**
- Modify: `jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/ScramTestClient.java`
- Create: `jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5EnhancedAuthTest.java`

- [x] **Step 1: 扩展 `RawMqttClient`**

```java
    /**
     * 发送 AUTH 报文。
     *
     * @param reasonCode 原因码
     * @param properties 属性
     */
    public void sendAuth(byte reasonCode, MqttProperties properties) {
        writeAndFlush(MqttMessageBuilders.auth()
                .reasonCode(reasonCode)
                .properties(properties == null ? MqttProperties.NO_PROPERTIES : properties)
                .build());
    }

    /**
     * 等待 AUTH 报文。
     *
     * @param timeout 超时
     * @return AUTH；超时返回 null
     */
    public MqttMessage awaitAuth(Duration timeout) {
        return awaitMessage(msg -> msg.fixedHeader().messageType() == MqttMessageType.AUTH, timeout);
    }
```

- [x] **Step 2: 写 `ScramTestClient`**

```java
package plus.jmqx.broker.mqtt;

import plus.jmqx.broker.auth.enhanced.ScramCredentials;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * 网络测试用 SCRAM 客户端计算。
 *
 * @author maxid
 * @since 2026/12/6
 */
final class ScramTestClient {

    private ScramTestClient() {
    }

    static String clientFirst(String username, String nonce) {
        return "n,,n=" + username + ",r=" + nonce;
    }

    static String clientFinal(String clientFirst, String serverFirst, String password,
                              byte[] salt, int iterations) {
        String combined = attribute(serverFirst, "r");
        String bare = clientFirst.substring(clientFirst.indexOf(",,") + 2);
        String withoutProof = "c=biws,r=" + combined;
        String authMessage = bare + "," + serverFirst + "," + withoutProof;
        byte[] salted = ScramCredentials.saltedPassword(password, salt, iterations);
        byte[] clientKey = ScramCredentials.hmac(salted, "Client Key");
        byte[] storedKey = ScramCredentials.sha256(clientKey);
        byte[] signature = ScramCredentials.hmac(storedKey, authMessage);
        byte[] proof = new byte[32];
        for (int i = 0; i < 32; i++) {
            proof[i] = (byte) (clientKey[i] ^ signature[i]);
        }
        return withoutProof + ",p=" + Base64.getEncoder().encodeToString(proof);
    }

    static String attribute(String message, String name) {
        for (String part : message.split(",", -1)) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).equals(name)) {
                return part.substring(eq + 1);
            }
        }
        throw new IllegalArgumentException("missing " + name);
    }

    static String utf8(byte[] data) {
        return new String(data, StandardCharsets.UTF_8);
    }
}
```

- [x] **Step 3: 写网络测试**

```java
package plus.jmqx.broker.mqtt;

import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import plus.jmqx.broker.Bootstrap;
import plus.jmqx.broker.auth.enhanced.AuthStep;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthContext;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthProvider;
import plus.jmqx.broker.auth.enhanced.EnhancedAuthSession;
import plus.jmqx.broker.auth.enhanced.ScramCredentials;
import plus.jmqx.broker.auth.enhanced.impl.InMemoryScramCredentialStore;
import plus.jmqx.broker.auth.enhanced.impl.ScramSha256AuthProvider;
import plus.jmqx.broker.mqtt.context.NamespaceContextHolder;
import plus.jmqx.broker.mqtt.context.ReceiveContext;
import plus.jmqx.broker.support.RawMqttClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "jmqx.network.tests", matches = "true")
@Timeout(120)
class Mqtt5EnhancedAuthTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String USER = "user";
    private static final String PASSWORD = "pencil";
    private static final byte[] SALT = java.util.Base64.getDecoder()
            .decode("W22ZaJ0SNY7soEsUEjb6gQ==");

    private static int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static MqttConfiguration config(int port) {
        MqttConfiguration config = new MqttConfiguration();
        config.setSslEnable(false);
        config.setWiretap(false);
        config.setPort(port);
        config.setSecurePort(-1);
        config.setWebsocketPort(-1);
        config.setWebsocketSecurePort(-1);
        config.getClusterConfig().setNamespace("jmqx-auth-" + UUID.randomUUID());
        return config;
    }

    private static Bootstrap start(MqttConfiguration config,
                                   List<EnhancedAuthProvider> providers) throws Exception {
        Bootstrap bootstrap = new Bootstrap(config, null, null, null, providers);
        bootstrap.start().block(TIMEOUT);
        return bootstrap;
    }

    private static MqttProperties authProperties(String method, byte[] data) {
        MqttProperties properties = new MqttProperties();
        if (method != null) {
            properties.add(new MqttProperties.StringProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value(), method));
        }
        if (data != null) {
            properties.add(new MqttProperties.BinaryProperty(
                    MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value(), data));
        }
        return properties;
    }

    private static String authData(MqttMessage message) {
        MqttReasonCodeAndPropertiesVariableHeader header =
                (MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader();
        Object value = header.properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        return ScramTestClient.utf8((byte[]) value);
    }

    private static byte reason(MqttMessage message) {
        return ((MqttReasonCodeAndPropertiesVariableHeader) message.variableHeader()).reasonCode();
    }

    /**
     * 完成一次 SCRAM CONNECT 握手，返回后的连接处于已认证状态。
     */
    private static void scramConnect(RawMqttClient client, String clientId) {
        String clientFirst = ScramTestClient.clientFirst(USER, "nonce-" + UUID.randomUUID());
        client.open();
        client.sendConnect(MqttVersion.MQTT_5, clientId, USER, true, 0, null,
                authProperties(ScramSha256AuthProvider.METHOD,
                        clientFirst.getBytes(StandardCharsets.UTF_8)));
        MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
        assertNotNull(serverFirstMessage);
        assertEquals((byte) 0x18, reason(serverFirstMessage));
        String serverFirst = authData(serverFirstMessage);
        String clientFinal = ScramTestClient.clientFinal(clientFirst, serverFirst,
                PASSWORD, SALT, 4096);
        client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                clientFinal.getBytes(StandardCharsets.UTF_8)));
        MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
        assertNotNull(ack);
        assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, ack.variableHeader().reasonCode());
        assertEquals(ScramSha256AuthProvider.METHOD, ack.variableHeader().properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_METHOD.value()).value());
        byte[] serverFinal = (byte[]) ack.variableHeader().properties()
                .getProperty(MqttProperties.MqttPropertyType.AUTHENTICATION_DATA.value()).value();
        assertNotNull(serverFinal);
        assertTrue(serverFinal.length > 0);
    }

    private static Bootstrap scramBootstrap(MqttConfiguration config) throws Exception {
        InMemoryScramCredentialStore store = new InMemoryScramCredentialStore();
        store.put(USER, ScramCredentials.fromPassword(USER, PASSWORD, SALT, 4096));
        return start(config, List.of(new ScramSha256AuthProvider(store)));
    }

    private static Bootstrap scramBootstrap(int port) throws Exception {
        return scramBootstrap(config(port));
    }

    @Test
    void scramFullHandshakeSucceeds() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "scram-client");
            client.ping();
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void wrongPasswordReturnsNotAuthorized() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            String clientFirst = ScramTestClient.clientFirst(USER, "nonce-wrong");
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirstMessage);
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(clientFirst, authData(serverFirstMessage),
                            "wrong", SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().reasonCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void failedAuthenticationDoesNotCreateSession() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        Bootstrap bootstrap = scramBootstrap(config);
        try (RawMqttClient client = new RawMqttClient(port)) {
            String clientFirst = ScramTestClient.clientFirst(USER, "nonce-no-session");
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "not-created", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            clientFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirstMessage = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirstMessage);
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(clientFirst, authData(serverFirstMessage),
                            "wrong", SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().reasonCode());

            ReceiveContext<?> context = NamespaceContextHolder.get(
                            config.getClusterConfig().getNamespace(),
                            config.getClusterConfig().getNode())
                    .getContext();
            assertNull(context.getSessionRegistry().get("not-created"));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void unknownMethodReturnsBadAuthenticationMethod() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", null, true, 0, null,
                    authProperties("UNKNOWN", new byte[]{1}));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_AUTHENTICATION_METHOD,
                    ack.variableHeader().reasonCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void dataWithoutMethodReturnsProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "c1", null, true, 0, null,
                    authProperties(null, new byte[]{1}));
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_PROTOCOL_ERROR,
                    ack.variableHeader().reasonCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void reauthenticationSucceeds() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "reauth");
            String reauthFirst = ScramTestClient.clientFirst(USER, "reauth-2");
            client.sendAuth((byte) 0x19, authProperties(ScramSha256AuthProvider.METHOD,
                    reauthFirst.getBytes(StandardCharsets.UTF_8)));
            MqttMessage serverFirst = client.awaitAuth(TIMEOUT);
            assertNotNull(serverFirst);
            assertEquals((byte) 0x18, reason(serverFirst));
            client.sendAuth((byte) 0x18, authProperties(ScramSha256AuthProvider.METHOD,
                    ScramTestClient.clientFinal(reauthFirst, authData(serverFirst),
                            PASSWORD, SALT, 4096).getBytes(StandardCharsets.UTF_8)));
            MqttMessage success = client.awaitAuth(TIMEOUT);
            assertNotNull(success);
            assertEquals((byte) 0x00, reason(success));
            client.ping();
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void nonAuthDuringReauthDisconnectsWithProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "strict-1");
            String reauthFirst = ScramTestClient.clientFirst(USER, "strict-nonce");
            client.sendAuth((byte) 0x19, authProperties(ScramSha256AuthProvider.METHOD,
                    reauthFirst.getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            client.write(MqttMessageBuilder.pingMessage());
            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            assertEquals((byte) 0x82, reason(disconnect));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void methodMismatchDuringReauthDisconnectsWithProtocolError() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = scramBootstrap(port);
        try (RawMqttClient client = new RawMqttClient(port)) {
            scramConnect(client, "strict-2");
            client.sendAuth((byte) 0x19, authProperties("OTHER",
                    ScramTestClient.clientFirst(USER, "mismatch")
                            .getBytes(StandardCharsets.UTF_8)));
            MqttMessage disconnect = client.awaitMessage(
                    m -> m.fixedHeader().messageType() == MqttMessageType.DISCONNECT, TIMEOUT);
            assertNotNull(disconnect);
            assertEquals((byte) 0x82, reason(disconnect));
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void authTimeoutReturnsNotAuthorized() throws Exception {
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setEnhancedAuthTimeoutSeconds(1L);
        Bootstrap bootstrap = start(config,
                List.of(new ScramSha256AuthProvider(username -> null)));
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            // 未知用户使用假 verifier，服务端会回 AUTH 0x18；之后不响应，触发超时
            client.sendConnect(MqttVersion.MQTT_5, "timeout", USER, true, 0, null,
                    authProperties(ScramSha256AuthProvider.METHOD,
                            ScramTestClient.clientFirst(USER, "timeout-nonce")
                                    .getBytes(StandardCharsets.UTF_8)));
            assertNotNull(client.awaitAuth(TIMEOUT));
            MqttConnAckMessage ack = client.awaitConnAck(Duration.ofSeconds(5));
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().reasonCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void maxRoundsReturnsNotAuthorized() throws Exception {
        EnhancedAuthProvider loop = new EnhancedAuthProvider() {
            @Override
            public String method() {
                return "LOOP";
            }

            @Override
            public EnhancedAuthSession start(EnhancedAuthContext context) {
                return data -> AuthStep.cont(new byte[]{1});
            }
        };
        int port = randomPort();
        MqttConfiguration config = config(port);
        config.setEnhancedAuthMaxRounds(2);
        Bootstrap bootstrap = start(config, List.of(loop));
        try (RawMqttClient client = new RawMqttClient(port)) {
            client.open();
            client.sendConnect(MqttVersion.MQTT_5, "loop", USER, true, 0, null,
                    authProperties("LOOP", new byte[]{1}));
            for (int i = 0; i < 2; i++) {
                assertNotNull(client.awaitAuth(TIMEOUT));
                client.sendAuth((byte) 0x18, authProperties("LOOP", new byte[]{1}));
            }
            MqttConnAckMessage ack = client.awaitConnAck(TIMEOUT);
            assertNotNull(ack);
            assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5,
                    ack.variableHeader().reasonCode());
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void v5WithoutMethodStillUsesPasswordAuth() throws Exception {
        int port = randomPort();
        Bootstrap bootstrap = start(config(port), List.of());
        try (RawMqttClient client = new RawMqttClient(port)) {
            MqttConnAckMessage ack = client.connect(MqttVersion.MQTT_5, "plain", true, 0, null);
            assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
                    ack.variableHeader().reasonCode());
            client.ping();
        } finally {
            bootstrap.shutdown();
        }
    }
}
```

**实现提示**：
- `Bootstrap.shutdown()` 已存在；不要新增 `stop()`。
- `MqttConfiguration` 与测试同包，无需 import。
- 重认证严格用例必须先 `scramConnect`，否则连接无增强认证状态。
- 读取 DISCONNECT 用 `awaitMessage`，断言 reason `0x82/0x87`。
- 未知用户超时用例依赖假 verifier 返回 AUTH `0x18`；不得发送 malformed 数据，否则会立即 `0x81` 而不是超时。

- [x] **Step 4: 运行网络测试**

Run: `mvn -pl jmqx-broker -Djmqx.network.tests=true -Dtest=Mqtt5EnhancedAuthTest test`

Expected: 全部通过。失败时按 TDD 修复实现，不放宽断言。

- [x] **Step 5: 提交**

```bash
git add jmqx-broker/src/test/java/plus/jmqx/broker/support/RawMqttClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/ScramTestClient.java \
        jmqx-broker/src/test/java/plus/jmqx/broker/mqtt/Mqtt5EnhancedAuthTest.java
git commit -m "test(v5): 增加增强认证网络闭环测试"
```

---

### Task 12: 回归、基准与文档同步

**Files:**
- Modify: `jmqx-broker/README.md`（若 Task 10 未覆盖完整）
- Modify: `docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication-design.md`
- Modify: `docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md`
- Modify: 本计划文件

- [x] **Step 1: 全量回归**

```bash
mvn -pl jmqx-broker test
mvn -pl jmqx-broker -Djmqx.network.tests=true test
mvn -pl jmqx-broker -Djmqx.integration.tests=true test
mvn -pl jmqx-client -am -Djmqx.integration.tests=true test
mvn -pl jmqx-client -Dtest='*IT' test
mvn -pl jmqx-cluster test
mvn -pl jmqx-cluster -Djmqx.integration.tests=true test
```

Expected: 全部通过（集群集成既有隔离问题按 Phase E 同样方式隔离复跑并记录，不修改阈值）。

- [x] **Step 2: 基准**

```bash
mvn -pl jmqx-broker -Djmqx.benchmark.tests=true -Dtest=MqttLoadBenchmarkTest test
```

连续 3 次，中位数 ≥ Phase E 基线 7239 msg/s 的 90%（≥6516 msg/s）。认证不在 PUBLISH 热路径，预期无回退。

- [x] **Step 3: 文档**

- 设计文档状态改为 `已实现并通过验收（日期）`，追加“实现结果”：提交清单、测试数量、基准、残余风险。
- 路线图 Phase F 行改为 ✅，状态行更新。
- 本计划所有 `- [ ]` 改为 `- [x]`，末尾追加“实际提交”。

- [x] **Step 4: 提交文档**

```bash
git add jmqx-broker/README.md \
        docs/superpowers/specs/2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication-design.md \
        docs/superpowers/specs/2026-12-02-jmqx-mqtt5-roadmap-and-session-lifecycle-design.md \
        docs/superpowers/plans/2026-12-06-jmqx-mqtt5-phase-f-enhanced-authentication.md
git commit -m "docs(v5): Phase F 增强认证验收完成"
```

---

## 完成标准

1. SCRAM-SHA-256 CONNECT 多轮握手与连接后重认证网络用例通过。
2. 未知方法 `0x8C`、格式错误 `0x81`、凭据错误 `0x87`、协议错误 `0x82` 全覆盖。
3. 认证失败不创建/接管会话，不保存/发布 Will。
4. 认证期间非 AUTH 报文 `0x82`；重认证失败 `0x87`；成功 `AUTH 0x00`。
5. 超时/最大轮次生效且可配置。
6. v3 与无 Method 的 v5 路径回归通过。
7. broker/client/cluster 全量回归通过；基准 ≥ Phase E 基线 90%。
8. README、路线图、设计文档、计划同步完成。

---

## 实际提交

Phase F 实现与测试提交 `e492d6f` 至 `f910538`（分支 `dev`，未推送），共 22 个；验收文档提交 `865a6fd` 起：

```text
e492d6f feat(v5): 增加增强认证 SPI 与注册表
56b5d11 fix(v5): 收紧增强认证 SPI 契约
9039317 feat(v5): 增加 SCRAM 凭据模型与存储
098099d test(v5): 固化 SCRAM 派生向量与契约
5ea9768 feat(v5): 增加 SCRAM-SHA-256 认证方法
76f8a39 fix(v5): 稳定 SCRAM 假 verifier 盐值
bbd5213 test(v5): 使用独立 nonce 验证假盐稳定性
09817b4 fix(v5): 消除 SCRAM 假 verifier 时序侧信道
7ba91aa fix(v5): 限制 SCRAM 输入并区分错误类型
c3ac27d feat(v5): 增加增强认证状态机与卸载执行器
e1eee82 fix(v5): 修复增强认证状态机会话所有权与超时
0399c8d fix(v5): 收紧增强认证会话释放与指标语义
1caa1a0 fix(v5): 收紧增强认证状态清理竞态与关闭路径
ccc9a14 feat(v5): 装配增强认证上下文
1e1e3f4 feat(v5): 解析增强认证属性并构造 AUTH 报文
4228122 feat(v5): 增加增强认证接收守卫
567d764 feat(v5): 接入 AUTH 报文处理
989e7be feat(v5): 接入 CONNECT 增强认证流程
3b90695 fix(v5): 将增强认证完成回调回投控制面
74afa47 feat(v5): 接入增强认证重认证与指标
711dc74 test(v5): 增加增强认证网络闭环测试
f910538 test(v5): 补增强认证 0x81 网络用例
```

计划同步提交（仅调整计划/文档，不改变实现）：`a32f502`、`be0966b`、`8672a51`、`a3b2e06`、`a534557`、`7dfcad3`、`e621b83`。
