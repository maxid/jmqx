package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * 一次认证交换的只读上下文。
 *
 * @param clientId         客户端 ID，非空（认证前已解析）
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
