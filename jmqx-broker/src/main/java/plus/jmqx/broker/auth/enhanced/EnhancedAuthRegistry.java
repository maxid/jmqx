package plus.jmqx.broker.auth.enhanced;

import plus.jmqx.broker.spi.DynamicLoader;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 按方法名索引的增强认证 Provider 注册表。
 * <p>注册表在构造完成后不可变，可安全用于并发读取。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthRegistry {

    private final Map<String, EnhancedAuthProvider> providers = new LinkedHashMap<>();

    private final Set<String> methods;

    /**
     * 创建注册表；重复方法名直接失败。
     *
     * @param providers provider 集合，可空
     */
    public EnhancedAuthRegistry(Collection<EnhancedAuthProvider> providers) {
        if (providers != null) {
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
        this.methods = Collections.unmodifiableSet(new LinkedHashSet<>(this.providers.keySet()));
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
     * 已注册方法名，保持注册顺序且不可修改。
     *
     * @return 方法名集合
     */
    public Set<String> methods() {
        return methods;
    }
}
