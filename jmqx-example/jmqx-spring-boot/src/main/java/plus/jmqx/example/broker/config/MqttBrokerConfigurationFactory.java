package plus.jmqx.example.broker.config;

import cn.hutool.core.util.StrUtil;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.AbstractFactoryBean;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import plus.jmqx.broker.mqtt.MqttConfiguration;

import java.util.Map;
import java.util.Objects;

/**
 * MQTT服务配置
 *
 * @author maxid
 * @since 2025/4/26 10:52
 */
@Data
@Component
@EqualsAndHashCode(callSuper = true)
public class MqttBrokerConfigurationFactory
        extends AbstractFactoryBean<MqttConfiguration> {

    @Value(value = "${jmqx.tcp.port:1883}")
    private Integer port;

    @Value(value = "${jmqx.tcp.secure-port:8883}")
    private Integer securePort;

    @Value(value = "${jmqx.tcp.websocket-port:1884}")
    private Integer websocketPort;

    @Value(value = "${jmqx.tcp.websocket-secure-port:8884}")
    private Integer websocketSecurePort;

    @Value(value = "${jmqx.tcp.websocket-path:/mqtt}")
    private String websocketPath;

    @Value(value = "${jmqx.tcp.wiretap:false}")
    private Boolean wiretap;

    @Value(value = "${jmqx.tcp.boss-thread-size}")
    private Integer bossThreadSize;

    @Value(value = "${jmqx.tcp.work-thread-size}")
    private Integer workThreadSize;

    @Value(value = "${jmqx.tcp.business-thread-size}")
    private Integer businessThreadSize;

    @Value(value = "${jmqx.tcp.business-queue-size:100000}")
    private Integer businessQueueSize;

    @Value(value = "${jmqx.tcp.dispatch-thread-size:0}")
    private Integer dispatchThreadSize;

    @Value(value = "${jmqx.tcp.dispatch-queue-size:0}")
    private Integer dispatchQueueSize;

    @Value(value = "${jmqx.tcp.cluster-thread-size:0}")
    private Integer clusterThreadSize;

    @Value(value = "${jmqx.tcp.cluster-queue-size:0}")
    private Integer clusterQueueSize;

    @Value(value = "${jmqx.tcp.auth-timeout-millis:10000}")
    private Long authTimeoutMillis;

    @Value(value = "${jmqx.tcp.auth-thread-size:0}")
    private Integer authThreadSize;

    @Value(value = "${jmqx.tcp.auth-queue-size:0}")
    private Integer authQueueSize;

    @Value(value = "${jmqx.tcp.acl-timeout-millis:1000}")
    private Long aclTimeoutMillis;

    @Value(value = "${jmqx.tcp.acl-thread-size:0}")
    private Integer aclThreadSize;

    @Value(value = "${jmqx.tcp.acl-queue-size:0}")
    private Integer aclQueueSize;

    @Value(value = "${jmqx.tcp.message-max-size:4194304}")
    private Integer messageMaxSize;

    @Value(value = "${jmqx.tcp.low-water-mark:32768}")
    private Integer lowWaterMark;

    @Value(value = "${jmqx.tcp.high-water-mark:65536}")
    private Integer highWaterMark;

    @Value(value = "${jmqx.tcp.global-read-write-size}")
    private String globalReadWriteSize;

    @Value(value = "${jmqx.tcp.channel-read-write-size}")
    private String channelReadWriteSize;

    @Value(value = "#{${jmqx.tcp.options:{}}}")
    private Map<String, Object> options;

    @Value(value = "#{${jmqx.tcp.child-options:{}}}")
    private Map<String, Object> childOptions;

    @Value(value = "${jmqx.ssl.enable:false}")
    private Boolean sslEnabled;

    @Value(value = "${jmqx.ssl.mode:classpath}")
    private String sslMode;

    @Value(value = "${jmqx.ssl.key}")
    private String sslKey;

    @Value(value = "${jmqx.ssl.crt}")
    private String sslCrt;

    @Value(value = "${jmqx.ssl.ca}")
    private String sslCa;

    @Value(value = "${jmqx.cluster.enable:false}")
    private Boolean clusterEnabled;

    @Value(value = "${jmqx.cluster.namespace:jmqx}")
    private String clusterNamespace;

    @Value(value = "${jmqx.cluster.url:}")
    private String clusterUrl;

    @Value(value = "${jmqx.cluster.port:7771}")
    private Integer clusterPort;

    @Value(value = "${jmqx.cluster.node:node-1}")
    private String clusterNode;

    @Value(value = "${jmqx.tcp.session-expiry-sweep-millis:1000}")
    private Long sessionExpirySweepIntervalMillis;

    @Value(value = "${jmqx.tcp.max-expiry-tasks-per-tick:10000}")
    private Integer maxExpiryTasksPerTick;

    @Value(value = "${jmqx.tcp.max-session-expiry-interval:0}")
    private Long maxSessionExpiryInterval;

    @Value(value = "${jmqx.tcp.v3-session-expiry-seconds:0}")
    private Long v3SessionExpirySeconds;

    @Value(value = "${jmqx.tcp.assigned-client-id-prefix:jmqx-}")
    private String assignedClientIdPrefix;

    /**
     * 获取生成对象类型
     *
     * @return 目标类型
     */
    @Override
    public Class<?> getObjectType() {
        return MqttConfiguration.class;
    }

    /**
     * 创建 MQTT 配置实例
     *
     * @return MQTT 配置
     * @throws Exception 创建异常
     */
    @Override
    @NonNull
    protected MqttConfiguration createInstance() throws Exception {
        MqttConfiguration config = new MqttConfiguration();
        config.setPort(port);
        config.setSecurePort(securePort);
        config.setWebsocketPort(websocketPort);
        config.setWebsocketSecurePort(websocketSecurePort);
        config.setWebsocketPath(websocketPath);
        config.setWiretap(wiretap);
        if (bossThreadSize != null && bossThreadSize > 0) {
            config.setBossThreadSize(bossThreadSize);
        }
        if (workThreadSize != null && workThreadSize > 0) {
            config.setWorkThreadSize(workThreadSize);
        }
        if (businessThreadSize != null && businessThreadSize > 0) {
            config.setBusinessThreadSize(businessThreadSize);
        }
        if (businessQueueSize != null && businessQueueSize > 0) {
            config.setBusinessQueueSize(businessQueueSize);
        }
        if (dispatchThreadSize != null && dispatchThreadSize > 0) {
            config.setDispatchThreadSize(dispatchThreadSize);
        }
        if (dispatchQueueSize != null && dispatchQueueSize > 0) {
            config.setDispatchQueueSize(dispatchQueueSize);
        }
        if (clusterThreadSize != null && clusterThreadSize > 0) {
            config.setClusterThreadSize(clusterThreadSize);
        }
        if (clusterQueueSize != null && clusterQueueSize > 0) {
            config.setClusterQueueSize(clusterQueueSize);
        }
        if (authTimeoutMillis != null && authTimeoutMillis > 0) {
            config.setAuthTimeoutMillis(authTimeoutMillis);
        }
        if (authThreadSize != null && authThreadSize > 0) {
            config.setAuthThreadSize(authThreadSize);
        }
        if (authQueueSize != null && authQueueSize > 0) {
            config.setAuthQueueSize(authQueueSize);
        }
        if (aclTimeoutMillis != null && aclTimeoutMillis > 0) {
            config.setAclTimeoutMillis(aclTimeoutMillis);
        }
        if (aclThreadSize != null && aclThreadSize > 0) {
            config.setAclThreadSize(aclThreadSize);
        }
        if (aclQueueSize != null && aclQueueSize > 0) {
            config.setAclQueueSize(aclQueueSize);
        }
        config.setMessageMaxSize(messageMaxSize);
        config.setLowWaterMark(lowWaterMark);
        config.setHighWaterMark(highWaterMark);
        if (globalReadWriteSize != null) {
            config.setGlobalReadWriteSize(globalReadWriteSize);
        }
        if (channelReadWriteSize != null) {
            config.setChannelReadWriteSize(channelReadWriteSize);
        }
        if (Boolean.TRUE.equals(sslEnabled)) {
            config.setSslEnable(sslEnabled);
            if (StrUtil.isAllNotEmpty(sslKey, sslCrt, sslCa)) {
                if ("classpath".equalsIgnoreCase(sslMode)) {
                    config.setSslKey(Objects.requireNonNull(this.getClass().getResource(sslKey)).getPath());
                    config.setSslCrt(Objects.requireNonNull(this.getClass().getResource(sslCrt)).getPath());
                    config.setSslCa(Objects.requireNonNull(this.getClass().getResource(sslCa)).getPath());
                } else {
                    config.setSslKey(sslKey);
                    config.setSslCrt(sslCrt);
                    config.setSslCa(sslCa);
                }
            }
        }
        config.getClusterConfig().setEnabled(clusterEnabled);
        if (clusterEnabled) {
            config.getClusterConfig().setNamespace(clusterNamespace);
            config.getClusterConfig().setUrl(clusterUrl);
            config.getClusterConfig().setPort(clusterPort);
            config.getClusterConfig().setNode(clusterNode);
        }
        if (sessionExpirySweepIntervalMillis != null && sessionExpirySweepIntervalMillis > 0) {
            config.setSessionExpirySweepIntervalMillis(sessionExpirySweepIntervalMillis);
        }
        if (maxExpiryTasksPerTick != null && maxExpiryTasksPerTick > 0) {
            config.setMaxExpiryTasksPerTick(maxExpiryTasksPerTick);
        }
        config.setMaxSessionExpiryInterval(maxSessionExpiryInterval);
        config.setV3SessionExpirySeconds(v3SessionExpirySeconds);
        config.setAssignedClientIdPrefix(assignedClientIdPrefix);
        return config;
    }

}
