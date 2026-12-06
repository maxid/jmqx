package plus.jmqx.broker.mqtt;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import plus.jmqx.broker.config.Configuration;
import plus.jmqx.broker.config.ConnectMode;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * MQTT 配置
 *
 * @author maxid
 * @since 2025/4/9 11:45
 */
@Data
public class MqttConfiguration implements Configuration {

    /**
     * 默认命名空间
     */
    public static final String DEFAULT_NAMESPACE  = "jmqx-broker";
    /**
     * 默认节点标识
     */
    public static final String DEFAULT_NODE       = "node-1";
    /**
     * 默认 MQTT-WS 监听端点
     */
    public static final String WEBSOCKET_ENDPOINT = "/mqtt";
    /**
     * 默认消息最大字节数（4MB）
     */
    public static final int    DEFAULT_MESSAGE_MAX_SIZE = 4194304;

    /**
     * Netty Boss 线程数
     */
    private Integer             bossThreadSize       = Runtime.getRuntime().availableProcessors();
    /**
     * Netty Work 线程数
     */
    private Integer             workThreadSize       = Math.max(Runtime.getRuntime().availableProcessors() * 2, 8);
    /**
     * 业务分发 parallel 线程总数（按约 3:1 拆为 jmqx-publish / jmqx-control）
     */
    private Integer             businessThreadSize   = Math.max(Runtime.getRuntime().availableProcessors() * 4, 16);
    /**
     * 业务分发 Sink 队列容量
     */
    private Integer             businessQueueSize    = 100000;
    /**
     * 平台生命周期回调线程数；{@code null}/{@code <=0} 时回退 businessThreadSize
     */
    private Integer             dispatchThreadSize;
    /**
     * 平台生命周期回调队列容量；{@code null}/{@code <=0} 时回退 businessQueueSize
     */
    private Integer             dispatchQueueSize;
    /**
     * 集群消息扩散线程数；{@code null}/{@code <=0} 时使用内置默认
     */
    private Integer             clusterThreadSize    = Math.max(Runtime.getRuntime().availableProcessors() * 2, 8);
    /**
     * 集群消息扩散队列容量；{@code null}/{@code <=0} 时回退 businessQueueSize
     */
    private Integer             clusterQueueSize;
    /**
     * 连接鉴权超时时间（毫秒）
     */
    private Long                authTimeoutMillis    = 1000L;
    /**
     * 鉴权线程池大小（IO 密集型建议大于 CPU 核数）
     */
    private Integer             authThreadSize       = Math.max(Runtime.getRuntime().availableProcessors() * 4, 16);
    /**
     * 鉴权线程池队列大小
     */
    private Integer             authQueueSize        = 200000;
    /**
     * 增强认证单轮超时（秒）；null/<=0 回退 30
     */
    private Long                enhancedAuthTimeoutSeconds = 30L;
    /**
     * 增强认证最大轮次；null/<=0 回退 10
     */
    private Integer             enhancedAuthMaxRounds      = 10;
    /**
     * ACL 校验超时时间（毫秒）
     */
    private Long                aclTimeoutMillis     = 1000L;
    /**
     * ACL 线程池大小（IO 密集型建议大于 CPU 核数；与鉴权池隔离）
     */
    private Integer             aclThreadSize        = Math.max(Runtime.getRuntime().availableProcessors() * 4, 16);
    /**
     * ACL 线程池队列大小
     */
    private Integer             aclQueueSize         = 200000;
    /**
     * 消息最大限制值
     */
    private Integer             messageMaxSize        = DEFAULT_MESSAGE_MAX_SIZE;
    /**
     * 服务端入站 Receive Maximum（1..65535；0 归一化为 65535）
     */
    private Integer             receiveMaximum        = 65535;
    /**
     * 服务端支持的最大 QoS（0/1/2；越界归一化为 2）
     */
    private Integer             maximumQos            = 2;
    /**
     * 服务端 Topic Alias 上限（入站与出站分配上限，0..65535）
     */
    private Integer             topicAliasMaximum     = 16;
    /**
     * 服务端覆盖 Keep Alive（秒）：null=不覆盖，0=禁用，>0=覆盖值
     */
    private Long                serverKeepAliveSeconds;
    /**
     * 每会话出站待发队列上限，0=不限制
     */
    private Integer             maxPendingMessages    = 10000;
    /**
     * 全局读写大小限制
     */
    private String              globalReadWriteSize  = "10000000,100000000";
    /**
     * 单个 channel 读写大小限制
     */
    private String              channelReadWriteSize = "10000000,100000000";
    /**
     * Netty 低水位，默认 65536（64KB）
     */
    private Integer             lowWaterMark         = 65536;
    /**
     * Netty 高水位，默认 1048576（1MB）
     */
    private Integer             highWaterMark        = 1048576;
    /**
     * 是否开启 Netty Tcp 二进制日志，前提是 logLevel = DEBUG
     */
    private Boolean             wiretap              = true;
    /**
     * Mqtt 端口，IANA MQTT 保留端口
     */
    private Integer             port                 = 1883;
    /**
     * Mqtts 端口，IANA MQTTS 保留端口
     */
    private Integer             securePort           = 8883;
    /**
     * Mqtt Ws 端口，自定义 MQTT WS 服务端口
     */
    private Integer             websocketPort        = 1884;
    /**
     * Mqtt Wss 端口，自定义 MQTT WSS 服务端口
     */
    private Integer             websocketSecurePort  = 8884;
    /**
     * Mqtt Ws 端点地址
     */
    private String              websocketPath        = WEBSOCKET_ENDPOINT;
    /**
     * 连接模式
     */
    private ConnectMode         connectMode          = ConnectMode.UNIQUE;
    /**
     * 指定时间窗内不踢出
     */
    private Integer             notKickSeconds       = 30;
    /**
     * Netty Option 配置
     */
    private Map<String, Object> options;
    /**
     * Netty Child Option 配置
     */
    private Map<String, Object> childOptions;
    /**
     * 是否启用 SSL
     */
    private Boolean             sslEnable            = false;
    /**
     * CA 证书路径
     */
    private String              sslCa;
    /**
     * SSL 证书路径
     */
    private String              sslCrt;
    /**
     * SSL KEY 路径
     */
    private String              sslKey;
    /**
     * 集群配置
     */
    @JsonProperty("cluster")
    private ClusterConfig       clusterConfig        = ClusterConfig.builder()
            .enabled(false)
            .namespace(DEFAULT_NAMESPACE)
            .node(DEFAULT_NODE)
            .port(7771)
            .suspicionMult(10)
            .pingTimeout(3000)
            .clusterMessageBufferSize(1024)
            .build();

    // ========== 海量设备支撑配置（以下均为可选；未特别说明时默认 0 = 不限制） ==========

    /**
     * 最大连接数限制，0=不限制
     */
    private Integer maxConnections = 0;

    /**
     * 每客户端离线消息队列上限，0=不限制
     */
    private Integer maxOfflineQueueSize = 0;

    /**
     * 总离线消息存储上限，0=不限制
     */
    private Long maxTotalOfflineMessages = 0L;

    /**
     * 保留消息总数上限，0=不限制
     */
    private Long maxRetainMessageCount = 0L;

    /**
     * 每会话 QoS2 飞行消息上限，0=不限制
     */
    private Integer maxInflightQos2 = 0;

    /**
     * 每会话主题订阅数上限，0=不限制
     */
    private Integer maxTopicSubscriptions = 0;

    /**
     * 是否启用指标收集
     */
    private Boolean metricsEnabled = false;

    /**
     * 连接速率限制（连接/秒），0=不限制
     */
    private Integer connectionRateLimit = 0;

    /**
     * 会话过期/Will Delay 扫描周期（毫秒）
     */
    private Long sessionExpirySweepIntervalMillis = 1000L;

    /**
     * 单次扫描最多处理的任务数，防止大规模同时过期造成长停顿
     */
    private Integer maxExpiryTasksPerTick = 10000;

    /**
     * v5 会话过期上限（秒），0=不限制；超过时 CONNACK 回写实际值
     */
    private Long maxSessionExpiryInterval = 0L;

    /**
     * v3 持久会话过期（秒），0=永不过期
     */
    private Long v3SessionExpirySeconds = 0L;

    /**
     * 服务端分配 clientId 前缀
     */
    private String assignedClientIdPrefix = "jmqx-";

    /**
     * CONNACK Response Information；null 或空表示不下发；
     * 由 ConnectProcessor 直接在成功 CONNACK 构造，不经过 ReasonProperties
     */
    private String responseInformation;

    /**
     * 是否在错误路径附带 Reason String
     */
    private boolean reasonStringEnabled = true;

    /**
     * 按 reason code 覆盖默认 Reason String
     */
    private Map<Integer, String> reasonStrings = new LinkedHashMap<>();

    /**
     * 控制包附加 User Property
     */
    private Map<String, String> serverUserProperties = new LinkedHashMap<>();

    /**
     * 集群配置
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClusterConfig {

        /**
         * 集群标识分隔符
         */
        public static final String          SEPARATOR = ":";
        /**
         * 开启集群
         */
        private             boolean         enabled;
        /**
         * 集群url
         */
        private             String          url;
        /**
         * 集群启动本地端口
         */
        private             Integer         port;
        /**
         * 集群名称 需要唯一
         */
        private             String          node;
        /**
         * 集群空间 需要一致才能通信
         */
        private             String          namespace;
        /**
         * 集群额外配置（主要用于容器映射）
         */
        private             ClusterExternal external;

        /**
         * 集群故障检测器 Ping 超时（毫秒）
         */
        private Integer pingTimeout;

        /**
         * 集群成员怀疑倍数
         */
        private Integer suspicionMult;

        /**
         * 集群消息 Sink 缓冲区大小，默认 1024
         */
        private Integer clusterMessageBufferSize = 1024;

        /**
         * 获取集群唯一标识
         *
         * @return 集群唯一标识
         */
        public String getClusterId() {
            return node != null && !node.isEmpty() ? namespace + SEPARATOR + node : namespace;
        }

    }

    /**
     * 集群外部曝光配置
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClusterExternal {

        /**
         * 本地曝光host
         */
        private String  host;
        /**
         * 本地曝光port
         */
        private Integer port;

    }

}
