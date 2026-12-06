package plus.jmqx.broker.metrics;

/**
 * 指标管理器 SPI
 * <p>
 * 提供可插拔的指标收集能力。SPI 实现可通过 META-INF/services 注册，
 * 系统启动时自动加载。若找不到实现，使用 NoopMetricsManager。
 * </p>
 *
 * @author maxid
 * @since 2025/4/16
 */
public interface MetricsManager {

    /**
     * 连接数 +1
     */
    default void incrementConnections() {
    }

    /**
     * 连接数 -1
     */
    default void decrementConnections() {
    }

    /**
     * 发布消息数 +1
     */
    default void incrementPublishedMessages() {
    }

    /**
     * 订阅事件数 +1
     */
    default void incrementSubscribeEvents() {
    }

    /**
     * 订阅事件数 -1
     */
    default void decrementSubscribeEvents() {
    }

    /**
     * 断开连接事件数 +1
     */
    default void incrementDisconnectEvents() {
    }

    /**
     * 丢弃消息记录
     *
     * @param reason 丢弃原因
     */
    default void recordDroppedMessage(String reason) {
    }

    /**
     * Sink 溢出记录
     *
     * @param sinkName Sink 名称
     */
    default void recordOverflow(String sinkName) {
    }

    /**
     * 记录队列深度
     *
     * @param queueName 队列名称
     * @param depth     当前深度
     */
    default void recordQueueDepth(String queueName, int depth) {
    }

    /**
     * 记录 Scheduler / Offload 池的采样指标
     *
     * @param poolName      池名称（如 auth / acl / jmqx-publish）
     * @param queueDepth    当前排队任务数
     * @param activeThreads 当前活跃线程数
     * @param rejectedTotal 累计拒绝任务数
     * @param timeoutTotal  累计超时任务数
     */
    default void recordPoolMetrics(String poolName, int queueDepth, int activeThreads,
                                   long rejectedTotal, long timeoutTotal) {
    }

    /**
     * 记录当前连接数
     *
     * @param count 连接数
     */
    default void recordConnections(int count) {
    }

    /**
     * 会话创建 +1
     */
    default void recordSessionCreated() {
    }

    /**
     * 会话恢复 +1
     */
    default void recordSessionResumed() {
    }

    /**
     * 会话过期 +1
     */
    default void recordSessionExpired() {
    }

    /**
     * Will 消息发布 +1
     */
    default void recordWillPublished() {
    }

    /**
     * 服务端分配 clientId +1
     */
    default void recordAssignedClientId() {
    }

    /**
     * 增强认证开始 +1
     */
    default void recordEnhancedAuthStarted() {
    }

    /**
     * 增强认证成功 +1
     */
    default void recordEnhancedAuthSucceeded() {
    }

    /**
     * 增强认证失败 +1
     */
    default void recordEnhancedAuthFailed() {
    }

    /**
     * 增强认证超时 +1
     */
    default void recordEnhancedAuthTimeout() {
    }

    /**
     * 增强认证轮次超限 +1
     */
    default void recordEnhancedAuthRoundExceeded() {
    }

    /**
     * 重认证开始 +1
     */
    default void recordReauthStarted() {
    }

    /**
     * 重认证成功 +1
     */
    default void recordReauthSucceeded() {
    }

    /**
     * 重认证失败 +1
     */
    default void recordReauthFailed() {
    }

}
