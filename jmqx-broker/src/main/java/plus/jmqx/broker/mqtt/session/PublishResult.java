package plus.jmqx.broker.mqtt.session;

/**
 * 出站 PUBLISH 结果与所有权契约
 *
 * @author maxid
 * @since 2026/12/3
 */
public enum PublishResult {

    /** 已提交到连接，或已由会话转入待发队列；调用方不再持有消息 */
    SUBMITTED,

    /** 未提交，消息所有权仍在调用方（调用方可转待发队列） */
    NOT_SENT,

    /** 超过客户端 Maximum Packet Size，消息已释放 */
    TOO_LARGE,

    /** 已失去连接/会话绑定或队列已满，消息已释放 */
    NOT_OWNER
}
