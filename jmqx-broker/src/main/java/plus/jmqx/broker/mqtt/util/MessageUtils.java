package plus.jmqx.broker.mqtt.util;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import lombok.extern.slf4j.Slf4j;

/**
 * MQTT 消息工具
 *
 * @author maxid
 * @since 2025/4/11 09:58
 */
@Slf4j
public class MessageUtils {

    /**
     * 安全释放 MQTT 消息缓存区内存
     *
     * @param mqttMessage MQTT 消息
     */
    public static void safeRelease(MqttMessage mqttMessage) {
        if (mqttMessage.payload() instanceof ByteBuf) {
            ByteBuf buf = ((ByteBuf) mqttMessage.payload());
            MessageUtils.safeRelease("mqttMessage", buf, buf.refCnt());
        }
    }

    /**
     * 安全释放 MQTT 消息缓存区内存
     *
     * @param mqttMessage MQTT 消息
     * @param count       释放字节数
     */
    public static void safeRelease(MqttMessage mqttMessage, Integer count) {
        if (mqttMessage.payload() instanceof ByteBuf) {
            ByteBuf buf = ((ByteBuf) mqttMessage.payload());
            MessageUtils.safeRelease("mqttMessage", buf, count);
        }
    }

    /**
     * 安全释放缓存区内存
     *
     * @param buf 缓存区
     */
    public static void safeRelease(ByteBuf buf) {
        MessageUtils.safeRelease("byteBuf", buf, buf.refCnt());
    }

    /**
     * 安全释放缓存区内存
     *
     * @param name  名称
     * @param buf   缓存区
     * @param count 释放字节数
     */
    public static void safeRelease(String name, ByteBuf buf, Integer count) {
        if (count > 0) {
            buf.release(count);
            if (log.isDebugEnabled()) {
                log.debug("netty success release {} {} count {} ", name, buf, count);
            }
        }
    }

    /**
     * 包装发布消息
     *
     * @param messageId 消息ID
     * @param message   {@link MqttPublishMessage} 发布消息
     * @param mqttQoS   {@link MqttQoS} MQTT QoS
     * @return {@link MqttPublishMessage} 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS, int messageId) {
        return wrapPublishMessage(message, mqttQoS, messageId, MqttVersion.MQTT_5.protocolLevel());
    }

    /**
     * 按目标协议版本包装发布消息，retain 固定为 false；v3 目标剥离 MQTT 5 Properties
     * <p>
     * v5 目标复制源消息的 {@link MqttProperties}；v3 目标统一使用
     * {@link MqttProperties#NO_PROPERTIES}。返回消息持有源 payload 的副本，
     * 调用方需自行释放。
     *
     * @param message         源发布消息
     * @param mqttQoS         下发 QoS
     * @param messageId       消息 ID
     * @param protocolVersion 目标协议版本
     * @return 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion) {
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, false, null);
    }

    /**
     * 按目标协议版本包装发布消息，并覆写 retain 标志与附加属性
     * <p>
     * v5 目标先复制源消息属性再追加 {@code extraProperties}；源消息中的
     * Subscription Identifier 与 Topic Alias 属于客户端到服务端方向的属性，
     * 下发时一律剥离；{@code extraProperties} 由 broker 构造，原样追加。
     * v3 目标统一使用 {@link MqttProperties#NO_PROPERTIES}。返回消息持有源 payload
     * 的副本，调用方需自行释放。
     *
     * @param message         源发布消息
     * @param mqttQoS         下发 QoS
     * @param messageId       消息 ID
     * @param protocolVersion 目标协议版本
     * @param retain          下发 retain 标志
     * @param extraProperties 附加属性（v5）；v3 或 null 时忽略
     * @return 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion,
                                                        boolean retain, MqttProperties extraProperties) {
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, retain,
                extraProperties, false, null, 0L);
    }

    /**
     * 按目标协议版本包装发布消息，并按绝对过期时间回填剩余 Publication Expiry Interval
     * <p>
     * {@code rewriteExpiry=true} 时无论 {@code expiryAtMillis} 是否为 null，源消息的
     * {@code PUBLICATION_EXPIRY_INTERVAL} 都会被丢弃，仅按传入 deadline 回填。
     *
     * @param message         源发布消息
     * @param mqttQoS         下发 QoS
     * @param messageId       消息 ID
     * @param protocolVersion 目标协议版本
     * @param retain          下发 retain 标志
     * @param extraProperties 附加属性
     * @param expiryAtMillis  绝对过期时间；null=不带过期属性
     * @param nowMillis       当前时刻
     * @return 发布消息
     */
    public static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                        int messageId, byte protocolVersion,
                                                        boolean retain, MqttProperties extraProperties,
                                                        Long expiryAtMillis, long nowMillis) {
        return wrapPublishMessage(message, mqttQoS, messageId, protocolVersion, retain,
                extraProperties, true, expiryAtMillis, nowMillis);
    }

    private static MqttPublishMessage wrapPublishMessage(MqttPublishMessage message, MqttQoS mqttQoS,
                                                         int messageId, byte protocolVersion,
                                                         boolean retain, MqttProperties extraProperties,
                                                         boolean rewriteExpiry, Long expiryAtMillis,
                                                         long nowMillis) {
        MqttPublishVariableHeader srcVariableHeader = message.variableHeader();
        MqttFixedHeader srcFixedHeader = message.fixedHeader();
        MqttFixedHeader fixedHeader = new MqttFixedHeader(srcFixedHeader.messageType(), false,
                mqttQoS, retain, srcFixedHeader.remainingLength());
        MqttProperties properties = MqttProperties.NO_PROPERTIES;
        if (MqttVersion.MQTT_5.protocolLevel() == protocolVersion) {
            properties = new MqttProperties();
            if (srcVariableHeader.properties() != null) {
                for (MqttProperties.MqttProperty<?> property : srcVariableHeader.properties().listAll()) {
                    int propertyId = property.propertyId();
                    if (propertyId == MqttProperties.MqttPropertyType.SUBSCRIPTION_IDENTIFIER.value()
                            || propertyId == MqttProperties.MqttPropertyType.TOPIC_ALIAS.value()
                            || (rewriteExpiry && propertyId
                            == MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())) {
                        continue;
                    }
                    properties.add(property);
                }
            }
            if (rewriteExpiry && expiryAtMillis != null) {
                Long remaining = MessageExpiry.remainingSeconds(expiryAtMillis, nowMillis);
                if (remaining != null) {
                    properties.add(new MqttProperties.IntegerProperty(
                            MqttProperties.MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
                            remaining.intValue()));
                }
            }
            if (extraProperties != null) {
                extraProperties.listAll().forEach(properties::add);
            }
        }
        MqttPublishVariableHeader variableHeader =
                new MqttPublishVariableHeader(srcVariableHeader.topicName(), messageId, properties);
        return new MqttPublishMessage(fixedHeader, variableHeader, message.payload().copy());
    }

    /**
     * 获取释放消息字节数组
     *
     * @param byteBuf 消息ByteBuf
     * @return 字节数组
     */
    public static byte[] copyReleaseByteBuf(ByteBuf byteBuf) {
        byte[] bytes = new byte[byteBuf.readableBytes()];
        byteBuf.readBytes(bytes);
        byteBuf.resetReaderIndex();
        return bytes;
    }

    /**
     * 获取释放消息字节数组
     *
     * @param byteBuf 消息ByteBuf
     * @return 字节数组
     */
    public static byte[] copyByteBuf(ByteBuf byteBuf) {
        byte[] bytes = new byte[byteBuf.readableBytes()];
        byteBuf.resetReaderIndex();
        byteBuf.readBytes(bytes);
        byteBuf.resetReaderIndex();
        return bytes;
    }

}
