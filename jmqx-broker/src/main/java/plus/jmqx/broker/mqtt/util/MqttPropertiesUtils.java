package plus.jmqx.broker.mqtt.util;

import io.netty.handler.codec.mqtt.MqttProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * MQTT 5 Property 读取工具
 *
 * @author maxid
 * @since 2026/12/2
 */
public final class MqttPropertiesUtils {

    private MqttPropertiesUtils() {
    }

    /**
     * 读取整型属性（byte/int 属性在 Netty 中均为 IntegerProperty）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static Integer getInt(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.IntegerProperty integerProperty) {
            return integerProperty.value();
        }
        return null;
    }

    /**
     * 读取整型属性，缺省返回默认值
     *
     * @param props 属性集合
     * @param type  属性类型
     * @param def   默认值
     * @return 值
     */
    public static int getInt(MqttProperties props, MqttProperties.MqttPropertyType type, int def) {
        Integer value = getInt(props, type);
        return value == null ? def : value;
    }

    /**
     * 读取无符号 32 位整数属性（Session Expiry 等）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 无符号值；不存在返回 null
     */
    public static Long getUnsignedInt(MqttProperties props, MqttProperties.MqttPropertyType type) {
        Integer value = getInt(props, type);
        return value == null ? null : Integer.toUnsignedLong(value);
    }

    /**
     * 读取字符串属性
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static String getString(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.StringProperty stringProperty) {
            return stringProperty.value();
        }
        return null;
    }

    /**
     * 读取二进制属性
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static byte[] getBinary(MqttProperties props, MqttProperties.MqttPropertyType type) {
        if (props == null) {
            return null;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(type.value());
        if (property instanceof MqttProperties.BinaryProperty binaryProperty) {
            return binaryProperty.value();
        }
        return null;
    }

    /**
     * 读取单字节属性（Payload Format Indicator 等）
     *
     * @param props 属性集合
     * @param type  属性类型
     * @return 值；不存在返回 null
     */
    public static Byte getByte(MqttProperties props, MqttProperties.MqttPropertyType type) {
        Integer value = getInt(props, type);
        return value == null ? null : value.byteValue();
    }

    /**
     * 读取全部 User Property
     *
     * @param props 属性集合
     * @return 有序用户属性 Map
     */
    public static Map<String, String> getUserProperties(MqttProperties props) {
        if (props == null) {
            return Collections.emptyMap();
        }
        List<? extends MqttProperties.MqttProperty> properties =
                props.getProperties(MqttProperties.MqttPropertyType.USER_PROPERTY.value());
        if (properties == null || properties.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Object property : properties) {
            if (property instanceof MqttProperties.UserProperty userProperty) {
                result.put(userProperty.value().key, userProperty.value().value);
            }
        }
        return result;
    }

}
