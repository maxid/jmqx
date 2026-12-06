package plus.jmqx.broker.auth.enhanced;

import java.util.Objects;

/**
 * 认证交换的下一步。
 * <p>注意：本记录不是 {@code byte[]} 数据的内容值类型；record 自动生成的
 * {@link #equals(Object)} / {@link #hashCode()} 比较的是数组引用。需要按内容比较时，
 * 请使用 {@link #data()} 并自行比较数组内容。</p>
 *
 * @param status     状态
 * @param data       发送给客户端的数据；失败时为空数组
 * @param reasonCode 失败原因码，仅允许 {@link #MALFORMED_PACKET} / {@link #NOT_AUTHORIZED}
 * @author maxid
 * @since 2026/12/6
 */
public record AuthStep(Status status, byte[] data, byte reasonCode) {

    /**
     * Malformed Packet 原因码（0x81）。
     */
    public static final byte MALFORMED_PACKET = (byte) 0x81;

    /**
     * Not Authorized 原因码（0x87）。
     */
    public static final byte NOT_AUTHORIZED = (byte) 0x87;

    public enum Status {
        CONTINUE, SUCCESS, FAILURE
    }

    public AuthStep {
        Objects.requireNonNull(status, "status");
        if (status == Status.FAILURE) {
            data = new byte[0];
            if (reasonCode != MALFORMED_PACKET && reasonCode != NOT_AUTHORIZED) {
                reasonCode = NOT_AUTHORIZED;
            }
        } else {
            data = data == null ? new byte[0] : data.clone();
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
