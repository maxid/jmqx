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
