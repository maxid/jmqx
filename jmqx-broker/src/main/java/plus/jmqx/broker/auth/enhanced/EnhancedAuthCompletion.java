package plus.jmqx.broker.auth.enhanced;

/**
 * 一次认证交换的完成回调；由 ConnectProcessor/AuthProcessor 提供。
 *
 * @author maxid
 * @since 2026/12/6
 */
public interface EnhancedAuthCompletion {

    /**
     * 认证成功。
     *
     * @param finalData 最终服务端数据，可空
     */
    void success(byte[] finalData);

    /**
     * 认证失败。
     *
     * @param reasonCode 0x81 或 0x87
     */
    void failure(byte reasonCode);
}
