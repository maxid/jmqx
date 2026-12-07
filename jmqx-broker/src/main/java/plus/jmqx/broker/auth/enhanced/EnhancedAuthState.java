package plus.jmqx.broker.auth.enhanced;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 连接级增强认证状态。
 * <p>正常路径只在连接 EventLoop 上读写；连接销毁路径可能从其他线程把
 * {@link #closeSession()} 投递到 EventLoop。</p>
 * <p>{@link EnhancedAuthSession#close()} 保证不与 {@link EnhancedAuthSession#next(byte[])} 并发；
 * EventLoop 已终止时允许在其他线程执行，因此 Provider 的 {@code close()} 必须幂等。</p>
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthState {

    public enum Phase {
        CONNECT_WAIT_CLIENT, CONNECTED, REAUTH_WAIT_CLIENT, CLOSED
    }

    private static final EnhancedAuthCompletion NOOP_COMPLETION = new EnhancedAuthCompletion() {
        @Override
        public void success(byte[] finalData) {
        }

        @Override
        public void failure(byte reasonCode) {
        }
    };

    private final String method;
    private final EnhancedAuthProvider provider;
    private volatile EnhancedAuthCompletion completion;
    private final String clientId;
    private final String username;
    private final AtomicReference<EnhancedAuthSession> session = new AtomicReference<>();
    private volatile Phase phase;
    private int rounds;
    private volatile boolean inFlight;
    private volatile ScheduledFuture<?> timeoutTask;

    public EnhancedAuthState(String method, EnhancedAuthProvider provider,
                             EnhancedAuthCompletion completion, Phase phase,
                             String clientId, String username) {
        this.method = method;
        this.provider = provider;
        this.completion = completion;
        this.phase = phase;
        this.clientId = clientId;
        this.username = username;
    }

    public String method() {
        return method;
    }

    public EnhancedAuthProvider provider() {
        return provider;
    }

    public EnhancedAuthCompletion completion() {
        return completion;
    }

    /**
     * 释放完成回调引用，避免长期持有 CONNECT 报文与 payload。
     */
    public void clearCompletion() {
        this.completion = NOOP_COMPLETION;
    }

    public String clientId() {
        return clientId;
    }

    public String username() {
        return username;
    }

    public EnhancedAuthSession session() {
        return session.get();
    }

    public void session(EnhancedAuthSession session) {
        this.session.set(session);
    }

    public Phase phase() {
        return phase;
    }

    public void phase(Phase phase) {
        this.phase = phase;
    }

    public int rounds() {
        return rounds;
    }

    public int incrementRounds() {
        return ++rounds;
    }

    public boolean inFlight() {
        return inFlight;
    }

    public void inFlight(boolean inFlight) {
        this.inFlight = inFlight;
    }

    public ScheduledFuture<?> timeoutTask() {
        return timeoutTask;
    }

    public void timeoutTask(ScheduledFuture<?> timeoutTask) {
        this.timeoutTask = timeoutTask;
    }

    /**
     * 释放 Provider 会话与超时任务，保留状态对象。
     * <p>会话引用通过 {@code getAndSet(null)} 摘除，只有取得非空引用的调用者执行
     * {@code close()}，保证 close-once 且重复调用幂等。</p>
     */
    public void releaseSession() {
        cancelTimeoutTask();
        EnhancedAuthSession current = session.getAndSet(null);
        if (current != null) {
            try {
                current.close();
            } catch (RuntimeException ignored) {
                // 会话释放为 best-effort
            }
        }
    }

    /**
     * 终止状态机。
     * <p>若 Provider 调用仍在卸载线程中执行，这里只标记 CLOSED 并取消超时；
     * 延迟关闭由事件循环回调中的 {@link #releaseSession()} 完成。</p>
     */
    public void closeSession() {
        phase = Phase.CLOSED;
        cancelTimeoutTask();
        if (inFlight) {
            return;
        }
        releaseSession();
    }

    private void cancelTimeoutTask() {
        ScheduledFuture<?> task = timeoutTask;
        timeoutTask = null;
        if (task != null) {
            task.cancel(false);
        }
    }
}
