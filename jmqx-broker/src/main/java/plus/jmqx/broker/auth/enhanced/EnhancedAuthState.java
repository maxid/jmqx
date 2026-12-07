package plus.jmqx.broker.auth.enhanced;

import java.util.concurrent.ScheduledFuture;

/**
 * 连接级增强认证状态；只在连接 EventLoop 上读写。
 *
 * @author maxid
 * @since 2026/12/6
 */
public final class EnhancedAuthState {

    public enum Phase {
        CONNECT_WAIT_CLIENT, CONNECTED, REAUTH_WAIT_CLIENT, CLOSED
    }

    private final String method;
    private final EnhancedAuthProvider provider;
    private final EnhancedAuthCompletion completion;
    private final String clientId;
    private final String username;
    private volatile EnhancedAuthSession session;
    private volatile Phase phase;
    private int rounds;
    private volatile boolean inFlight;
    private volatile boolean closeDeferred;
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

    public String clientId() {
        return clientId;
    }

    public String username() {
        return username;
    }

    public EnhancedAuthSession session() {
        return session;
    }

    public void session(EnhancedAuthSession session) {
        this.session = session;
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
     * <p>幂等：会话引用先置空再关闭，重复调用不会重复关闭。</p>
     */
    public void releaseSession() {
        closeDeferred = false;
        cancelTimeoutTask();
        EnhancedAuthSession current = session;
        session = null;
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
     * <p>若 Provider 调用仍在卸载线程中执行，延迟会话关闭到回调线程，
     * 保证会话的发布与关闭都发生在连接 EventLoop 上。</p>
     */
    public void closeSession() {
        phase = Phase.CLOSED;
        cancelTimeoutTask();
        if (inFlight) {
            closeDeferred = true;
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
