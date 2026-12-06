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
    private EnhancedAuthSession session;
    private Phase phase;
    private int rounds;
    private boolean inFlight;
    private ScheduledFuture<?> timeoutTask;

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
     */
    public void releaseSession() {
        if (session != null) {
            try {
                session.close();
            } catch (RuntimeException ignored) {
                // 会话释放为 best-effort
            }
            session = null;
        }
        if (timeoutTask != null) {
            timeoutTask.cancel(false);
            timeoutTask = null;
        }
    }

    /**
     * 终止状态机。
     */
    public void closeSession() {
        releaseSession();
        phase = Phase.CLOSED;
    }
}
