package dev.hot.sdk;

/** Optional parameters for {@link StreamsResource#subscribeWithEvent}. */
public final class SubscribeWithEventOptions {

  private String project;
  private boolean reconnect = true;
  private int maxAttempts = 5;
  private boolean retryPublish;

  /** Scopes the subscription to a project id or slug. */
  public SubscribeWithEventOptions project(String project) {
    this.project = project;
    return this;
  }

  /** Automatically resubscribe across the API's 5-minute SSE rollover (default true). */
  public SubscribeWithEventOptions reconnect(boolean reconnect) {
    this.reconnect = reconnect;
    return this;
  }

  /**
   * Caps consecutive failed reconnects (default 5). Connections that deliver events or end with
   * the API's 5-minute stream:complete rollover reset the count, so a long run never exhausts it.
   * Permanent errors (4xx other than 408 and 429) stop at once.
   */
  public SubscribeWithEventOptions maxAttempts(int maxAttempts) {
    this.maxAttempts = maxAttempts;
    return this;
  }

  /**
   * Also sends the publishing request again when it fails before the server confirms the event: a
   * lost connection, 408, 429 or any 5xx (default false, because the event may already be
   * published).
   *
   * <p>Needs an {@code event_id} in the body, which makes the server return the first request's
   * event instead of publishing another; without one {@code subscribeWithEvent} throws {@link
   * IllegalArgumentException}. <strong>Hot 3.0.27 and older ignore {@code event_id} on this
   * request, so there a resend can publish the event twice.</strong> Has no effect with {@code
   * reconnect(false)}.
   */
  public SubscribeWithEventOptions retryPublish(boolean retryPublish) {
    this.retryPublish = retryPublish;
    return this;
  }

  public String project() {
    return project;
  }

  public boolean reconnectEnabled() {
    return reconnect;
  }

  public int maxAttempts() {
    return maxAttempts;
  }

  public boolean retryPublishEnabled() {
    return retryPublish;
  }
}
