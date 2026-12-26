package dev.hot.sdk;

import dev.hot.sdk.internal.Json;
import dev.hot.sdk.internal.RunWaiter;
import dev.hot.sdk.internal.Transport;
import java.util.Map;

/** Lists and inspects runs. */
public final class RunsResource {

  private final Transport transport;

  RunsResource(Transport transport) {
    this.transport = transport;
  }

  /** Returns the run list envelope (data + pagination). */
  public Map<String, Object> list() {
    return list(null);
  }

  /** Returns the run list envelope filtered by query parameters. */
  public Map<String, Object> list(Map<String, String> query) {
    return transport.requestJson("GET", "/runs", null, query);
  }

  /**
   * Returns run counts: {@code total_runs} and one per status. Hot 3.0.27 and older leave out
   * {@code pending_retry}.
   */
  public Map<String, Object> stats() {
    return Json.dataObject(transport.requestJson("GET", "/runs/stats", null, null));
  }

  /** Returns a single run. */
  public Map<String, Object> get(String runId) {
    return Json.dataObject(
        transport.requestJson("GET", "/runs/" + Transport.enc(runId), null, null));
  }

  /** Asks for a run to stop without giving a reason. See {@link #cancel(String, Map)}. */
  public Map<String, Object> cancel(String runId) {
    return cancel(runId, null);
  }

  /**
   * Asks for a run to stop and returns the run as it is now; {@code {"reason": "..."}} (at most 500
   * characters) becomes part of the run's result.
   *
   * <p>A running one stops shortly after, so the returned {@code status} is usually still {@code
   * running}; {@link #waitFor(String)} throws {@link HotRunException} once it is {@code cancelled}.
   * One that waits for its next retry is cancelled at once. A run that has already ended throws
   * {@link HotApiException} with status 409 and code {@code run_not_active}. Needs Hot 3.0.30 or
   * newer.
   */
  public Map<String, Object> cancel(String runId, Map<String, Object> body) {
    return Json.dataObject(
        transport.requestJson("POST", "/runs/" + Transport.enc(runId) + "/cancel", body, null));
  }

  /** Deletes a run's call traces. Returns {@code {calls_deleted, blob_refs_released, complete}}. */
  public Map<String, Object> purgeCalls(String runId) {
    return Json.dataObject(
        transport.requestJson("DELETE", "/runs/" + Transport.enc(runId) + "/calls", null, null));
  }

  /** Subscribes to durable snapshots of a single run. */
  public StreamEvents subscribe(String runId) {
    return transport.stream(
        "GET", "/runs/" + Transport.enc(runId) + "/subscribe", null, null);
  }

  /** Waits until a run succeeds, fails, or is cancelled. */
  public Map<String, Object> waitFor(String runId) {
    return waitFor(runId, new RunWaitOptions());
  }

  /** Waits until a run is terminal, reconnecting according to {@code options}. */
  public Map<String, Object> waitFor(String runId, RunWaitOptions options) {
    RunWaitOptions effective = options != null ? options : new RunWaitOptions();
    return RunWaiter.waitForRun(
        transport, runId, effective.timeout(), effective.maxAttempts());
  }
}
