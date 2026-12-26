# hot-java

Official Java SDK for the [Hot Dev](https://hot.dev) API.

- Maven Central: `dev.hot:hot-sdk`
- Package: `dev.hot.sdk`
- Requires Java 17+
- Single runtime dependency (Jackson); HTTP via the JDK's `java.net.http.HttpClient`

## Install

Gradle:

```kotlin
implementation("dev.hot:hot-sdk:1.5.0")
```

Maven:

```xml
<dependency>
  <groupId>dev.hot</groupId>
  <artifactId>hot-sdk</artifactId>
  <version>1.5.0</version>
</dependency>
```

## Quick Start

```java
import dev.hot.sdk.HotClient;
import dev.hot.sdk.StreamEvents;
import java.util.Map;

HotClient client = HotClient.builder(System.getenv("HOT_API_KEY")).build();

// baseUrl defaults to https://api.hot.dev.
// For local development with `hot dev`, use .baseUrl("http://localhost:4681").

try (StreamEvents events = client.streams().subscribeWithEvent(Map.of(
    "event_type", "team-agent:ask",
    "event_data", Map.of(
        "session_id", "web:chat:demo",
        "user_id", "web:user:demo",
        "user_name", "Demo User",
        "question", "what is blocking launch?")))) {
  while (events.hasNext()) {
    Map<String, Object> event = events.next();

    if (StreamEvents.typeOf(event).equals("stream:data")) {
      System.out.println(event.get("data_type") + " " + event.get("payload"));
    }

    if (StreamEvents.typeOf(event).equals("run:stop")) {
      System.out.println(StreamEvents.runOf(event).get("result"));
      break;
    }
  }
}
```

Authenticated clients should run server-side. Browser apps and untrusted
clients should call your own backend route instead of exposing a Hot API key.
Administrative runtime endpoints require an API key with appropriate grants. Sessions and service keys are
permission-scoped and are mainly for event publishing and stream reads.

When code has a run id but does not need the full stream, wait on its durable
terminal snapshot:

```java
Map<String, Object> run = client.runs().waitFor(
    runId,
    new RunWaitOptions().timeout(Duration.ofMinutes(5)));
```

## Async Usage

`AsyncHotClient` wraps a `HotClient` and returns `CompletableFuture`s. Calls
block a thread while they wait, so they run on a bounded pool of daemon
threads (`hot-sdk-async-N`, scaling down to zero when idle) by default, not the
common pool; pass your own with `AsyncHotClient.wrap(client, executor)`.
Streaming methods deliver events to a consumer, and cancelling their future
(`future.cancel(true)`) interrupts any in-flight connect or backoff sleep and
closes the subscription:

```java
import dev.hot.sdk.AsyncHotClient;

AsyncHotClient async = AsyncHotClient.wrap(client);
async.events()
    .publish(Map.of("event_type", "team-agent:ask", "event_data", Map.of("question", "what changed?")))
    .thenAccept(event -> System.out.println(event.get("stream_id")));
```

When a run returns a background task id, wait through the durable task resource:

```java
Map<String, Object> task = client.tasks().waitFor(
    taskId,
    new TaskWaitOptions().timeout(Duration.ofMinutes(5)));
```

The task waiter receives the latest persisted state first and reconnects, so it
cannot miss a task that completed before subscription. A failed, cancelled, or
timed-out task throws `HotTaskException` with the final task record.
The task's parent stream also emits durable `task:update` events, which is
useful when one subscription needs to coordinate several tasks.

## Errors

Non-2xx API responses throw `HotApiException` with structured fields:

```java
import dev.hot.sdk.HotApiException;

try {
  client.projects().get("missing-project");
} catch (HotApiException error) {
  System.out.println(error.statusCode() + " " + error.code() + " "
      + error.requestId() + " " + error.retryAfter());
}
```

A `403 key_scope_mismatch` throws the subclass `HotKeyScopeException`: the call
needs the other kind of API key. `requiredScope()` is `"org"` for `orgs()` and
`apiKeys()` and `"env"` for every runtime resource (see [Org API](#org-api)).

Transport failures throw `HotTransportException`; run failures from
`runs().waitFor`/`waitForRunResult`/`callHot` throw `HotRunException`; task failures throw
`HotTaskException`; wait timeouts throw `HotTimeoutException`. All are unchecked.

### Retries and reconnects

JSON requests are retried automatically (at most twice, bounded by the client's
`timeout`) when the API responds 429 with a `Retry-After` / `retry_after`
(with jitter), when `POST` receives `503 event_publish_in_progress` (for
idempotent `event_id` publishes), and on `GET`, `PUT`, `DELETE`, `HEAD` and
`OPTIONS` requests for 502, 503 and 504; other errors (including `409
event_id_conflict`) are thrown as-is. Raw requests are never retried.

Hot servers newer than 3.0.27 reject input that older ones ignored: an unknown
field when creating or changing a session, service key or API key is a 422, and
an unknown `status`, `type` or `time_range` in `runs().list` is a 400.

Durable waiters (`runs().waitFor`, `tasks().waitFor`, `waitForRunResult`,
`callHot`) and `subscribeWithEvent` reconnect across transport errors, 408, 429
and 5xx, with jittered exponential backoff (0.5 s doubling to 10 s) that honours
`Retry-After`. They stop at once on permanent errors: any other 4xx, including
401, 403 and 404. `maxAttempts` (default 5) counts consecutive failed
connections only: the API ends every subscription after 5 minutes with
`stream:complete`, and those rollovers reconnect immediately without using the
budget, so a long run is bounded only by its timeout.

A waiter's timeout is an absolute deadline covering the connection, the wait
for response headers, the stream and any backoff. Connections that receive
nothing for 45 seconds (the API sends a keepalive every 15 s) are treated as
dead and reconnected.

A handler with `retry` options reports a failed attempt with status
`pending_retry` (and `retry_run_id` once the retry has started — readable via
`StreamEvents.retryRunIdOf(event)`). Waiters and `subscribeWithEvent` keep
going and correlate the retry run immediately via `retry_run_id` or
`origin_run_id`. Replays of a retried attempt can also arrive as `run:fail` with
status `failed` before the retry run exists; such a failure (its `retry_attempt`
shows a retry was scheduled) is reported only if no retry run appears within 5
seconds, or by the waiter's deadline.

### Decimal values

JSON numbers with a fraction decode as `Double` by default, which rounds values
beyond about 16 significant digits (Hot `Dec` results, money in `event_data`).
Build the client with `useBigDecimalForFloats(true)` to decode them as
`BigDecimal` in every response, stream event and run result:

```java
HotClient client = HotClient.builder(token).useBigDecimalForFloats(true).build();
BigDecimal total = (BigDecimal) client.events().callHot("::billing/total", List.of(orderId));
```

## Resources

`HotClient` mirrors the Hot API v1 resources (plus the unauthenticated root
health check):

- `client.status()` — call the public `GET /status` health endpoint (sends no `Authorization` header; returns the unwrapped JSON map)
- `client.events()` — publish (including client-supplied `event_id` for idempotent publishing), list, get, inspect event runs, and call Hot functions with `callHot(fn, args, options)`
- `client.streams()` — subscribe to run and task updates, wait for run results, and publish events atomically (reconnects automatically across the 5-minute SSE timeout; use `.reconnect(false)` to opt out)
- `client.runs()` — list (supporting `limit`, `offset`, `status`, `type`, `time_range`, `project_id`, `stream_id`, and `function` query filters), inspect, cancel (`cancel(runId, Map.of("reason", ...))`, Hot 3.0.30+), subscribe to, and wait for durable runs
- `client.tasks()` — get, subscribe to, and wait for durable background tasks
- `client.files()` — upload, download, list, and delete files (including multipart uploads)
- `client.blobs()` — download large payloads spilled to blob storage by `blob_ref_id` (environment API keys only)
- `client.projects()` — create, list, update, activate, deactivate, and delete projects
- `client.builds()` — upload (the hash is the file's SHA-256 or the bundle's manifest hash), download, deploy, and look up live/deployed builds
- `client.context()` — manage encrypted project context variables
- `client.domains()` — register, verify, list, and delete custom domains
- `client.sessions()` — create and revoke scoped sessions
- `client.serviceKeys()` — create and revoke scoped service keys; an update changes `metadata` only (null clears it)
- `client.org()` — view usage and limits
- `client.env()` — read environment info, subscribe to environment events, and purge call traces
- `client.orgs()` — org API: sub-organizations, environments, and org and environment API keys (org API keys only)
- `client.apiKeys()` — read, narrow, rotate, and revoke API keys by id (org API keys only; `status` is one of `active`, `revoked`, `disabled`, `expired`, `issuer_inactive`, or `suspended`)

Use `client.request(...)` or `client.requestRaw(...)` as an escape hatch for
API endpoints that do not yet have a resource helper. `AsyncHotClient` mirrors
every resource (including `status()`, `blobs()`, `files().download(...)`,
`builds().download(...)`, `streams().subscribePost(...)`, `requestRaw(...)`,
and `orgs().env(...).projects()` / `.builds()` / `.context()`).

### Idempotent event publishing

Supply a caller-generated `event_id` on `events().publish(...)` to make event
publishing idempotent across retries:

```java
Map<String, Object> published = client.events().publish(Map.of(
    "event_id", "0f8fad5b-d9cb-469f-a165-70867728950e", // a UUID, new for each event
    "event_type", "order:placed",
    "event_data", Map.of("order_id", "12345")));
```

If an earlier publish with the same `event_id` is still being processed, the API
returns `503 event_publish_in_progress`, which the SDK retries automatically
(honoring `Retry-After` / `retry_after`). Reusing an `event_id` with a different
payload returns `409 event_id_conflict` as a `HotApiException`.

`subscribeWithEvent` sends its publishing request once: if the connection is
lost before the server confirms the event, the event may already be published.
To resend it after a lost connection, 408, 429 or 5xx, give the event an
`event_id` and set `retryPublish`:

```java
try (StreamEvents events = client.streams().subscribeWithEvent(
    Map.of(
        "event_id", "0f8fad5b-d9cb-469f-a165-70867728950e",
        "event_type", "order:placed",
        "event_data", Map.of("order_id", "12345")),
    new SubscribeWithEventOptions().retryPublish(true))) {
  events.forEachRemaining(event -> System.out.println(StreamEvents.typeOf(event)));
}
```

The server returns the first request's event and stream and publishes nothing
new. A different event with the same ID fails with 409 `event_id_conflict`.

**Do not set `retryPublish` against Hot 3.0.27 or older.** Those servers ignore
`event_id` on this request, so a resend can publish the event twice. On 3.0.27,
`events().publish` does honor it.

`client.env().subscribe()` requires API key credentials and a live API pub/sub
backend; local API servers without pub/sub return a 503.
`subscribeWithEvent` reconnects across the API's 5-minute SSE rollover and
stops after the final run correlated to the event it published. Unrelated
runs on the same stream do not end the iterator.

`onChunk` callbacks receive the run's `stream:data` text in order, even when
the API delivers chunks before `run:start` (hot 3.0.x does for short runs).

## Org API

An **org API key** manages a parent organization's sub-organizations: it creates
them and their environments, mints environment API keys for them, deploys
projects into them, and reads account usage. Administrators of the parent organization create org
keys in the Hot App. An org key calls only `client.orgs()` and
`client.apiKeys()`; every runtime resource (events, streams, runs, projects,
...) needs an **environment API key**, session, or service key. Calling the
other scope's routes throws `HotKeyScopeException`. Use one client per
credential:

```java
HotClient admin = HotClient.builder(System.getenv("HOT_ORG_API_KEY")).build();

Map<String, Object> subOrg = admin.orgs().create(Map.of(
    "name", "Customer", "slug", "customer-123",          // slug: at most 32 characters
    "idempotency_key", "customer-123"));                  // reuse it when retrying
String orgId = (String) ((Map<?, ?>) subOrg.get("org")).get("org_id");
String envId = (String) subOrg.get("env_id");             // the sub-organization's default environment

Map<String, Object> key = admin.orgs().createEnvApiKey(orgId, envId, Map.of(
    "description", "Customer backend",
    "permissions", Map.of("event:*", List.of("create", "read"), "stream:*", List.of("read"))));
HotClient customer = HotClient.builder((String) key.get("token")).build();
customer.events().publish(Map.of("event_type", "order:placed", "event_data", Map.of()));
```

| Method | Route |
| --- | --- |
| `orgs().list(query)` / `create(body)` / `get(orgId)` | `/v1/orgs`, `/v1/orgs/{org_id}` |
| `orgs().update(orgId, Map.of("state", "suspended"))` | `active`, `suspended` or `archived`; returns the org |
| `orgs().usage(parentOrgId)` | Account usage; pass the parent organization's id |
| `orgs().listEnvs(orgId)` / `createEnv(orgId, body)` / `getEnv(orgId, envId)` | Environments (creation is idempotent by name) |
| `orgs().listApiKeys(orgId)` / `createApiKey(orgId, body)` | Org API keys in the key's own org |
| `orgs().listEnvApiKeys(orgId, envId)` / `createEnvApiKey(orgId, envId, body)` | Environment API keys |
| `orgs().env(orgId, envId).projects()` / `.builds()` / `.context()` | Projects, builds, deploys and context in a sub-organization's environment |
| `orgs().purgeCalls(orgId, includeSubOrgs)` | Delete call traces |
| `apiKeys().get(id)` / `update(id, body)` / `rotate(id, body)` / `revoke(id)` | Any key the org key issued |

Minted keys' grants must fit inside the org key's grants. Revoking or narrowing
an org key restricts every key, service key and session issued under it on
their next request. `AsyncHotClient` has the same methods under `orgs()` and
`apiKeys()`. See the server's [org API docs](https://hot.dev/docs/api/management)
for the permission grammar.

### Org API integration tests

See [the validation record](integration/VALIDATION.md) for the tested server revision.

`integration/suborg_fixture.py` creates a disposable database and loopback API
server built from the hot revision in `integration/hot-server.ref`, seeds an org
API key, runs the SDK tests, and removes only its own resources. The canonical
fixture lives in hot-python and is synchronized across all five SDKs. For
PostgreSQL it also needs Docker, `psql` and a hot checkout (default: sibling
`hot`); the API then runs as a non-owner `NOSUPERUSER NOBYPASSRLS` login with
RLS enforced.

```bash
python3 integration/suborg_fixture.py --hot ../hot/target/debug/hot --backend postgres -- \
  ./gradlew test --tests dev.hot.sdk.SuborgIntegrationTest
# For SQLite, use --backend sqlite.
```

Coverage includes sub-organization and environment provisioning and idempotency,
identical project names in siblings, foreign-ID and stream denial, key-scope
errors in both directions, org-scoped projects and context, key rotation and
revocation, restricted environment-key grants, service and session issuance
and revocation, revocation and narrowing of an issuing org key, and sub-organization
suspension and resumption.

## Customizing the HTTP Client

`HotClient` implements `AutoCloseable` for try-with-resources convenience.
Default clients share a single lazy `java.net.http.HttpClient` with a 10-second
connect timeout and `Redirect.NEVER`, so constructing per-sub-organization
clients does not leak threads or sockets. Pass your own `HttpClient` for custom
proxies, TLS settings, or executors:

```java
HotClient client = HotClient.builder(token)
    .httpClient(HttpClient.newBuilder().proxy(mySelector).build())
    .build();
```

Injected clients must keep `HttpClient.Redirect.NEVER` (the JDK default) so
bearer credentials are never forwarded across redirects. Use the builder's
`timeout` (default 60 seconds) for JSON requests. Do not configure a
client-wide request timeout for SSE subscriptions — it would sever long-lived
streams.

## Casing Policy

Core API request and response payloads use the Hot API wire format:
`event_type`, `event_data`, `stream_id`, and so on. SDK-only options use Java
style names such as `baseUrl` and `timeout`.

The SDK never transforms user-owned payloads such as `event_data`.

## Local Development

```bash
./gradlew build     # compiles, tests, jars
./gradlew javadoc
```

## Related

- [Hot Dev documentation](https://hot.dev/docs)
- [SDK docs](https://hot.dev/docs/api/sdks)
- [JavaScript / TypeScript SDK](https://www.npmjs.com/package/@hot-dev/sdk)
- [Python SDK](https://pypi.org/project/hot-dev/)

## License

Apache-2.0
