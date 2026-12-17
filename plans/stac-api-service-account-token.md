# Plan: send service account access token with STAC API requests (for selected domains)

Status: draft (brainstorm phase).
Alternative to [stac-api-user-access-token.md](stac-api-user-access-token.md).

Issue: [#2101](https://github.com/Open-EO/openeo-geopyspark-driver/issues/2101)

## Decisions so far

- One service account per STAC API/domain.
- Service account details (issuer, client id, where to find the secret, scope/audience, caching/refresh settings, ...)
  come from config.
- Token lifetime is in the order of hours (e.g. 2 hours).
- One global throttling budget (per service account) is intended:
  no need to send user/job identification.
- Threat model: a short-lived access token in the batch job context is acceptable,
  the client secret must stay out of it.
- Batch jobs: token snapshot at job start (option A below).
- Failure handling: fail open (do the request without token, log a warning),
  also when the STAC API rejects the token (403 observed for an invalid token): retry without token.
- Secret provisioning to the web app: whatever is easiest for a proof of concept,
  with room to migrate to a better long term solution.
- Proof of concept: service account tokens only.
  Longer term, user access tokens might have to be supported too (for other STAC APIs),
  so keep the design open for that.
- STAC API requests in batch jobs are considered driver-only for now.

## Context

Changed requirement: instead of the openEO user's access token,
STAC API requests to a known selection of STAC API domains (allow list)
must carry an access token of a **service account** (`Authorization: Bearer <access_token>`).
Purpose is still throttling (not access control).

Consequences compared to the user access token approach:

- The token is not tied to a user, so there is no need to plumb `user` through all call sites:
  a process-wide token provider is sufficient.
- Throttling at the STAC API side becomes per service account (one global budget for the backend), not per user.
- Obtaining the token requires the OIDC client credentials grant (or a secretless variant of it, see below).
  The client secret (or equivalent credential) must be handled securely,
  and in particular must not leak into the batch job context.
- Access tokens are short-lived, so the web app has to refresh them in time.
  The batch job does not refresh: it just uses the access token provided at job start
  (no refresh attempts, so no secret needed in the batch job context).
- The shared STAC response cache can stay shared across users (same token for everybody anyway).

## Existing building blocks

- `openeo_driver.util.auth` (openeo-python-driver):
  - `ClientCredentials` (`oidc_issuer`, `client_id`, `client_secret`),
    with the compact `{client_id}:{client_secret}@{oidc_issuer}` env var format (`from_credentials_string`).
  - `ClientAssertionCredentials` (`token_url`, `client_id`, `scope`, `assertion_file`):
    client credentials grant with a JWT client assertion (RFC 7523),
    e.g. a projected Kubernetes service account token ("workload identity federation"), so no client secret.
  - `ClientCredentialsAccessTokenHelper`: fetches and caches access tokens
    (expiry based on `expires_in` minus an `expiration_buffer` of 5 minutes by default; `invalidate_cache()`).
    No locking: concurrent threads might fetch a token simultaneously (harmless, but wasteful).
- Precedents for loading credentials from env vars:
  - EJR: `get_ejr_credentials_from_env` (openeo-python-driver `openeo_driver/jobregistry/ejr.py`):
    client assertion style (`OPENEO_EJR_OIDC_CLIENT_ASSERTION_FILE`, `..._TOKEN_URL`, `..._CLIENT_ID`, `..._SCOPE`)
    or compact style (`OPENEO_EJR_OIDC_CLIENT_CREDENTIALS`).
  - ETL API: `get_etl_api_credentials_from_env`, `MultiEtlApiConfig` (multiple endpoints, one credentials env var each)
    in `openeogeotrellis/integrations/etl_api.py`.
- From the user access token work (PR [#2102](https://github.com/Open-EO/openeo-geopyspark-driver/pull/2102)), reusable as is:
  - `UrlPrefixMatcher` (`openeogeotrellis/util/url.py`) and the allow list config.
  - `auth_headers` plumbing in `ResilientStacIO`, `LoggingStacApiIO`, `ItemCollection.from_stac_api`,
    `await_stac_object`, `LiveStacSourceResolver` (`openeogeotrellis/integrations/stac.py`, `openeogeotrellis/stac/`).
    `get_headers(url)` is evaluated per request, so a token provider behind it gets refresh "for free".
  - `_RequestsAuthAdapter` (requests `AuthBase` adapter).
  - `_RedactAuthorizationLogFilter` (pystac/pystac-client DEBUG logging of request headers).
- Batch jobs on Kubernetes run with K8s service account `batch-jobs`
  (`openeogeotrellis/deploy/sparkapplication_template.yaml.j2`, `sparkapplication_podtemplate_base.yaml.j2`).
  Note: EJR client credentials are currently passed to batch job pods as plain env var
  (`OPENEO_EJR_OIDC_CLIENT_CREDENTIALS` in the SparkApplication spec),
  so "no secrets in the batch job context" is stricter than current practice.

## Where STAC API requests happen

1. **Web app** (sync processing, dry-run/validation at job start, ...):
   the web app can hold the credentials and use `ClientCredentialsAccessTokenHelper` directly.
   Caveat: in sync processing the web app is the Spark driver, and Spark conf is shipped to executors
   (which run user code, e.g. UDFs): never put the credentials in Spark conf (or `spark.executorEnv`).
2. **Batch job driver** (process graph evaluation, e.g. `load_stac`): the hard part, see below.
3. **Executors**: considered out of scope (no STAC API requests there, as far as known).

## Threat model

User code (UDFs) runs in batch job pods (executors, possibly the driver too).
So anything available to the batch job (env vars, mounted files, Spark conf, process memory)
should be considered readable by the user.

- A client secret in the batch job context: not acceptable (long-lived, can mint tokens indefinitely).
- A short-lived access token in the batch job context: acceptable.
  (Worst case: a user abuses the service account's throttling quota for the token's lifetime.)

## Options for batch jobs

A. **Token snapshot at job start**: the web app fetches a service account access token when starting the batch job
   and passes it to the batch job like the user access token now (Spark conf `spark.openeo.*`, which Spark UI redacts
   by default for keys matching `token|secret|...`; or through the per-job K8s secret `batch_job_cfg_secret_name`).
   - Pro: simplest, no credentials in the batch job, mostly the same relay as for the user access token.
   - Con: no refresh. The token can expire during queueing or execution
     (depends on the token lifetime vs. queueing time and when the STAC requests happen in the job:
     usually early in process graph evaluation).
     Needs graceful fallback: retry without token when the STAC API rejects it (401/403).
B. **Token vending endpoint**: the batch job gets fresh tokens from an internal web app endpoint (or a dedicated small service),
   authenticated with a job-scoped credential (e.g. a random per-job nonce in the per-job K8s secret,
   only valid while the job is running).
   - Pro: refresh, no client secret in the batch job, revocable per job.
   - Con: new (internal) endpoint and its auth, network path from batch jobs to the web app,
     extra load on the web app (mitigated by caching on both sides).
C. **Workload identity (client assertion)**: project a K8s service account token (with the IdP as audience)
   into the batch job driver pod and use `ClientAssertionCredentials` (as already supported for EJR).
   - Pro: no static secret, refresh built in, existing code path.
   - Con: needs IdP support for federated client authentication with K8s service account tokens,
     and cluster setup (projected volume, issuer trust).
     The projected token is itself a short-lived credential readable by user code,
     and all batch jobs share the `batch-jobs` K8s service account:
     a user could mint service account access tokens while the job runs (similar to option B, but less controllable).
D. **Client secret in batch job** (K8s secret mounted as env var or file): like EJR today.
   Simplest refresh, but violates the requirement. Listed for completeness.
E. **Header-injecting egress proxy**: batch jobs talk to allow-listed STAC APIs through an internal reverse proxy
   that adds the token. No token at all in the batch job.
   - Con: infra heavy, needs URL rewriting (STAC responses contain absolute links to the original host),
     transparent HTTPS header injection requires TLS interception.

Decision: **A** (cheap, reuses the existing relay), with graceful handling of expired tokens.
**B** or **C** remain options if token lifetime turns out to be too short in practice
(e.g. long queueing times).

Points of attention for A:

- The web app caches tokens (`ClientCredentialsAccessTokenHelper`) until shortly before expiry
  (`expiration_buffer`, default 5 minutes), so a cached token could be almost expired when handed to a batch job.
  The snapshot for a batch job needs a minimum remaining lifetime (e.g. 1 hour, configurable):
  fetch a fresh token if the cached one doesn't satisfy that.
- Optionally relay the expiry time along with the token, so the batch job can stop sending it once expired
  (saves a rejected round trip per request; the rejected token fallback covers correctness anyway).
- With one service account per STAC API, the relay carries one token per service account
  (e.g. a JSON mapping `{service_account_id: {"access_token": ..., "expires_at": ...}}`).
  The batch job gets the URL prefixes from its own (identical) backend config.
- Only fetch tokens for service accounts that are relevant for the job?
  Simpler for a PoC: snapshot all of them (they are few, and cached in the web app anyway).
- Transport: per-job K8s secret (`batch_job_cfg_secret_name`) or Spark conf
  (Spark UI redacts conf keys matching `secret|password|token|...` by default).

## Design (common core)

- **Service account config**: a `GpsBackendConfig` option with a list of service account entries
  (a small `attrs` class, e.g. `StacApiServiceAccount`), each with:
  - `id`: identifier (e.g. for logging and as key in the batch job token relay)
  - `url_prefixes`: STAC API URL prefixes (allow list, normalized/matched with `UrlPrefixMatcher`)
  - `oidc_issuer`, `client_id`
  - where to find the client secret: `client_secret_env_var` or `client_secret_file`
    (the secret itself is not in the config: the config is a python file that ends up in images, logs, ...).
    For the PoC, supporting one of both (e.g. env var, provisioned like EJR/ETL credentials) is enough,
    other sources (Vault, client assertion as in option C, ...) can be added later
    without changing the rest of the design.
  - optional `scope`/`audience`
  - caching/refresh settings: e.g. `expiration_buffer` (refresh margin in the web app)
    and `batch_job_min_remaining_lifetime` (see option A).
  Overlapping URL prefixes between entries: reject at runtime (or first match wins).
  Default: empty list (feature off).
- **Token provider** abstraction (HTTP library agnostic, minimal interface: `get_access_token() -> Optional[str]`,
  returning `None` to fail open):
  - Web app: per service account a `ClientCredentialsAccessTokenHelper`
    (from openeo-python-driver; might need a small extension to expose the expiry time and to force a fresh token,
    for the batch job snapshot).
    Catches and logs token fetch failures (fail open), with some back-off to avoid hammering the IdP on every request.
  - Batch job (option A): static snapshot token with expiry time (returns `None` once expired).
  - Later (option B/C): vending endpoint client or `ClientCredentialsAccessTokenHelper` with `ClientAssertionCredentials`.
- **`BearerTokenHeaders`** with `get_headers(url)`:
  generalization of `UserAccessTokenHeaders`, holding a list of `(UrlPrefixMatcher, token provider)` pairs
  (one per service account). Returns `Authorization: Bearer <token>` for the first matching pair
  with an available token, empty otherwise.
  Calls the token provider per (allow-listed) request, so refresh is transparent.
  This also leaves room to add user access token support later (just another pair, with a user token provider).
- **Process-wide instance**: built lazily from config and cached per process
  (e.g. `get_stac_api_auth_headers()`), so that tokens are reused across requests and jobs.
  In the batch job: set up from the token relay in `deploy/batch_job.py`.
  StacIO implementations default to it, which avoids plumbing through all call sites
  (the explicit `auth_headers` parameters can stay for testing and overriding).
- **Rejected token fallback**: a quick test showed that an invalid token results in `403 Forbidden`
  (expired token not tested yet, could be 401 or 403).
  A hard failure is worse than default (anonymous) throttling, so on 401/403 for a request that carried a token:
  retry once without `Authorization` header (fail open, log a warning).
  - Where: in the requests adapter (`_RequestsAuthAdapter`), so it covers both StacIO implementations
    (through `session.auth`) without touching their request logic,
    and independent of the urllib3 `Retry` config (403 is not in `status_forcelist`, and shouldn't be).
    Same pattern as requests' own `HTTPDigestAuth` (`handle_401`): in `__call__`, when a token was added,
    register a response hook on the request (`request.register_hook("response", ...)`), which on 401/403
    consumes and closes the response, copies the prepared request (`r.request.copy()`),
    removes the `Authorization` header, resends it with `r.connection.send(prep, **kwargs)`
    and appends the original response to `history`.
    Only one retry: the retried request has no token, so no loop.
  - Report the rejection back to the HTTP library agnostic core (e.g. `BearerTokenHeaders.handle_rejected_token(url)`),
    so subsequent requests don't waste a round trip on a known bad token:
    - batch job: stop sending that service account's token for the rest of the job.
    - web app: invalidate the cached token (`invalidate_cache()`), so a later request fetches a fresh one
      (with some back-off, to avoid hammering the IdP when tokens keep getting rejected).
  - Side effect: a genuine 403 (access denied with valid token) also triggers an anonymous retry,
    which will just fail again with 403. Acceptable.
  - With this fallback, tracking the token expiry time in the batch job becomes an optional optimization
    (saves a round trip per request once the token has expired).
- **Logging**: never log tokens or secrets (`ClientCredentials.__repr__` already hides the secret),
  keep `_RedactAuthorizationLogFilter`.
- **Thread safety**: `ClientCredentialsAccessTokenHelper` has no locking:
  concurrent requests might fetch a token simultaneously. Harmless, add a lock if it turns out to be a problem.

## Implementation plan (option A)

1. Config: `StacApiServiceAccount` entries in `GpsBackendConfig` (`openeogeotrellis/config/config.py`),
   with validation (e.g. URL prefixes through `UrlPrefixMatcher`, exactly one secret source).
2. Token providers (web app client credentials based, batch job snapshot based) and `BearerTokenHeaders`
   (replacing `UserAccessTokenHeaders`), with tests (header only on allow-listed URLs,
   right token per service account, refresh, fail open on token fetch failure).
3. Rejected token fallback in `_RequestsAuthAdapter` (retry once without token on 401/403)
   and `handle_rejected_token` in `BearerTokenHeaders`/token providers.
   Tests: with `responses`/`requests_mock` returning 403 for requests with `Authorization` header:
   for both `ResilientStacIO` and `LoggingStacApiIO`, the anonymous retry succeeds,
   and subsequent requests (batch job) don't send the token anymore.
4. Process-wide auth headers (`get_stac_api_auth_headers()`), used as default in `ResilientStacIO` and `LoggingStacApiIO`.
   Drop the `from_user` based construction in `construct_item_collection`.
5. Batch job relay: at job start (`backend.py`, `_start_job`), the web app snapshots a token per service account
   (with minimum remaining lifetime) and passes the mapping to the batch job
   (per-job K8s secret or Spark conf, without leaking it into logs).
   `deploy/batch_job.py` sets up the process-wide auth headers with snapshot token providers.
6. `load_stac` test against a dummy STAC API, checking the `Authorization` header (sync and batch job code paths).
7. Docs (`docs/`: configuration, deployment: how to provision the secret) and `CHANGELOG.md` entry.

### Initial implementation notes

Deviations from the design above, to keep the (hot-patch) diff contained
(updated after second review pass of PR #2116):

- All logic in a single new module `openeogeotrellis/integrations/stac_auth.py`.
- Config: generic data structure (no new classes/modules in `openeogeotrellis/config`,
  to avoid compatibility issues between configs and older images):
  `stac_api_access_tokens: List[dict]` with rules of `url_prefixes` and a fallback chain of `access_token_sources`
  (first source providing a token wins, without token: no auth).
  Only source type `oidc_client_credentials` for now (client credentials from a single env var,
  as `{client_id}:{client_secret}@{oidc_issuer}` string, parsed with `ClientCredentials.from_credentials_string`),
  but extendable with e.g. `user_access_token` (first try user token, then service account, then no auth).
  Parsed lazily by `UrlBasedAccessTokenResolver.from_config`, invalid rules/sources are logged and skipped (fail open).
- `UrlBasedAccessTokenResolver` (renamed from `BearerTokenHeaders`) only resolves the access token for a URL
  (`resolve_access_token(url)`); building the "Authorization: Bearer ..." header is done by the `requests` adapter.
- No service account `id` or client key: each access token source gets its own provider (and token cache),
  so URL prefixes using the same service account should be put in a single rule.
- `ClientCredentialsAccessTokenProvider` is a thin fail-open wrapper around
  openeo-python-driver's `ClientCredentialsAccessTokenHelper` (caching and refresh,
  with `min_remaining_lifetime` as expiration buffer), adding a cooldown (`refresh_cooldown`)
  after failures or rejections. No openeo-python-driver change needed.
  `min_remaining_lifetime` and `refresh_cooldown` are constructor defaults, not configurable through the config.
- Process-wide state encapsulated in class `StacApiAuthState` (single instance `stac_api_auth_state`).
- No `auth_headers` parameters/plumbing: `ResilientStacIO` and `LoggingStacApiIO` set
  `session.auth` (`RequestsBearerTokenAuth`) from `stac_api_auth_state`, unless the session already has auth.
  Requests that already have an `Authorization` header (e.g. `StacApiWorkspace`) are left alone.
- Batch job relay: JSON list of resolved tokens per rule (`[{"url_prefixes": [...], "access_token": ...}, ...]`)
  through Spark conf
  `spark.openeo.stac_api_access_tokens_snapshot` (base64 encoded in Python, to embed as is in both SparkApplication templates);
  `deploy/batch_job.py` always sets up `stac_api_auth_state` with static tokens (or none),
  so the batch job never attempts client credentials and does not need the `stac_api_access_tokens` config.
  No expiry tracking in the batch job: rejected tokens are dropped after the first 401/403.
- No user facing docs yet (until the design is settled).
- Step 6 (`load_stac` end-to-end test) not done yet: covered by StacIO level tests in `tests/integrations/test_stac_auth.py`.

## Impact on the user access token work (PR #2102)

- Reusable: `UrlPrefixMatcher`, `auth_headers` plumbing and requests adapter, log redaction filter, tests.
- To be replaced/dropped for the PoC: `UserAccessTokenHeaders.from_user`, the `stac_api_user_access_token_url_prefixes` config,
  plumbing `user` through call sites (step 5 of the user token plan).
  Longer term, user access token support could come back as an additional access token source in `UrlBasedAccessTokenResolver`.
- The `user_access_token` rename of the batch job token relay (step 1) is an independent cleanup:
  keep it, or split it off.

## Out of scope

- YARN deployment.
- Scala-side STAC client.
- STAC API requests from executors.
- Asset downloads.

## Open questions

- Identity provider details: does it support client credentials grant for these clients (as expected)?
  Required scope/audience (config option, not important for now)?
- Secret provisioning for the PoC: env var (like EJR/ETL credentials) or file mount?
- Token relay transport to the batch job: per-job K8s secret or Spark conf?
- Fetch tokens at batch job start for all service accounts, or only those relevant for the job?

## Future work / TODO

- Token refresh in batch jobs (option B or C) if 2 hour tokens turn out to be too short
  (long queueing, long running jobs with late STAC API requests).
- Better secret provisioning (Vault, workload identity, ...).
- Support user access tokens (other STAC APIs) alongside service account tokens.
- Remove `_RedactAuthorizationLogFilter` when fixed upstream
  ([pystac#1878](https://github.com/stac-utils/pystac/issues/1878),
  [pystac-client#965](https://github.com/stac-utils/pystac-client/issues/965)).
