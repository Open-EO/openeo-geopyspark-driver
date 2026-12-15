# Plan: send user access token with STAC API requests (for selected domains)

Status: draft (brainstorm phase)

Issue: [#2101](https://github.com/Open-EO/openeo-geopyspark-driver/issues/2101)

## Context

New requirement: when doing STAC API requests (e.g. in `load_stac` and STAC-based `load_collection`),
we must send the openEO user's (OIDC) access token along,
as `Authorization: Bearer <access_token>` header.

Clarifications so far:

- Only needed for a known selection of STAC API domains (allow list),
  not for arbitrary (user-provided) STAC URLs.
- Purpose is (per-user) throttling/rate limiting at the STAC API side.
  Access control is not in scope for now,
  but might become relevant at some point in the future (no concrete plans yet).

Consequences of these clarifications:

- No risk of leaking user tokens to arbitrary third-party hosts: the token is only sent to allow-listed domains.
- The process-wide STAC response cache (`_stac_response_cache` in `openeogeotrellis/integrations/stac.py`)
  can stay shared across users: no authorization semantics involved (for now).
  Cache hits even help reduce throttling pressure.
- Users without an access token (basic auth, ...) just do requests without token, like before.
- Asset downloads (GDAL/Scala reading asset hrefs) are out of scope.

## Current state

- The user's OIDC access token is available as `user.internal_auth_data["access_token"]`
  (set in openeo-python-driver `openeo_driver/users/auth.py`, `resolve_oidc_access_token`).
- Sync requests: `User` is available in `EvalEnv` (`env[EVAL_ENV_KEY.USER]`).
- Batch jobs (Kubernetes): the token from the `POST /jobs/{job_id}/results` request (job start)
  is passed as a snapshot to the batch job
  (`backend.py`, `access_token=user.internal_auth_data["access_token"]` as template variable)
  via Spark conf `spark.openeo.access_token` (`deploy/sparkapplication_template.yaml.j2`,
  `deploy/sparkapplication_podtemplate_base.yaml.j2`)
  and restored as `User` in `deploy/batch_job.py` (`_get_access_token`, `run_job(access_token=...)`).
  Precedent: Sentinel Hub `PyramidFactory.withFixedAccessToken` in `layercatalog.py`.
- STAC HTTP interaction happens through two `StacIO` implementations in `openeogeotrellis/integrations/stac.py`:
  - `ResilientStacIO` (wraps a `requests.Session`): fetching individual STAC Items/Collections/Catalogs,
    e.g. `await_stac_object` in `openeogeotrellis/stac/stac_object_fetching.py`.
  - `LoggingStacApiIO` (subclass of `pystac_client.stac_api_io.StacApiIO`): STAC API search,
    created internally in `ItemCollection.from_stac_api` (`openeogeotrellis/stac/item_collection.py`),
    independently of the `stac_io` passed to `construct_item_collection`.

## Out of scope

- YARN deployment (does not get the user access token in batch jobs anyway).
- Scala-side STAC client (`OpenSearchClient` with `catalog_type="STAC"`):
  direct STAC API interaction is (to be) done fully from the Python side.
- Job dependency polling (`PartialJobResults` in `backend.py`): not a STAC API, not allow-listed.
- Asset downloads.
- Layer catalog building (`openeogeotrellis/catalog/manage.py`) and queryables redirect: no user context.

## Implementation plan

1. **Clarify naming of the batch job token relay**: a plain "access_token" is too loose as concept
   (there are also e.g. ETL API, Terrascope/Vault, workspace and Sentinel Hub access tokens),
   so rename the keys/variables used to pass the token to the batch job to `user_access_token`:
   - Template variable in `backend.py` (`_start_job`) and both SparkApplication templates:
     `user_access_token`.
     Keep passing the old `access_token` template variable as well for now,
     as some deployments override the SparkApplication template.
   - Spark conf key in our templates: `spark.openeo.user_access_token`.
     In `deploy/batch_job.py`, read `spark.openeo.user_access_token`,
     with fallback to legacy `spark.openeo.access_token` (set by overridden templates).
   - `deploy/batch_job.py`: rename `_get_access_token` to `_get_user_access_token`
     and the `access_token` argument of `run_job` to `user_access_token`.
   - Keep the `User.internal_auth_data["access_token"]` key as is:
     that's an openeo-python-driver convention, also used elsewhere (e.g. Sentinel Hub in `layercatalog.py`).

2. **Config**: add a `GpsBackendConfig` option (`openeogeotrellis/config/config.py`)
   with the allow list of STAC API URL prefixes that should receive the user access token,
   e.g. `stac_api_user_access_token_url_prefixes: List[str]`. Default: empty (feature off).
   Each prefix must at least include protocol, host and a path of at least `/`
   (e.g. `https://stac.example.com/` or `https://stac.example.com/v1/`):
   a bare `https://stac.example.com` would also match e.g. `https://stac.example.com.evil.test/`.
   The config option itself is a plain list of strings:
   normalization and matching are encapsulated in a `UrlPrefixMatcher` (`openeogeotrellis/util/url.py`),
   which normalizes the prefixes in its constructor
   (e.g. add missing `/` path, lowercase protocol and host;
   prefixes without protocol or host are rejected with `ValueError`)
   and provides a `match(url)` method.
   Document it (`docs/configuration.md` or the `GpsBackendConfig` docstring).

3. **Auth helper**: an HTTP library agnostic `UserAccessTokenHeaders` (in `openeogeotrellis/integrations/stac.py`)
   with a `get_headers(url)` method that returns `Authorization: Bearer <token>` only when the URL matches the allow list.
   The allow list check must happen per request, not once per client:
   a StacIO/client also follows links (children, items, pagination "next" links)
   that may point to other hosts, so static client-level headers could leak the token.
   This object is what gets passed around (as `auth_headers`).
   Only the StacIO implementations hook it into their HTTP library through a thin adapter,
   e.g. a `requests.auth.AuthBase` adapter set as `session.auth`
   (covers both current StacIO implementations without overriding their request methods).
   This keeps the door open to replacing `requests` (e.g. with an async client like `httpx` or `aiohttp`):
   only a new adapter would be needed.
   (Caveat: requests drops the header on cross-host redirects, also between allow-listed hosts.)
   Plus a small factory (`from_user`) to build it from an optional `User`:
   returns `None` when there is no user, no access token, or an empty allow list.
   Note: the token is only sent on requests made through StacIO instances we construct with these headers.
   Anything going through pystac's own `DefaultStacIO` (urllib/urllib3), e.g. as fallback when following links,
   will not get the token: guarded by tests rather than by construction.

4. **Wire into the StacIO implementations**:
   - `ResilientStacIO` and `LoggingStacApiIO`: accept `auth_headers` and set `session.auth` with the `requests` adapter.
   - `ItemCollection.from_stac_api`: accept `auth_headers`
     and pass it to the `LoggingStacApiIO` it constructs.
   - `await_stac_object` / `LiveStacSourceResolver`: pass `auth_headers` to the default `ResilientStacIO`.

5. **Plumb user through call sites**:
   - `construct_item_collection` (`openeogeotrellis/stac/item_collection.py`): already receives `user`
     (from `openeogeotrellis/load_stac.py`); build auth from it
     and pass it on (as `auth_headers`) to the source resolvers and `from_stac_api`.
   - Call sites that currently don't pass `user` (take it from `env[EVAL_ENV_KEY.USER]`):
     - `openeogeotrellis/collections/sentinel3.py`
     - `openeogeotrellis/collections/s1backscatter_orfeo.py`
     - `openeogeotrellis/collections/load_sentinel5p.py`
     - `openeogeotrellis/query_stac.py`
     - `openeogeotrellis/_backend/post_dry_run.py` (`_extract_spatial_extent_from_constraint_load_stac`)
   - `load_result` with URL (`backend.py`, `pystac.Collection.from_file(..., stac_io=ResilientStacIO())`):
     probably not allow-listed, but trivial to include for consistency.

6. **Tests** (pytest, `tests/`):
   - `UserAccessTokenHeaders`: headers for allow-listed URL prefix, not for other URLs
     (including look-alike hosts like `https://stac.example.com.evil.test/`), not without user/token.
   - `UrlPrefixMatcher`: e.g. `https://stac.example.com` is normalized to `https://stac.example.com/`;
     prefixes without protocol or host are rejected.
   - StacIO implementations: `Authorization` header only on allow-listed requests.
   - `load_stac` against a dummy STAC API (see `openeogeotrellis/testing.py`)
     with allow list configured: check `Authorization` header on root/collection/search requests.

7. **Changelog** entry in `CHANGELOG.md`, linking to [#2101](https://github.com/Open-EO/openeo-geopyspark-driver/issues/2101).

## Future work / TODO

- **Expired tokens in batch jobs**: the access token captured at batch job submission
  will typically expire during (long) queueing or execution.
  Ignored for now. To investigate later: behavior of the STAC API on expired tokens
  (reject with 401 vs. fall back to anonymous throttling),
  and options like falling back to no token, refresh tokens, OIDC token exchange, ...
- **Possible future access control**: if the token is ever used for access control,
  the shared STAC response cache would need to be user-aware (e.g. per-user cache keys)
  or skipped for authenticated requests, and asset access might need the token too.
- **Upstream logging of request headers**: pystac and pystac-client log request headers
  (including `Authorization`) at DEBUG level
  ([pystac#1878](https://github.com/stac-utils/pystac/issues/1878),
  [pystac-client#965](https://github.com/stac-utils/pystac-client/issues/965)).
  Worked around with a redacting log filter in `openeogeotrellis/integrations/stac.py`:
  remove it when fixed upstream.
