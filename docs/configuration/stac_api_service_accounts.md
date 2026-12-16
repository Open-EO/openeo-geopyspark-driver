# STAC API service accounts

Some STAC APIs apply throttling per client
and expect requests to carry an access token (`Authorization: Bearer ...` header)
of a known (service) account.
The backend can obtain such tokens with the OIDC client credentials flow
and send them along with requests to an allow-list of STAC API URLs
(e.g. from `load_stac`).

This is not intended for access control:
the setup "fails open", meaning that requests are sent without token
when no token can be obtained or when the token gets rejected (`401`/`403` response,
followed by one retry without token).

## Configuration

Add entries to the `stac_api_service_accounts` field of the backend config:

```python
from openeogeotrellis.config import GpsBackendConfig
from openeogeotrellis.config.integrations.stac_api_service_account import StacApiServiceAccountConfig

config = GpsBackendConfig(
    ...,
    stac_api_service_accounts=[
        StacApiServiceAccountConfig(
            id="stac-example",
            url_prefixes=["https://stac.example/"],
            oidc_issuer="https://oidc.example/realms/example",
            client_id="openeo-stac-client",
            client_secret_env_var="OPENEO_STAC_EXAMPLE_CLIENT_SECRET",
        ),
    ],
)
```

- `url_prefixes`: URL prefixes (including protocol and host) of the STAC APIs that should receive the token.
  The first service account with a matching prefix is used.
- The client secret is not part of the config itself:
  provide it through an environment variable (`client_secret_env_var`)
  or a file (`client_secret_file`) in the web app (e.g. from a Kubernetes secret).
- `min_remaining_lifetime` (default 1 hour):
  cached tokens are refreshed when they would expire sooner than that
  (but not more often than at half of the token lifetime).
- `failure_backoff` (default 5 minutes):
  wait time after failing to get a token, or after a rejected token, before trying again.

## Batch jobs

The client secret is only needed in the web app and must not be provisioned in batch jobs.
When starting a (Kubernetes) batch job, the web app passes a snapshot of the current access tokens
to the batch job (Spark conf `spark.openeo.stac_api_service_account_tokens`).
The batch job uses these tokens as is, without refreshing them:
with the default settings, a token is valid for at least 1 hour after job start.
After expiry (or rejection), requests are sent without token.

Custom SparkApplication templates that don't extend the templates
provided in `openeogeotrellis/deploy` should add this Spark conf entry,
otherwise batch jobs send requests without token.
