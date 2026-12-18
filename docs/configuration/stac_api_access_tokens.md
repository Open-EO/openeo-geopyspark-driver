# STAC API access tokens

Some STAC APIs apply throttling per client
and expect requests to carry an access token (`Authorization: Bearer ...` header)
of a known (service) account.
The backend can obtain such tokens with the OIDC client credentials flow
and send them along with requests (e.g. from `load_stac`) to an allow-list of STAC API URLs.

This is not intended for access control:
the setup "fails open", meaning that requests are sent without token
when no token can be obtained or when the token gets rejected
(`401`/`403` response, followed by one retry without token).
Without configured rules, the feature is fully disabled.

## Configuration

Add rules to the `stac_api_access_tokens` field of the backend config:

```python
config = GpsBackendConfig(
    ...,
    stac_api_access_tokens=[
        {
            "url_prefixes": ["https://stac.example/"],
            "access_token_sources": [
                {
                    "type": "oidc_client_credentials",
                    "client_credentials_env_var": "OPENEO_STAC_EXAMPLE_CLIENT_CREDENTIALS",
                },
            ],
        },
    ],
)
```

- `url_prefixes`: URL prefixes (including protocol and host) that should get a token.
  The first rule with a matching prefix applies.
  Put all URL prefixes using the same service account in a single rule (one token cache per source).
- `access_token_sources`: tried in order, the first one providing a token wins.
  An empty list effectively opts out the matching URLs.
- The env var (e.g. populated from a Kubernetes secret in the web app)
  contains a client credentials string of the form `{client_id}:{client_secret}@{oidc_issuer}`
  (see `openeo_driver.util.auth.ClientCredentials.from_credentials_string`).
- Invalid rules or sources are logged and skipped.

Tokens are cached and refreshed when they have less than 1 hour of remaining lifetime.

After failing to get a token, or after a rejected token, there is a cooldown of 5 minutes:
during that time, requests are sent without token and no new token is requested.
This is a conservative choice: if the problem is systematic
(e.g. OIDC provider down, invalid credentials, STAC API rejecting the service account),
it avoids hammering the OIDC provider and the STAC API
with a token request (and a rejected request plus retry) for each STAC request.
The cost is just a temporary loss of throttling priority.
A one-off rejection (e.g. key rotation at the STAC API side) also triggers the full cooldown
(possible future improvement: allow one immediate refresh first).

## Batch jobs

The client credentials are only handled in the web app and should not be provisioned in batch jobs.
When starting a (Kubernetes) batch job, the web app passes a snapshot of the current access tokens
through Spark conf `spark.openeo.stac_api_access_tokens_snapshot`.
The batch job uses these tokens as is, without ability to refresh them,
so a token is only guaranteed to be valid for 1 hour after job start.
After expiry (or rejection), requests are sent without token.

Custom SparkApplication templates that don't extend the ones in `openeogeotrellis/deploy`
should add this Spark conf entry, otherwise batch jobs send requests without token.
