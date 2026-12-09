class ProxyException(RuntimeError):
    pass


class S3ProxyDisabled(ProxyException):
    pass


class S3ProxyUnsupportedBucketType(ProxyException):
    pass


class S3ProxyClientUnavailable(ProxyException):
    """No S3 client could be built through the S3 proxy for a bucket (see developer logs for the reason)."""

    pass


class DriverCannotIssueTokens(ProxyException):
    pass


class CredentialsException(ProxyException):
    pass
