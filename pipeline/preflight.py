"""Preflight: fail within seconds (instead of halfway through the pipeline) when the AWS endpoint
(Floci), the credentials or the bucket are not usable."""
from __future__ import annotations

import time

from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError

from pipeline import config
from pipeline.common import aws_client, ensure_bucket, log, s3_client


def caller_identity() -> dict:
    """STS GetCallerIdentity, retried while the endpoint is still starting."""
    for attempt in range(30):
        try:
            return aws_client("sts").get_caller_identity()
        except EndpointConnectionError:
            log(f"AWS endpoint not reachable yet (attempt {attempt + 1}), retrying ...")
            time.sleep(2)
        except (ClientError, BotoCoreError) as err:
            raise SystemExit(f"AWS credentials were rejected: {err}") from err
    raise SystemExit(f"Could not reach the AWS endpoint {config.AWS_ENDPOINT_URL or '(real AWS)'}")


def main() -> None:
    config.check_storage_config()
    ident = caller_identity()
    log(f"AWS services: {config.AWS_TARGET}")
    log(f"STS identity OK: account {ident['Account']}, region {config.AWS_REGION}")
    ensure_bucket(s3_client())
    log(f"bucket=s3://{config.S3_BUCKET}  load date={config.LOAD_DATE}")


if __name__ == "__main__":
    main()
