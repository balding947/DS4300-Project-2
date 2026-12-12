"""Preflight: fail within seconds (instead of halfway through the pipeline) when the storage
configuration or the AWS credentials are not usable."""
from __future__ import annotations

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from pipeline import config
from pipeline.common import ensure_bucket, log, s3_client


def main() -> None:
    config.check_storage_config()
    if config.IS_AWS:
        try:
            ident = boto3.client("sts", region_name=config.AWS_REGION).get_caller_identity()
        except (ClientError, BotoCoreError) as err:
            raise SystemExit(
                f"AWS credentials were rejected: {err}\n"
                "Check AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (and AWS_SESSION_TOKEN for temporary "
                "Learner Lab credentials, which expire after a few hours) in .env."
            ) from err
        log(f"AWS identity OK: account {ident['Account']}, region {config.AWS_REGION}")
    ensure_bucket(s3_client())
    log(f"mode={config.MODE}  bucket=s3://{config.S3_BUCKET}  load date={config.LOAD_DATE}")


if __name__ == "__main__":
    main()
