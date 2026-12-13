"""SparkSession factory and Spark helpers shared by Steps 4-7."""
from __future__ import annotations

import os
import unicodedata

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config


def _diacritic_map() -> tuple[str, str]:
    """Every Latin letter with a diacritical mark (U+00C0-U+024F) -> its plain ASCII letter.

    Built from Unicode's own decompositions (NFKD 'é' = 'e' + combining acute), plus the few letters that
    have no decomposition (Ø, Đ, Ł, Ħ, ...), so no accented letter is missed by a hand-typed list.
    """
    extra = {"Ø": "O", "ø": "o", "Đ": "D", "đ": "d", "Ł": "L", "ł": "l", "Ħ": "H", "ħ": "h", "Ŧ": "T", "ŧ": "t",
             "Ɨ": "I", "ɨ": "i", "Ƶ": "Z", "ƶ": "z", "Ð": "D", "ð": "d"}
    src, dst = [], []
    for cp in range(0x00C0, 0x0250):
        ch = chr(cp)
        base = extra.get(ch) or unicodedata.normalize("NFKD", ch)[0]
        if base != ch and base.isascii() and base.isalpha():
            src.append(ch)
            dst.append(base)
    return "".join(src), "".join(dst)


_ACCENTED, _PLAIN = _diacritic_map()
_COMBINING_MARKS = r"[̀-ͯ]"   # decomposed accents ('e' followed by U+0301) are removed outright


def build_spark(app_name: str) -> SparkSession:
    cat = f"spark.sql.catalog.{config.CATALOG}"
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")  # source timestamps are local wall-clock
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.debug.maxToStringFields", "200")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # Iceberg tables: registered in the Glue Data Catalog, data and metadata files in S3
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{cat}.warehouse", f"s3://{config.S3_BUCKET}/warehouse")
        .config(f"{cat}.client.region", config.AWS_REGION)
        # s3a:// is only used to read the raw (bronze) files; keys come from AWS_ACCESS_KEY_ID / _SECRET_
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
    )
    endpoint = config.AWS_ENDPOINT_URL
    if endpoint:  # Floci: send the Glue and S3 calls of Iceberg and s3a to the emulator
        builder = (
            builder.config(f"{cat}.glue.endpoint", endpoint)
            .config(f"{cat}.s3.endpoint", endpoint)
            .config(f"{cat}.s3.path-style-access", "true")
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower())
        )
    else:
        builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"s3.{config.AWS_REGION}.amazonaws.com")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Ranking ~600 stations with RANK() OVER (ORDER BY ...) triggers a harmless "no partition" warning.
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.spark.sql.execution.window.WindowExec", jvm.org.apache.logging.log4j.Level.ERROR)
    return spark


def tbl(db: str, name: str) -> str:
    """Fully-qualified Iceberg table name, e.g. lake.bluebikes_silver.trips"""
    return f"{config.CATALOG}.{db}.{name}"


def raw_uri(dataset: str, load_date: str, pattern: str) -> str:
    return f"s3a://{config.S3_BUCKET}/raw/{dataset}/{load_date}/{pattern}"


def create_namespace(spark: SparkSession, db: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{db}")


def write_iceberg(df: DataFrame, db: str, name: str) -> int:
    """(Re)build an Iceberg table from a DataFrame; returns the row count written.

    format-version 2 + Parquet/Snappy keep the tables readable by Amazon Athena.
    CREATE OR REPLACE makes every run a full, idempotent refresh.
    """
    (
        df.writeTo(tbl(db, name))
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.parquet.compression-codec", "snappy")
        .createOrReplace()
    )
    return df.sparkSession.table(tbl(db, name)).count()


# ------------------------------------------------------------------------------ normalization
def normalize_key(col) -> Column:
    """Canonical join key: strip diacritical marks, remove all whitespace, upper-case; '' -> NULL.

    Keys are always handled as strings (never inferred as numbers), so leading zeros such as
    the ones in NOAA station id USW00014739 are preserved.
    """
    c = F.col(col) if isinstance(col, str) else col
    plain = F.regexp_replace(F.translate(c, _ACCENTED, _PLAIN), _COMBINING_MARKS, "")
    key = F.upper(F.regexp_replace(plain, r"\s+", ""))
    return F.when(key == "", F.lit(None)).otherwise(key)


def clean_text(col) -> Column:
    """Free text: collapse runs of whitespace, trim, '' -> NULL (case and accents kept)."""
    c = F.col(col) if isinstance(col, str) else col
    txt = F.trim(F.regexp_replace(c, r"\s+", " "))
    return F.when(txt == "", F.lit(None)).otherwise(txt)
