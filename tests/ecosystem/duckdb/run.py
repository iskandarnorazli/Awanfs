"""DuckDB httpfs Parquet roundtrip harness (#731)."""

import sys
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "duckdb"
FLAGS = [
    "INSTALL httpfs; LOAD httpfs",
    "CREATE SECRET (TYPE s3, ENDPOINT host:port without scheme, URL_STYLE 'path', USE_SSL false)",
]


def main() -> int:
    cfg = common.env_config()
    endpoint_host = urlparse(cfg["endpoint"]).netloc

    def version_fn() -> str:
        import duckdb

        return f"duckdb/{duckdb.__version__}"

    def run_test() -> None:
        import duckdb

        common.ensure_bucket(cfg)
        con = duckdb.connect(":memory:")
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"""
            CREATE SECRET awanfs_s3 (
                TYPE s3,
                KEY_ID '{cfg["access_key"]}',
                SECRET '{cfg["secret_key"]}',
                REGION '{cfg["region"]}',
                ENDPOINT '{endpoint_host}',
                URL_STYLE 'path',
                USE_SSL false
            );
            """
        )
        uri = f"s3://{cfg['bucket']}/duckdb/roundtrip.parquet"
        con.execute(
            f"COPY (SELECT i AS id, 'row-' || i AS label FROM range(1000) t(i)) TO '{uri}' (FORMAT PARQUET);"
        )
        row = con.execute(
            f"SELECT count(*), sum(id), min(label), max(id) FROM read_parquet('{uri}');"
        ).fetchone()
        if row != (1000, 499500, "row-0", 999):
            raise RuntimeError(f"DuckDB read_parquet mismatch: {row!r}")
        filtered = con.execute(
            f"SELECT count(*) FROM read_parquet('{uri}') WHERE id >= 900;"
        ).fetchone()
        if filtered != (100,):
            raise RuntimeError(f"DuckDB filtered read_parquet mismatch: {filtered!r}")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())
