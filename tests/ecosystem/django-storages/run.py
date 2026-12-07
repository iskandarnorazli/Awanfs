"""django-storages S3Storage roundtrip harness (#731)."""

import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "django-storages"
FLAGS = [
    "endpoint_url",
    "addressing_style='path'",
    "signature_version='s3v4'",
    "use_ssl=False",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        import django
        import storages

        return f"Django/{django.__version__}, django-storages/{storages.__version__}"

    def run_test() -> None:
        import django
        from django.conf import settings
        from django.core.files.base import ContentFile
        from django.core.files.storage import default_storage
        from storages.backends.s3 import S3Storage

        common.ensure_bucket(cfg)
        if not settings.configured:
            settings.configure(
                SECRET_KEY="awanfs-ecosystem-test-secret",
                STORAGES={
                    "default": {
                        "BACKEND": "storages.backends.s3.S3Storage",
                        "OPTIONS": {
                            "access_key": cfg["access_key"],
                            "secret_key": cfg["secret_key"],
                            "bucket_name": cfg["bucket"],
                            "region_name": cfg["region"],
                            "endpoint_url": cfg["endpoint"],
                            "addressing_style": "path",
                            "signature_version": "s3v4",
                            "use_ssl": False,
                            "verify": False,
                        },
                    }
                },
            )
            django.setup()

        storage = default_storage
        if not isinstance(storage, S3Storage):
            raise RuntimeError(f"expected S3Storage, got {type(storage)!r}")
        payload = b"hello-from-django-storages-on-awanfs"
        saved = storage.save("django/hello.txt", ContentFile(payload))
        if not storage.exists(saved):
            raise RuntimeError(f"S3Storage.exists({saved!r}) returned False")
        with storage.open(saved, "rb") as fh:
            got = fh.read()
        if got != payload:
            raise RuntimeError(f"S3Storage.open content mismatch: {got!r}")
        url = storage.url(saved)
        with urllib.request.urlopen(url, timeout=30) as resp:
            if resp.status != 200 or resp.read() != payload:
                raise RuntimeError(f"S3Storage.url GET failed: status={resp.status}")
        storage.delete(saved)
        if storage.exists(saved):
            raise RuntimeError(f"S3Storage.exists({saved!r}) still True after delete")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())
