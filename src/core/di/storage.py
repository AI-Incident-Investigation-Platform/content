from collections.abc import Iterator

from dishka import Provider, Scope, provide

from src.core.config import cfg
from src.core.storage import ObjectStorage


class StorageProvider(Provider):
    @provide(scope=Scope.APP)
    def storage(self) -> Iterator[ObjectStorage]:
        storage = ObjectStorage(
            cfg.s3.endpoint_url,
            cfg.s3.access_key,
            cfg.s3.secret_key,
            cfg.s3.bucket,
            cfg.s3.public_endpoint,
        )
        try:
            yield storage
        finally:
            storage.close()
