import tomllib
from pathlib import Path
from typing import ClassVar
from urllib.parse import quote

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

BASE_DIR = Path(__file__).resolve().parents[3]
TOML_SETTINGS_PATH = BASE_DIR / "config.toml"

PATHS_SOURCES: list[tuple[Path, type[PydanticBaseSettingsSource]]] = [
    (TOML_SETTINGS_PATH, TomlConfigSettingsSource),
]


class Service(BaseModel):
    name: str = "content"
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    port: int = 8008
    bind_host: str = "0.0.0.0"
    allowed_origins: frozenset[str] = frozenset({"http://localhost", "https://localhost"})
    project_quota_bytes: int = 1073741824
    user_quota_bytes: int = 268435456
    shutdown_timeout: float = Field(default=5, gt=0)
    cleanup_retry_seconds: float = Field(default=3600, gt=0)
    cleanup_batch_size: int = Field(default=100, ge=1)
    pending_upload_retention_seconds: int = Field(default=86_400, ge=1)
    access_http_timeout: float = Field(default=5, gt=0)


class Database(BaseModel):
    postgres_host: str = ""
    postgres_port: int = 5432
    postgres_db: str = "content"
    postgres_username: str = ""
    postgres_password: str = ""
    api_pool_size: int = Field(default=3, ge=1)
    worker_pool_size: int = Field(default=1, ge=1)
    max_overflow: int = Field(default=0, ge=0)
    pool_timeout: float = Field(default=0.5, gt=0)

    @property
    def async_database_url(self) -> str:
        user = quote(self.postgres_username, safe="")
        password = quote(self.postgres_password, safe="")
        return f"postgresql+asyncpg://{user}:{password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"


class Cache(BaseModel):
    host: str = ""
    port: int = 6379
    password: str = ""
    db: int = 0
    key_prefix: str = "content:"

    @property
    def url(self) -> str:
        password = quote(self.password, safe="")
        return f"redis://:{password}@{self.host}:{self.port}/{self.db}"


class S3(BaseModel):
    endpoint_url: str = ""
    access_key: str = ""
    secret_key: str = ""
    bucket: str = "content"
    region: str = "us-east-1"
    public_endpoint: str | None = None
    upload_url_ttl_seconds: int = Field(default=900, ge=1, le=604800)


class Pdf(BaseModel):
    max_pages: int = Field(default=100, ge=1)
    render_timeout_seconds: float = Field(default=30, gt=0)
    queue_prefetch: int = Field(default=1, ge=1)
    queue_max_messages: int = Field(default=100, ge=1)


class Rabbitmq(BaseModel):
    url: str = ""


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    client_id: str = "content"
    client_secret: str = ""


class Projects(BaseModel):
    url: str = "http://projects.apps:8003"


class Incidents(BaseModel):
    url: str = "http://incidents.apps:8006"
    timeout: float = 30


class Tracing(BaseModel):
    otlp_endpoint: str | None = None


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        toml_file=TOML_SETTINGS_PATH,
        env_nested_delimiter="__",
    )

    service: Service = Service()
    database: Database = Database()
    cache: Cache = Cache()
    s3: S3 = S3()
    pdf: Pdf = Pdf()
    rabbitmq: Rabbitmq = Rabbitmq()
    auth: Auth = Auth()
    projects: Projects = Projects()
    incidents: Incidents = Incidents()
    tracing: Tracing = Tracing()

    def check_required(self, *, pdf: bool) -> None:
        required = {
            "database.postgres_host": self.database.postgres_host,
            "database.postgres_username": self.database.postgres_username,
            "s3.endpoint_url": self.s3.endpoint_url,
            "s3.access_key": self.s3.access_key,
            "s3.secret_key": self.s3.secret_key,
            "rabbitmq.url": self.rabbitmq.url,
        }
        if not pdf:
            required["cache.host"] = self.cache.host
        # Служебный токен запрашивается при fallback ACL и при экспорте отчёта.
        required["auth.client_secret"] = self.auth.client_secret
        missing = [name for name, value in required.items() if not value]
        if missing:
            raise RuntimeError(f"Не заданы обязательные настройки: {', '.join(missing)}")

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # переменные окружения перебивают config.toml: так хостовой запуск
        # переопределяет адреса кластера, не трогая сам файл
        active_sources = [method(settings_cls) for path, method in PATHS_SOURCES if path.exists()]
        return (EnvSettingsSource(settings_cls), *active_sources)


cfg = Config()  # type: ignore[call-arg]
