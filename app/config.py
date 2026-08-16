from functools import lru_cache
from urllib.parse import quote_plus

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: str = "INFO"

    mariadb_user: str = "demo"
    mariadb_password: str = "demo"
    mariadb_database: str = "demo"
    mariadb_host: str = "mariadb"
    mariadb_port: int = 3306

    redis_host: str = "redis"
    redis_port: int = 6379
    celery_broker_db: int = 0
    celery_result_db: int = 1
    progress_db: int = 2

    celery_concurrency: int = 4
    task_soft_time_limit: int = 840
    task_time_limit: int = 900
    result_expires: int = 86400

    def _mariadb_auth(self) -> str:
        user = quote_plus(self.mariadb_user)
        password = quote_plus(self.mariadb_password)
        return f"{user}:{password}@{self.mariadb_host}:{self.mariadb_port}/{self.mariadb_database}"

    @property
    def async_db_url(self) -> str:
        return f"mariadb+aiomysql://{self._mariadb_auth()}?charset=utf8mb4"

    @property
    def sync_db_url(self) -> str:
        return f"mariadb+pymysql://{self._mariadb_auth()}?charset=utf8mb4"

    def redis_url(self, db: int) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{db}"

    @property
    def broker_url(self) -> str:
        return self.redis_url(self.celery_broker_db)

    @property
    def result_backend(self) -> str:
        return self.redis_url(self.celery_result_db)

    @property
    def progress_url(self) -> str:
        return self.redis_url(self.progress_db)


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
