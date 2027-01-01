import os
from contextlib import aclosing

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url

from src.core.config import cfg
from src.core.di.database import DatabaseProvider


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-DB-002")
async def test_closed_idle_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_ping(_: object) -> bool:
        raise AssertionError("unexpected pre-ping")

    url = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not url or make_url(url).database != "content_test":
        pytest.skip("Requires isolated content_test PostgreSQL database")
    monkeypatch.setattr(type(cfg.database), "async_database_url", url)
    async with aclosing(DatabaseProvider(pool_size=cfg.database.api_pool_size).engine()) as engines:
        engine = await anext(engines)
        monkeypatch.setattr(engine.dialect, "do_ping", fail_ping)
        async with engine.connect() as first:
            idle = (await first.get_raw_connection()).driver_connection
        await idle.close()
        async with engine.connect() as second:
            replacement = (await second.get_raw_connection()).driver_connection
            assert replacement is not idle
            assert not replacement.is_closed()
            assert await second.scalar(text("SELECT 1")) == 1
        async with engine.connect() as third:
            assert (await third.get_raw_connection()).driver_connection is replacement
