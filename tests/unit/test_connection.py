import asyncio
import ssl
from contextlib import aclosing
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from aiip_kit.errors import DependencyUnavailableError

from src.core.config import cfg
from src.core.di.database import DatabaseProvider
from src.worker.cleanup import consumer
from src.worker.pdf.consumer import pdf_queue_spec


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-DB-001")
async def test_postgres_connection_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = AsyncMock(side_effect=[ConnectionRefusedError(), ConnectionResetError()])
    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setattr(cfg.database, "postgres_host", "127.0.0.1")
    async with aclosing(DatabaseProvider(1).engine()) as engines:
        engine = await anext(engines)
        with pytest.raises(DependencyUnavailableError) as failure:
            await engine.connect()
        assert isinstance(failure.value.__cause__, ConnectionRefusedError)
        with pytest.raises(ConnectionResetError):
            await engine.connect()
        assert connect.await_count == 2

        async def open_socket(*, loop, **kwargs):
            return await loop.create_connection()

        refused = ExceptionGroup("tcp", [ConnectionRefusedError(), ConnectionRefusedError()])
        mixed = ExceptionGroup("tcp", [ConnectionRefusedError(), PermissionError()])
        errors = [mixed, OSError(), FileNotFoundError(), ssl.SSLCertVerificationError()]
        tcp = AsyncMock(side_effect=[refused, *errors])
        monkeypatch.setattr(asyncio.get_running_loop(), "create_connection", tcp)
        monkeypatch.setattr(asyncpg, "connect", open_socket)
        with pytest.raises(DependencyUnavailableError) as multi:
            await engine.connect()
        tcp.assert_awaited_once_with(all_errors=True)
        assert isinstance(multi.value.__cause__, ConnectionRefusedError)
        assert multi.value.__cause__.__cause__ is refused
        for error in errors:
            with pytest.raises(type(error)) as original:
                await engine.connect()
            assert original.value is error

    consuming = MagicMock()
    monkeypatch.setattr(consumer, "consuming", consuming)
    consumer.cleanup_consumer(MagicMock(), MagicMock())
    for spec in (consuming.call_args.args[1], pdf_queue_spec()):
        assert isinstance(failure.value, spec.transient)
        assert not isinstance(ConnectionRefusedError(), spec.transient)
        assert not isinstance(DependencyUnavailableError("projects"), spec.transient)
