import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from aiip_kit.messaging.message import MessageV1

from src.core.config import cfg
from src.core.messaging.consumer import consuming
from src.worker.pdf.consumer import pdf_queue_spec


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-016")
@pytest.mark.parametrize("timeout", [False, True])
async def test_shutdown_drains_or_leaves_unacked(
    timeout: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    channel = AsyncMock()
    queue = AsyncMock()
    channel.declare_queue.return_value = queue
    queue.consume.return_value = "tag"
    started, finish = asyncio.Event(), asyncio.Event()
    incoming = Mock(headers={}, ack=AsyncMock())
    incoming.body = MessageV1.command("pdf.render", "content", {}).model_dump_json().encode()

    async def handle(message: MessageV1, attempt: int) -> None:
        started.set()
        await finish.wait()

    if timeout:
        monkeypatch.setattr(cfg.service, "shutdown_timeout", 0.02)
    else:
        queue.cancel.side_effect = lambda tag: finish.set()
    async with consuming(channel, pdf_queue_spec(), handle):
        deliver = queue.consume.await_args.args[0]
        delivery = asyncio.create_task(deliver(incoming))
        await asyncio.wait_for(started.wait(), 1)
    queue.cancel.assert_awaited_once_with("tag")
    if timeout:
        with pytest.raises(asyncio.CancelledError):
            await delivery
        incoming.ack.assert_not_awaited()
    else:
        await delivery
        incoming.ack.assert_awaited_once()
