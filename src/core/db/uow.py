from aiip_kit.catalog_guards import CatalogGuards
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.inbox import InboxGuard
from aiip_kit.outbox.writer import OutboxWriter
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import catalog_guards, inbox, outbox
from src.core.db.repositories.attachment import AttachmentRepository
from src.core.db.repositories.document import DocumentRepository
from src.core.db.repositories.export import ExportRepository
from src.core.db.repositories.file import FileRepository
from src.core.db.repositories.project_cleanup import ProjectCleanupRepository
from src.core.db.repositories.quota import QuotaRepository


class UnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.attachments = AttachmentRepository(session)
        self.catalog_guards = CatalogGuards(session, catalog_guards)
        self.documents = DocumentRepository(session)
        self.exports = ExportRepository(session)
        self.files = FileRepository(session)
        self.projects = ProjectCleanupRepository(session)
        self.quotas = QuotaRepository(session)
        self._inbox = InboxGuard(inbox)
        self._outbox = OutboxWriter(outbox)

    async def flush(self) -> None:
        await self._session.flush()

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()

    async def accept_message(self, handler: str, message: MessageV1) -> bool:
        return await self._inbox.accept(self._session, handler, message)

    async def enqueue(self, message: MessageV1, destination: Destination) -> None:
        await self._outbox.add(self._session, message, destination)
