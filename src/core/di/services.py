from dishka import Provider, Scope, provide

from src.api.documents.service import DocumentsService
from src.api.exports.service import ExportsService
from src.api.files.service import FilesService
from src.worker.cleanup.service import CleanupService
from src.worker.pdf.service import PdfService


class ApiProvider(Provider):
    scope = Scope.REQUEST
    documents = provide(DocumentsService)
    files = provide(FilesService)
    exports = provide(ExportsService)
    cleanup = provide(CleanupService)


class PdfProvider(Provider):
    pdf = provide(PdfService, scope=Scope.REQUEST)
