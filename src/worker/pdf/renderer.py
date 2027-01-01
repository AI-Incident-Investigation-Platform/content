import asyncio
import io
from html import escape
from threading import Event

from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer


def render_pdf(title: str, body: str, max_pages: int, stop: Event | None = None) -> bytes:
    def check_cancelled(*_: object) -> None:
        if stop is not None and stop.is_set():
            raise asyncio.CancelledError

    output = io.BytesIO()
    styles = getSampleStyleSheet()
    story = [Paragraph(escape(title), styles["Title"]), Spacer(1, 12)]
    for line in body.splitlines() or [""]:
        check_cancelled()
        story.append(Paragraph(escape(line) or "&nbsp;", styles["BodyText"]))
        story.append(Spacer(1, 5))

    def page_limit(canvas, document) -> None:
        if document.page > max_pages:
            raise ValueError("PDF page limit exceeded")

    document = SimpleDocTemplate(output, pagesize=(595, 842))
    # Отмена ожидания to_thread сама по себе не прерывает вёрстку.
    document.setProgressCallBack(check_cancelled)
    document.build(story, onFirstPage=page_limit, onLaterPages=page_limit)
    return output.getvalue()
