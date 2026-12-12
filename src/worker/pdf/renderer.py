import io
from html import escape

from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer


def render_pdf(title: str, body: str, max_pages: int) -> bytes:
    output = io.BytesIO()
    styles = getSampleStyleSheet()
    story = [Paragraph(escape(title), styles["Title"]), Spacer(1, 12)]
    for line in body.splitlines() or [""]:
        story.append(Paragraph(escape(line) or "&nbsp;", styles["BodyText"]))
        story.append(Spacer(1, 5))

    def page_limit(canvas, document) -> None:
        if document.page > max_pages:
            raise ValueError("PDF page limit exceeded")

    SimpleDocTemplate(output, pagesize=(595, 842)).build(
        story, onFirstPage=page_limit, onLaterPages=page_limit
    )
    return output.getvalue()
