from services_pdf import generate_job_pdf


def _render_pdf_text(job, report, monkeypatch):
    import reportlab.platypus

    texts = []
    original_paragraph = reportlab.platypus.Paragraph

    def recording_paragraph(text, style, *args, **kwargs):
        texts.append(str(text))
        return original_paragraph(text, style, *args, **kwargs)

    monkeypatch.setattr(reportlab.platypus, "Paragraph", recording_paragraph)
    pdf = generate_job_pdf.__wrapped__(
        job,
        {"name": "Alice"},
        {"name": "Warehouse", "address": "123 Main St"},
        report,
    )
    assert pdf.startswith(b"%PDF")
    return "\n".join(texts)


def _job():
    return {
        "id": "j1",
        "title": "Camera install",
        "status": "In Progress",
        "type": "Service",
        "priority": "Medium",
        "date": "2026-12-17T09:00:00",
        "tasks": [{"completed": True}] + [{"completed": False}] * 3,
    }


def test_daily_report_pdf_shows_scope_percentage(monkeypatch):
    text = _render_pdf_text(_job(), {"content": "Daily notes"}, monkeypatch)
    assert "SCOPE COMPLETION" in text
    assert "25% (1/4 tasks)" in text


def test_daily_report_pdf_uses_submission_snapshot(monkeypatch):
    report = {
        "content": "Daily notes",
        "task_completed": 3,
        "task_total": 4,
        "task_percent": 75,
    }
    text = _render_pdf_text(_job(), report, monkeypatch)
    assert "75% (3/4 tasks)" in text
    assert "25% (1/4 tasks)" not in text


def test_completion_report_pdf_omits_scope_percentage(monkeypatch):
    text = _render_pdf_text(
        _job(),
        {"content": "Final notes", "completion_checklist": ["Customer signed"]},
        monkeypatch,
    )
    assert "SCOPE COMPLETION" not in text
    assert "25% (1/4 tasks)" not in text
