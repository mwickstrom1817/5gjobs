from core import job_intake_status


TECHS = [{"id": "t1", "name": "Alice"}]
LOCATIONS = [{"id": "l1", "name": "Warehouse", "contact_name": "Customer"}]


def _managed_job():
    return {
        "id": "j1",
        "title": "New project",
        "type": "Project",
        "status": "Not Started",
        "intake_managed": True,
        "locationId": "l1",
        "techId": None,
        "date": "",
        "tasks": [],
    }


def test_legacy_jobs_are_not_intake_managed():
    job = _managed_job()
    job.pop("intake_managed")
    assert job_intake_status(job, TECHS, LOCATIONS) is None


def test_new_job_reports_missing_requirements_and_warnings():
    status = job_intake_status(_managed_job(), TECHS, LOCATIONS)
    assert not status['ready']
    assert status['missing'] == ['Technician', 'Scheduled Date', 'Checklist']
    assert 'Quote not linked' in status['warnings']
    assert 'Parts not reviewed' in status['warnings']


def test_checklist_exemption_can_satisfy_requirement():
    job = _managed_job()
    job.update({"techId": "t1", "date": "2026-12-20T09:00:00", "checklist_exempt": True})
    status = job_intake_status(job, TECHS, LOCATIONS)
    assert status['ready']
    assert status['checklist_exempt']


def test_complete_intake_has_no_missing_requirements_or_warnings():
    job = _managed_job()
    job.update({
        "techId": "t1",
        "date": "2026-12-20T09:00:00",
        "tasks": [{"completed": False}],
        "quote_document_key": "docs/quote.pdf",
        "parts_reviewed_at": "2026-12-17T12:00:00",
    })
    status = job_intake_status(job, TECHS, LOCATIONS)
    assert status['ready']
    assert status['missing'] == []
    assert status['warnings'] == []


def test_leads_are_excluded_from_intake():
    job = _managed_job()
    job['type'] = 'Leads'
    assert job_intake_status(job, TECHS, LOCATIONS) is None
