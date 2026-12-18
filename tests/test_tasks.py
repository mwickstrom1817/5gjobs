from core import (
    can_check_job_tasks, checklist_operations, filter_jobs_by_tech,
    job_task_progress, record_task_event,
)


def test_task_progress_is_equal_weighted():
    job = {"tasks": [{"completed": True}] * 3 + [{"completed": False}] * 5}
    assert job_task_progress(job) == (3, 8, 38)


def test_task_progress_without_checklist_is_not_zero_percent():
    assert job_task_progress({}) == (0, 0, None)
    assert job_task_progress({"tasks": []}) == (0, 0, None)


def test_board_tech_filter_supports_all_unassigned_and_specific_tech():
    jobs = [
        {"id": "j1", "techId": "t1"},
        {"id": "j2", "techId": "t2"},
        {"id": "j3", "techId": None},
    ]
    assert len(filter_jobs_by_tech(jobs, "all")) == 3
    assert [j["id"] for j in filter_jobs_by_tech(jobs, "t1")] == ["j1"]
    assert [j["id"] for j in filter_jobs_by_tech(jobs, "unassigned")] == ["j3"]


def test_task_checkoff_permissions():
    techs = [
        {"id": "t1", "email": "Alice@Example.com"},
        {"id": "t2", "email": "bob@example.com"},
    ]
    job = {"techId": "t1"}
    assert can_check_job_tasks(job, "alice@example.com", techs)
    assert not can_check_job_tasks(job, "bob@example.com", techs)
    assert can_check_job_tasks(job, "manager@example.com", techs, is_admin=True)
    assert not can_check_job_tasks({"techId": None}, "alice@example.com", techs)


def test_checklist_operations_queues_and_coverage():
    jobs = [
        {"id": "needed", "status": "In Progress", "tasks": [], "intake_managed": True},
        {"id": "ready", "status": "In Progress", "tasks": [{"completed": True}], "intake_managed": True},
        {"id": "partial", "status": "In Progress", "tasks": [{"completed": True}, {"completed": False}], "intake_managed": True},
        {"id": "legacy", "status": "In Progress", "tasks": []},
        {"id": "closed-open", "status": "Completed", "tasks": [{"completed": False}]},
    ]
    ops = checklist_operations(jobs)
    assert ops['coverage'] == 67
    assert [j['id'] for j in ops['needing']] == ['needed']
    assert [j['id'] for j in ops['ready']] == ['ready']
    assert [j['id'] for j in ops['incomplete_completed']] == ['closed-open']


def test_record_task_event_adds_audit_details():
    job = {}
    task = {"id": "task1", "title": "Install NVR"}
    event = record_task_event(job, 'updated', 'manager@example.com', task, 'Renamed')
    assert job['task_history'][-1] == event
    assert event['actor'] == 'manager@example.com'
    assert event['action'] == 'updated'
    assert event['task_title'] == 'Install NVR'
    assert event['details'] == 'Renamed'
