import streamlit as st

import persistence_pg as pg
from services_email import build_fresh_ops_summary_email


def test_ops_summary_uses_fresh_database_snapshot(monkeypatch):
    fresh_state = {
        "jobs": [{"id": "fresh", "title": "Fresh job", "status": "In Progress",
                  "priority": "High", "locationId": "l1", "techId": "t1",
                  "tasks": [{"completed": True}, {"completed": False}]}],
        "techs": [{"id": "t1", "name": "Alice", "email": "alice@example.com"}],
        "locations": [{"id": "l1", "name": "Warehouse"}],
        "adminEmails": [],
    }
    monkeypatch.setattr(pg, "load_state", lambda: (fresh_state, 42))
    st.session_state.jobs = [{"id": "stale", "title": "Stale job", "status": "In Progress"}]
    st.session_state.techs = []
    st.session_state.locations = []

    subject, plain, html, version, state = build_fresh_ops_summary_email("2026-12-04")

    assert version == 42
    assert state is fresh_state
    assert "Fresh job" in plain
    assert "Fresh job" in html
    assert "Stale job" not in plain
    assert "Stale job" not in html
    assert "Tasks 1/2 (50%)" in plain
    assert "1/2 tasks · 50%" in html
