"""Per-slot pending-cleanup lookup, consistent inventory reads, legacy upgrades."""

from __future__ import annotations

import json
import sqlite3

import pytest
from fastapi.testclient import TestClient

from app import clock, db
from app.analysis import load_snapshot, pending_cleanup_map
from app.config import Settings
from app.main import app
from tests.conftest import confirm, make_preview

PENDING = ("preview", "applying", "failed", "rejected", "expired")


def _settings(path) -> Settings:
    return Settings(
        database_path=path,
        preview_ttl_seconds=900,
        seed_demo=True,
        demo_enabled=True,
        busy_timeout_ms=5000,
    )


def _insert_preview(
    conn: sqlite3.Connection,
    preview_id: str,
    status: str,
    created_at: int,
    slot_names: list[str],
    *,
    plan_json: str | None = None,
    result: dict | None = None,
    reject_reason: str | None = None,
    index: bool = True,
) -> None:
    conn.execute(
        """
        INSERT INTO previews
            (id, status, created_at, expires_at, revision_at_preview, fingerprint,
             request_json, snapshot_json, plan_json, result_json, reject_reason)
        VALUES (?, ?, ?, ?, 1, 'f' * 64, '{}', '{}', ?, ?, ?)
        """,
        (
            preview_id,
            status,
            created_at,
            created_at + 900,
            plan_json if plan_json is not None else json.dumps({"slot_names": slot_names}),
            json.dumps(result, ensure_ascii=False) if result is not None else None,
            reject_reason,
        ),
    )
    if status in PENDING and index:
        db.index_preview_slots(conn, preview_id, slot_names, created_at)


# ---------------------------------------------------------------------------
# Per-slot lookup semantics
# ---------------------------------------------------------------------------


def test_latest_applicable_preview_wins_per_slot(tmp_path):
    conn = db.connect(_settings(tmp_path / "p.db"))
    try:
        db.initialize(conn)
        with db.transaction(conn):
            _insert_preview(conn, "p_old_failed", "failed", 100, ["s_a", "s_b"], result={"error": "old"})
            _insert_preview(conn, "p_new_rejected", "rejected", 200, ["s_a"], reject_reason="drift")
            # Completed previews never surface as pending.
            _insert_preview(conn, "p_done", "completed", 300, ["s_a", "s_b"])

        pending = pending_cleanup_map(conn)
        assert pending["s_a"]["preview_id"] == "p_new_rejected"
        assert pending["s_a"]["status"] == "rejected"
        assert pending["s_a"]["reason"] == "drift"
        assert pending["s_b"]["preview_id"] == "p_old_failed"
        assert pending["s_b"]["error"] == "old"

        # A targeted lookup reads only the requested slots.
        assert set(pending_cleanup_map(conn, ["s_b"])) == {"s_b"}
        assert pending_cleanup_map(conn, []) == {}
    finally:
        conn.close()


def test_pending_lookup_does_not_decode_historical_plans(tmp_path):
    """Only the matched preview row is read; stale plan JSON is never parsed."""
    conn = db.connect(_settings(tmp_path / "p.db"))
    try:
        db.initialize(conn)
        db.ensure_cluster(conn)
        with db.transaction(conn):
            _insert_preview(conn, "p_bad", "failed", 100, ["s_a"], plan_json="{not valid json")
            _insert_preview(conn, "p_new", "preview", 200, ["s_a"])  # newest applicable, valid
            for index in range(50):
                _insert_preview(
                    conn,
                    f"p_hist_{index:02d}",
                    "failed",
                    10 + index,
                    ["s_other"],
                    plan_json="{also broken",
                )

        pending = pending_cleanup_map(conn, ["s_a"])
        assert pending["s_a"]["preview_id"] == "p_new"
    finally:
        conn.close()


def test_reentered_slot_falls_back_to_newest_older_applicable(tmp_path):
    conn = db.connect(_settings(tmp_path / "p.db"))
    try:
        db.initialize(conn)
        db.ensure_cluster(conn)
        with db.transaction(conn):
            _insert_preview(conn, "p_older_failed", "failed", 100, ["slot_x"], result={"error": "boom"})
            _insert_preview(conn, "p_newer_expired", "expired", 200, ["slot_x"], reject_reason="expired")
        # A matching older preview exists, so a re-entered slot surfaces it.
        assert pending_cleanup_map(conn, ["slot_x"])["slot_x"]["preview_id"] == "p_newer_expired"

        with db.transaction(conn):
            db.unindex_preview(conn, "p_newer_expired")
        assert pending_cleanup_map(conn, ["slot_x"])["slot_x"]["preview_id"] == "p_older_failed"
    finally:
        conn.close()


def test_index_is_maintained_in_same_transaction(demo):
    preview = make_preview(demo, ["slot_old_metrics"])
    inventory = demo.get("/api/inventory").json()
    slot = next(s for s in inventory["slots"] if s["name"] == "slot_old_metrics")
    assert slot["pending_cleanup"]["preview_id"] == preview["id"]
    assert slot["pending_cleanup"]["status"] == "preview"

    assert confirm(demo, preview).json()["preview"]["status"] == "completed"
    inventory = demo.get("/api/inventory").json()
    assert "slot_old_metrics" not in [s["name"] for s in inventory["slots"]]
    assert "slot_old_metrics" not in inventory["slots"]  # no orphan pending for missing slot


# ---------------------------------------------------------------------------
# Re-entering a cleaned slot shows the newest applicable old preview
# ---------------------------------------------------------------------------


def test_reentered_slot_shows_latest_old_applicable_preview(demo):
    # Old attempt fails and stays on record.
    demo.post("/api/demo/cleanup-failure?slot_names=slot_legacy")
    failed = make_preview(demo, ["slot_legacy"])
    assert confirm(demo, failed).json()["status"] == "failed"

    # A later attempt succeeds: slot deleted and its preview is no longer pending.
    demo.delete("/api/demo/cleanup-failure")
    completed = make_preview(demo, ["slot_legacy"])
    assert confirm(demo, completed).json()["preview"]["status"] == "completed"
    assert "slot_legacy" not in [s["name"] for s in demo.get("/api/inventory").json()["slots"]]

    # Operator re-enters a slot under the same name.
    created = demo.post(
        "/api/slots",
        json={
            "name": "slot_legacy",
            "slot_type": "logical",
            "restart_lsn": "0/1800000",
            "confirmed_flush_lsn": "0/1F00000",
            "disabled": True,
        },
    )
    assert created.status_code == 201

    inventory = demo.get("/api/inventory").json()
    legacy = next(s for s in inventory["slots"] if s["name"] == "slot_legacy")
    assert legacy["pending_cleanup"]["preview_id"] == failed["id"]
    assert legacy["pending_cleanup"]["status"] == "failed"


# ---------------------------------------------------------------------------
# Inventory reads one committed state across transitions
# ---------------------------------------------------------------------------


def _assert_inventory_matches_previews(client) -> dict:
    inventory = client.get("/api/inventory").json()
    for slot in inventory["slots"]:
        pending = slot["pending_cleanup"]
        if pending is None:
            continue
        assert pending["status"] in PENDING
        stored = client.get(f"/api/previews/{pending['preview_id']}")
        assert stored.status_code == 200
        assert stored.json()["status"] == pending["status"]
    return inventory


def test_inventory_consistent_through_failure_and_recovery(demo):
    failing = make_preview(demo, ["slot_old_metrics", "slot_legacy"])
    demo.post("/api/demo/cleanup-failure?slot_names=slot_old_metrics")
    failed = confirm(demo, failing).json()
    assert failed["status"] == "failed"

    inventory = _assert_inventory_matches_previews(demo)
    for name in ("slot_old_metrics", "slot_legacy"):
        slot = next(s for s in inventory["slots"] if s["name"] == name)
        assert slot["pending_cleanup"]["preview_id"] == failing["id"]
        assert slot["pending_cleanup"]["status"] == "failed"

    demo.delete("/api/demo/cleanup-failure")
    demo.clock[0] += 1  # distinct created_at so "newest" is unambiguous
    interrupted = make_preview(demo, ["slot_old_metrics", "slot_legacy"])
    demo.post("/api/demo/crash-before-commit")
    body = confirm(demo, interrupted).json()
    assert body["status"] == "interrupted"

    inventory = _assert_inventory_matches_previews(demo)
    for name in ("slot_old_metrics", "slot_legacy"):
        slot = next(s for s in inventory["slots"] if s["name"] == name)
        assert slot["pending_cleanup"]["preview_id"] == interrupted["id"]
        assert slot["pending_cleanup"]["status"] == "applying"

    recovered = demo.post("/api/demo/recover").json()
    assert recovered["interrupted"] == 1
    inventory = _assert_inventory_matches_previews(demo)
    for name in ("slot_old_metrics", "slot_legacy"):
        slot = next(s for s in inventory["slots"] if s["name"] == name)
        assert slot["pending_cleanup"]["status"] == "failed"
    # No slot vanished during any transition.
    assert {"slot_old_metrics", "slot_legacy"} <= {s["name"] for s in inventory["slots"]}


def test_read_snapshot_does_not_see_concurrent_commit(tmp_path):
    """Inventory's read transaction pins one committed state."""
    settings = _settings(tmp_path / "p.db")
    reader = db.connect(settings)
    writer = db.connect(settings)
    try:
        db.initialize(reader)
        db.ensure_cluster(reader)
        db.seed(reader, reset=True)

        with db.read_snapshot(reader):
            before = load_snapshot(reader)["revision"]
            with db.transaction(writer):
                db.bump_revision(writer)
                writer.execute("UPDATE subscriptions SET slot_name = NULL WHERE slot_name = 'slot_legacy'")
                writer.execute("DELETE FROM slots WHERE name = 'slot_legacy'")
            # Same snapshot: the delete is invisible here.
            pinned = load_snapshot(reader)
            assert pinned["revision"] == before
            assert "slot_legacy" in {s["name"] for s in pinned["slots"]}
        # A fresh read sees the committed state.
        fresh = load_snapshot(reader)
        assert fresh["revision"] == before + 1
        assert "slot_legacy" not in {s["name"] for s in fresh["slots"]}
    finally:
        reader.close()
        writer.close()


def test_inventory_view_uses_one_snapshot(tmp_path, monkeypatch):
    """A commit between the slot read and the pending read is invisible."""
    path = tmp_path / "snap.db"
    settings = _settings(path)
    conn = db.connect(settings)
    try:
        db.initialize(conn)
        db.ensure_cluster(conn)
        db.seed(conn, reset=True)
        with db.transaction(conn):
            _insert_preview(conn, "pending_now", "preview", 100, ["slot_legacy"])
    finally:
        conn.close()

    other = db.connect(settings)
    try:
        with db.read_snapshot(other):
            snapshot = load_snapshot(other)
            # A writer commits a cleanup between the two reads.  Because the
            # reaction runs inside the same snapshot, both the slot list and
            # the pending entries still describe the pre-commit state.
            writer = db.connect(settings)
            try:
                with db.transaction(writer):
                    writer.execute(
                        "UPDATE subscriptions SET slot_name = NULL WHERE slot_name = 'slot_legacy'"
                    )
                    writer.execute("DELETE FROM slots WHERE name = 'slot_legacy'")
                    writer.execute("UPDATE previews SET status = 'completed' WHERE id = 'pending_now'")
                    db.unindex_preview(writer, "pending_now")
            finally:
                writer.close()

            pending = pending_cleanup_map(other, [s["name"] for s in snapshot["slots"]])
            from app.analysis import build_inventory_view

            view = build_inventory_view(snapshot, pending)
            legacy = next(s for s in view["slots"] if s["name"] == "slot_legacy")
            assert legacy["pending_cleanup"]["preview_id"] == "pending_now"

        # Next read sees the committed state: slot gone, nothing pending.
        fresh = load_snapshot(other)
        assert "slot_legacy" not in {s["name"] for s in fresh["slots"]}
        assert "slot_legacy" not in pending_cleanup_map(other, ["slot_legacy"])
    finally:
        other.close()


# ---------------------------------------------------------------------------
# Demo reset
# ---------------------------------------------------------------------------


def test_reset_shows_only_post_reset_records(demo):
    make_preview(demo, ["slot_old_metrics"])
    make_preview(demo, ["slot_legacy"])
    assert demo.get("/api/previews").json()

    assert demo.post("/api/demo/reset").status_code == 200

    inventory = demo.get("/api/inventory").json()
    assert inventory["summary"]["slot_count"] == 5
    assert all(slot["pending_cleanup"] is None for slot in inventory["slots"])
    assert demo.get("/api/previews").json() == []

    fresh = make_preview(demo, ["slot_old_metrics"])
    inventory = demo.get("/api/inventory").json()
    pending = {
        s["name"]: s["pending_cleanup"]["preview_id"]
        for s in inventory["slots"]
        if s["pending_cleanup"]
    }
    assert pending == {"slot_old_metrics": fresh["id"]}


# ---------------------------------------------------------------------------
# Legacy SQLite database upgrade
# ---------------------------------------------------------------------------


def _make_v1_database(path, *, extra_plans: dict[str, list[str]] | None = None) -> None:
    """Build a seeded database shaped like v1 (no preview_slots/schema_meta)."""
    conn = db.connect(_settings(path))
    try:
        db.initialize(conn)
        db.seed(conn, reset=True)
        conn.execute("DROP TABLE preview_slots")
        conn.execute("DELETE FROM schema_meta")
        with db.transaction(conn):
            _insert_preview(
                conn, "legacy_failed", "failed", 100, ["slot_legacy"], result={"error": "旧失败"}, index=False
            )
            _insert_preview(
                conn, "legacy_newer", "rejected", 200, ["slot_legacy"], reject_reason="旧漂移", index=False
            )
            _insert_preview(conn, "legacy_done", "completed", 300, ["slot_legacy"], index=False)
            for preview_id, names in (extra_plans or {}).items():
                _insert_preview(
                    conn,
                    preview_id,
                    "failed",
                    400,
                    names,
                    plan_json=json.dumps({"slot_names": names}),
                    index=False,
                )
    finally:
        conn.close()


def test_legacy_upgrade_first_inventory_read_shows_old_records(tmp_path, monkeypatch):
    path = tmp_path / "legacy.db"
    _make_v1_database(path)

    # The very first initialize on a v1 file is the upgrade, as at startup.
    conn = db.connect(_settings(path))
    try:
        db.initialize(conn)
        pending = pending_cleanup_map(conn, ["slot_legacy"])
        assert pending["slot_legacy"]["preview_id"] == "legacy_newer"
        assert pending["slot_legacy"]["reason"] == "旧漂移"
    finally:
        conn.close()

    monkeypatch.setenv("DATABASE_PATH", str(path))
    monkeypatch.setenv("SEED_DEMO", "true")
    monkeypatch.setenv("ENABLE_DEMO", "true")
    monkeypatch.setattr(clock, "now", lambda: 1_800_000_000)
    with TestClient(app) as client:
        inventory = client.get("/api/inventory").json()
    legacy = next(s for s in inventory["slots"] if s["name"] == "slot_legacy")
    assert legacy["pending_cleanup"] == {
        "preview_id": "legacy_newer",
        "status": "rejected",
        "created_at": 200,
        "expires_at": 1100,
        "reason": "旧漂移",
    }


def test_interrupted_upgrade_rolls_back_and_can_be_retried(tmp_path, monkeypatch):
    path = tmp_path / "legacy.db"
    _make_v1_database(path)

    conn = db.connect(_settings(path))
    try:
        # Simulate a process killed after the index table was created and a
        # partial row was written, but before the version marker committed.
        conn.executescript(
            """
            CREATE TABLE preview_slots (
                preview_id TEXT NOT NULL REFERENCES previews(id) ON DELETE CASCADE,
                slot_name TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (preview_id, slot_name)
            );
            INSERT INTO preview_slots (preview_id, slot_name, created_at)
            VALUES ('legacy_failed', 'slot_legacy', 100);
            """
        )
        # A trigger simulates a crash mid-backfill; the whole upgrade aborts.
        conn.executescript(
            """
            CREATE TRIGGER boom BEFORE INSERT ON preview_slots
            WHEN NEW.slot_name = 'slot_boom'
            BEGIN SELECT RAISE(ABORT, 'simulated crash'); END;
            """
        )
        conn.execute(
            """
            INSERT INTO previews
                (id, status, created_at, expires_at, revision_at_preview, fingerprint,
                 request_json, snapshot_json, plan_json)
            VALUES ('legacy_boom', 'failed', 500, 1400, 1, 'f', '{}', '{}', ?)
            """,
            (json.dumps({"slot_names": ["slot_boom"]}),),
        )

        with pytest.raises(sqlite3.Error):
            db.initialize(conn)

        # Nothing half-migrated is visible: no version marker, and every row
        # added by the interrupted backfill rolled back.  Only the deliberate
        # pre-upgrade leftover row (written before the crash) remains.
        assert conn.execute("SELECT COUNT(*) FROM schema_meta").fetchone()[0] == 0
        rows = conn.execute("SELECT preview_id, slot_name FROM preview_slots").fetchall()
        assert [(r["preview_id"], r["slot_name"]) for r in rows] == [("legacy_failed", "slot_legacy")]

        # Retry after the fault is gone; this is what a restart does.
        conn.executescript("DROP TRIGGER boom;")
        db.initialize(conn)

        assert db._read_schema_version(conn) == db.SCHEMA_VERSION
        pending = pending_cleanup_map(conn, ["slot_legacy", "slot_boom"])
        assert pending["slot_legacy"]["preview_id"] == "legacy_newer"
        assert pending["slot_boom"]["preview_id"] == "legacy_boom"
        # Completed legacy previews are not pending.
        assert "legacy_done" not in {entry["preview_id"] for entry in pending.values()}
    finally:
        conn.close()

    # The database is immediately readable through the API after the retry.
    monkeypatch.setenv("DATABASE_PATH", str(path))
    monkeypatch.setenv("SEED_DEMO", "true")
    monkeypatch.setenv("ENABLE_DEMO", "true")
    monkeypatch.setattr(clock, "now", lambda: 1_800_000_000)
    with TestClient(app) as client:
        inventory = client.get("/api/inventory").json()
    legacy = next(s for s in inventory["slots"] if s["name"] == "slot_legacy")
    assert legacy["pending_cleanup"]["preview_id"] == "legacy_newer"


def test_future_schema_version_is_rejected(tmp_path):
    conn = db.connect(_settings(tmp_path / "future.db"))
    try:
        db.initialize(conn)
        with db.transaction(conn):
            conn.execute(
                "UPDATE schema_meta SET value = ? WHERE key = 'schema_version'",
                (str(db.SCHEMA_VERSION + 1),),
            )
        with pytest.raises(RuntimeError):
            db.initialize(conn)
    finally:
        conn.close()
