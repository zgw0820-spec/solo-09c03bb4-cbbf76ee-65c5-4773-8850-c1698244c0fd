"""Tests for the withdrawable, numbered retirement permit lifecycle.

Covers:
* withdrawal blocks moves that have not registered, while slot reads survive
* a move already registered (including one interrupted halfway) conflicts with
  withdrawal, and can be resumed after a restart
* old permit ids can neither move nor withdraw once a new permit is issued
* re-issuing re-runs full read-back verification and mints a new numbered id
* all state is durable: a fresh store / TestClient (process restart) sees the
  persisted permit and move state and judges requests by it
* concurrent move vs. withdraw is serialized: never both succeed
"""

from __future__ import annotations

import json
import os
import sys
import threading

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.layout import SLOT_SIZE  # noqa: E402
from app.main import app  # noqa: E402
from app.volume import (  # noqa: E402
    MOVE_COMPLETED,
    MOVE_IN_PROGRESS,
    PERMIT_ACTIVE,
    PERMIT_WITHDRAWN,
    PermitConflict,
    VolumeStore,
    VOLUME_DIR_ENV,
)

SLOTS = 6


def _records(seed: int) -> list[bytes]:
    out = []
    for i in range(SLOTS):
        body = f"seed={seed} slot={i} ".encode() * (SLOT_SIZE // 16)
        block = (body + b"\x00" * SLOT_SIZE)[: SLOT_SIZE - 8]
        out.append(block + i.to_bytes(4, "big") + seed.to_bytes(4, "big"))
    return out


def _image(records: list[bytes]) -> bytes:
    return b"".join(records)


@pytest.fixture()
def triple(tmp_path):
    """Same rescue geometry as test_rescue: slots 3, 4, 5 are retired-unique."""
    base = _records(1)
    snap = list(base)
    retired = list(base)
    kept = list(base)
    kept[1] = _records(2)[1]
    retired[2] = _records(3)[2]
    kept[2] = retired[2]
    for i in (3, 4, 5):
        retired[i] = _records(4 + i)[i]

    paths = {}
    for name, recs in (("snapshot", snap), ("retired", retired), ("kept", kept)):
        path = tmp_path / f"{name}.bin"
        path.write_bytes(_image(recs))
        paths[name] = str(path)
    return tmp_path, paths, (3, 4, 5)


@pytest.fixture()
def ready_job(triple):
    """A preserved, verified job holding an active permit."""
    tmp_path, paths, rescue = triple
    volume = VolumeStore(tmp_path / "vol")
    volume.create_job(
        "j1", paths["snapshot"], paths["retired"], paths["kept"], 3 * SLOT_SIZE
    )
    volume.store_all("j1")
    permit = volume.issue_permit("j1")
    return tmp_path, paths, rescue, volume, permit


# --------------------------------------------------------------------- unit
def test_withdraw_blocks_later_move_but_keeps_slot_reads(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    updated = volume.withdraw_permit("j1", permit["permit_id"])
    assert updated["status"] == PERMIT_WITHDRAWN
    assert volume.get_permit("j1")["status"] == PERMIT_WITHDRAWN

    # A move request that arrived but never registered is now refused.
    with pytest.raises(PermitConflict) as exc:
        volume.move_sources("j1", permit["permit_id"])
    assert exc.value.code == "permit_withdrawn"

    # The original slot-fetch interface still serves archived bytes by slot.
    for idx in rescue:
        assert volume.read_stored_slot("j1", idx) == _records(4 + idx)[idx]
    # Source images were never moved.
    for name in paths:
        assert os.path.exists(paths[name])


def test_withdraw_requires_the_current_permit_id(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    with pytest.raises(PermitConflict) as exc:
        volume.withdraw_permit("j1", "deadbeef" * 8)
    assert exc.value.code == "permit_mismatch"
    assert volume.get_permit("j1")["status"] == PERMIT_ACTIVE


def test_withdraw_without_any_permit_conflicts(tmp_path, triple):
    _, paths, _ = triple
    volume = VolumeStore(tmp_path / "vol2")
    volume.create_job(
        "j2", paths["snapshot"], paths["retired"], paths["kept"], 3 * SLOT_SIZE
    )
    with pytest.raises(PermitConflict) as exc:
        volume.withdraw_permit("j2", "anything")
    assert exc.value.code == "no_active_permit"


def test_move_requires_current_active_permit(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    with pytest.raises(PermitConflict) as exc:
        volume.move_sources("j1", "0" * 64)
    assert exc.value.code == "permit_mismatch"
    # No move registration leaked from the rejected call.
    assert volume.get_move_state("j1") is None


def test_withdraw_conflicts_after_move_registered(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    result = volume.move_sources("j1", permit["permit_id"])
    assert result["status"] == MOVE_COMPLETED

    with pytest.raises(PermitConflict) as exc:
        volume.withdraw_permit("j1", permit["permit_id"])
    assert exc.value.code == "move_already_started"
    assert "underway" in str(exc.value)
    # Permit stays active.
    assert volume.get_permit("j1")["status"] == PERMIT_ACTIVE


def test_interrupted_move_survives_restart_and_blocks_withdraw(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job

    # Simulate a crash halfway through the move: the first source was renamed
    # and the in-progress registration was fsynced, but completion never ran.
    os.replace(paths["snapshot"], paths["snapshot"] + ".moved-j1")
    manifest_path = tmp_path / "vol" / "jobs" / "j1" / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["move"] = {
        "status": MOVE_IN_PROGRESS,
        "permit_id": permit["permit_id"],
        "moved": ["snapshot"],
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))

    # A fresh store instance = process restart.
    restarted = VolumeStore(tmp_path / "vol")
    with pytest.raises(PermitConflict) as exc:
        restarted.withdraw_permit("j1", permit["permit_id"])
    assert exc.value.code == "move_already_started"

    # The same permit resumes and finishes the move; the renamed file is not
    # touched again.
    result = restarted.move_sources("j1", permit["permit_id"])
    assert result["status"] == MOVE_COMPLETED
    assert set(result["moved"]) == {"snapshot", "retired", "kept"}
    for name in paths:
        assert not os.path.exists(paths[name])

    # Repeating the move is idempotent and reports completion.
    again = restarted.move_sources("j1", permit["permit_id"])
    assert again["status"] == MOVE_COMPLETED


def test_reissue_requires_withdraw_and_mints_new_id(ready_job):
    tmp_path, paths, rescue, volume, first = ready_job

    # Cannot re-issue while a permit is active.
    with pytest.raises(PermitConflict) as exc:
        volume.issue_permit("j1")
    assert exc.value.code == "permit_already_active"

    volume.withdraw_permit("j1", first["permit_id"])
    second = volume.issue_permit("j1")  # full read-back re-verification inside
    assert second["permit_id"] != first["permit_id"]
    assert second["generation"] == first["generation"] + 1
    assert second["status"] == PERMIT_ACTIVE

    # The old id can neither move nor withdraw under the new permit.
    with pytest.raises(PermitConflict) as move_exc:
        volume.move_sources("j1", first["permit_id"])
    assert move_exc.value.code == "stale_permit"
    with pytest.raises(PermitConflict) as withdraw_exc:
        volume.withdraw_permit("j1", first["permit_id"])
    assert withdraw_exc.value.code == "stale_permit"

    # The new id works normally.
    result = volume.move_sources("j1", second["permit_id"])
    assert result["status"] == MOVE_COMPLETED
    history = volume._manifest("j1")["permit_history"]
    assert [p["permit_id"] for p in history] == [first["permit_id"]]


def test_reissue_rereads_full_volume_and_rejects_tampering(ready_job):
    from app.volume import VolumeError

    tmp_path, paths, rescue, volume, first = ready_job
    volume.withdraw_permit("j1", first["permit_id"])

    victim = volume._slot_path("j1", 4)
    victim.write_bytes(b"\x00" * SLOT_SIZE)

    # Full read-back verification runs again and blocks the new permit.
    with pytest.raises(VolumeError, match="not verified"):
        volume.issue_permit("j1")
    # The withdrawn permit remains the current one; nothing was superseded.
    assert volume.get_permit("j1")["permit_id"] == first["permit_id"]
    assert volume.get_permit("j1")["status"] == PERMIT_WITHDRAWN

    # Restore the archive bytes from the frozen source; re-verification then
    # passes and a fresh numbered permit is issued.
    import hashlib

    job = volume.get_job("j1")
    record = next(r for r in job.slots if r.index == 4)
    original = volume._frozen_original(job, 4)
    assert hashlib.sha256(original).hexdigest() == record.sha256
    volume._slot_path("j1", 4).write_bytes(original)
    second = volume.issue_permit("j1")
    assert second["generation"] == first["generation"] + 1
    assert second["permit_id"] != first["permit_id"]


def test_state_durable_across_restart(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    volume.withdraw_permit("j1", permit["permit_id"])

    restarted = VolumeStore(tmp_path / "vol")
    assert restarted.get_permit("j1")["status"] == PERMIT_WITHDRAWN
    with pytest.raises(PermitConflict):
        restarted.move_sources("j1", permit["permit_id"])

    new_permit = restarted.issue_permit("j1")
    again = VolumeStore(tmp_path / "vol")
    assert again.get_permit("j1")["permit_id"] == new_permit["permit_id"]
    with pytest.raises(PermitConflict):
        again.withdraw_permit("j1", permit["permit_id"])  # old id rejected


def test_concurrent_move_and_withdraw_exactly_one_wins(ready_job):
    tmp_path, paths, rescue, volume, permit = ready_job
    errors: list[Exception] = []

    def do_move():
        try:
            VolumeStore(tmp_path / "vol").move_sources(
                "j1", permit["permit_id"]
            )
        except PermitConflict as exc:
            errors.append(exc)

    def do_withdraw():
        try:
            VolumeStore(tmp_path / "vol").withdraw_permit(
                "j1", permit["permit_id"]
            )
        except PermitConflict as exc:
            errors.append(exc)

    t1 = threading.Thread(target=do_move)
    t2 = threading.Thread(target=do_withdraw)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # Exactly one side lost; they can never both succeed.
    assert len(errors) == 1
    final = VolumeStore(tmp_path / "vol")
    if errors[0].code == "permit_withdrawn":
        assert final.get_permit("j1")["status"] == PERMIT_WITHDRAWN
        assert final.get_move_state("j1") is None
    elif errors[0].code == "move_already_started":
        assert final.get_permit("j1")["status"] == PERMIT_ACTIVE
        assert final.get_move_state("j1")["status"] == MOVE_COMPLETED
    else:  # pragma: no cover - defensive
        pytest.fail(f"unexpected conflict: {errors[0]}")


# --------------------------------------------------------------------- HTTP
@pytest.fixture()
def client(tmp_path, monkeypatch):
    volume = tmp_path / "volume"
    monkeypatch.setenv(VOLUME_DIR_ENV, str(volume))

    base = _records(1)
    snap = list(base)
    retired = list(base)
    kept = list(base)
    kept[1] = _records(2)[1]
    retired[2] = _records(3)[2]
    kept[2] = retired[2]
    for i in (3, 4, 5):
        retired[i] = _records(4 + i)[i]

    for name, recs in (("snapshot", snap), ("retired", retired), ("kept", kept)):
        (tmp_path / f"{name}.bin").write_bytes(b"".join(recs))

    with TestClient(app) as c:
        c.paths = {k: str(tmp_path / f"{k}.bin") for k in ("snapshot", "retired", "kept")}
        c.tmp = tmp_path
        c.rescue = (3, 4, 5)
        yield c


def _prepare(client, job_id="job-w"):
    quota = len(client.rescue) * SLOT_SIZE
    created = client.post(
        "/jobs",
        json={
            "job_id": job_id,
            "snapshot_path": client.paths["snapshot"],
            "retired_path": client.paths["retired"],
            "kept_path": client.paths["kept"],
            "quota_bytes": quota,
        },
    )
    assert created.status_code == 201, created.text
    assert client.post(f"/jobs/{job_id}/preserve").status_code == 200
    permit = client.post(f"/jobs/{job_id}/permit")
    assert permit.status_code == 200, permit.text
    return permit.json()["permit_id"]


def test_http_withdraw_then_move_conflicted_and_slot_read_ok(client):
    job = "job-w1"
    permit_id = _prepare(client, job)

    withdrawn = client.post(f"/jobs/{job}/withdraw", json={"permit_id": permit_id})
    assert withdrawn.status_code == 200, withdrawn.text
    assert withdrawn.json()["status"] == PERMIT_WITHDRAWN

    summary = client.get(f"/jobs/{job}").json()
    assert summary["permit_status"] == PERMIT_WITHDRAWN

    blocked = client.post(
        f"/jobs/{job}/move-sources", json={"permit_id": permit_id}
    )
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["error"] == "permit_withdrawn"

    # Original per-slot fetch interface still works after withdrawal.
    got = client.get(f"/jobs/{job}/slots/3")
    assert got.status_code == 200
    assert got.content == _records(7)[3]


def test_http_move_started_blocks_withdraw_with_reason(client):
    job = "job-w2"
    permit_id = _prepare(client, job)
    moved = client.post(
        f"/jobs/{job}/move-sources", json={"permit_id": permit_id}
    )
    assert moved.status_code == 200

    conflict = client.post(
        f"/jobs/{job}/withdraw", json={"permit_id": permit_id}
    )
    assert conflict.status_code == 409
    detail = conflict.json()["detail"]
    assert detail["error"] == "move_already_started"
    assert "underway" in detail["message"]


def test_http_missing_permit_id_is_a_validation_error(client):
    job = "job-w3"
    _prepare(client, job)
    assert client.post(f"/jobs/{job}/withdraw", json={}).status_code == 422
    assert client.post(f"/jobs/{job}/move-sources", json={}).status_code == 422


def test_http_wrong_and_stale_permit_ids_rejected(client):
    job = "job-w4"
    first = _prepare(client, job)

    bad = client.post(f"/jobs/{job}/withdraw", json={"permit_id": "0" * 64})
    assert bad.status_code == 409
    assert bad.json()["detail"]["error"] == "permit_mismatch"

    client.post(f"/jobs/{job}/withdraw", json={"permit_id": first})
    second = client.post(f"/jobs/{job}/permit").json()["permit_id"]
    assert second != first

    stale_move = client.post(
        f"/jobs/{job}/move-sources", json={"permit_id": first}
    )
    assert stale_move.status_code == 409
    assert stale_move.json()["detail"]["error"] == "stale_permit"
    stale_withdraw = client.post(
        f"/jobs/{job}/withdraw", json={"permit_id": first}
    )
    assert stale_withdraw.status_code == 409
    assert stale_withdraw.json()["detail"]["error"] == "stale_permit"

    # New permit authorizes the move.
    ok = client.post(
        f"/jobs/{job}/move-sources", json={"permit_id": second}
    )
    assert ok.status_code == 200


def test_http_restart_keeps_permit_and_move_state(client):
    job = "job-w5"
    permit_id = _prepare(client, job)
    client.post(f"/jobs/{job}/withdraw", json={"permit_id": permit_id})

    with TestClient(app) as restarted:
        summary = restarted.get(f"/jobs/{job}").json()
        assert summary["permit_status"] == PERMIT_WITHDRAWN
        blocked = restarted.post(
            f"/jobs/{job}/move-sources", json={"permit_id": permit_id}
        )
        assert blocked.status_code == 409
        new_id = restarted.post(f"/jobs/{job}/permit").json()["permit_id"]
        assert new_id != permit_id

    with TestClient(app) as again:
        summary = again.get(f"/jobs/{job}").json()
        assert summary["permit"]["permit_id"] == new_id
        assert summary["permit_status"] == PERMIT_ACTIVE
