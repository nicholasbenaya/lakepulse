from __future__ import annotations

import json
from pathlib import Path
import threading
import urllib.error
import urllib.request

from lakepulse.dashboard import (
    UI_HTML_PATH,
    collect_quality_snapshot,
    create_server,
    run_local_demo,
)


def _http_json(
    url: str,
    method: str = "GET",
    *,
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict, dict[str, str]]:
    body = (b"" if data is None else data) if method == "POST" else data
    req = urllib.request.Request(url, method=method, data=body, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8")), dict(resp.headers.items())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8")), dict(err.headers.items())


def test_collect_snapshot_handles_empty_directory(tmp_path: Path) -> None:
    snap = collect_quality_snapshot(tmp_path)
    assert snap["status"] == "empty"
    assert "No Medallion Parquet artifacts" in snap["message"]


def test_run_local_demo_populates_incremental_waves(tmp_path: Path) -> None:
    snap1 = run_local_demo(tmp_path, num_orders=25, dirty_rate=0.2)
    assert snap1["status"] == "ready"
    assert snap1["last_wave"]["wave_num"] == 1
    lsn_1 = snap1["watermark"]["last_lsn_seq"]
    assert lsn_1 > 0
    assert snap1["lineage"]["silver"]["orders_quarantined"] > 0
    assert len(snap1["contract_audit"]) == 2
    assert len(snap1["quarantine_breakdown"]) >= 1
    assert len(snap1["sku_leaderboard"]) >= 1
    assert len(snap1["reconciliation"]) >= 1

    snap2 = run_local_demo(tmp_path, num_orders=25, dirty_rate=0.2)
    assert snap2["last_wave"]["wave_num"] == 2
    assert snap2["watermark"]["last_lsn_seq"] > lsn_1


def test_dashboard_http_server_and_ui_contract(tmp_path: Path) -> None:
    html_text = UI_HTML_PATH.read_text(encoding="utf-8")
    assert "\u2014" not in html_text
    assert '<meta name="color-scheme" content="light dark">' in html_text
    assert "Skip to main content" in html_text
    assert 'id="theme-toggle"' in html_text
    for section_id in ("lineage", "contracts", "quarantine", "reconciliation"):
        assert f'id="{section_id}"' in html_text

    server = create_server(tmp_path, host="127.0.0.1", port=0)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    try:
        with urllib.request.urlopen(f"{base}/", timeout=5) as resp:
            assert resp.status == 200
            body = resp.read().decode("utf-8")
            assert "LakePulse Quality Ledger" in body

        status_empty, empty_payload, empty_headers = _http_json(f"{base}/api/snapshot")
        assert status_empty == 200
        assert empty_payload["status"] == "empty"
        assert empty_headers.get("X-Content-Type-Options") == "nosniff"

        status_sim, sim_payload, _ = _http_json(f"{base}/api/simulate", method="POST")
        assert status_sim == 200
        assert sim_payload["status"] == "ready"
        assert sim_payload["last_wave"]["wave_num"] == 1
        assert sim_payload["watermark"]["last_lsn_seq"] > 0
        assert "daily_gmv" not in sim_payload
        assert str(tmp_path) not in json.dumps(sim_payload)

        status_ready, ready_payload, _ = _http_json(f"{base}/api/snapshot")
        assert status_ready == 200
        assert ready_payload["status"] == "ready"
        assert ready_payload["watermark"]["last_lsn_seq"] == sim_payload["watermark"]["last_lsn_seq"]

        # Simulate a corrupted/missing silver file and confirm clean HTTP 500 error JSON without host paths.
        (tmp_path / "silver" / "orders.parquet").unlink()
        status_err, err_payload, _ = _http_json(f"{base}/api/snapshot")
        assert status_err == 500
        assert err_payload["status"] == "error"
        assert "orders.parquet" in err_payload["error"]
        assert str(tmp_path) not in err_payload["error"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_dashboard_security_headers_csrf_bounds_404_and_a11y_contract(tmp_path: Path) -> None:
    html_text = UI_HTML_PATH.read_text(encoding="utf-8")
    assert 'aria-label="Toggle color theme"' not in html_text
    assert "Switch to dark theme" in html_text
    assert "Switch to light theme" in html_text
    assert 'role="table"' in html_text
    assert 'role="columnheader"' in html_text
    assert 'role="rowheader"' in html_text
    assert "overflow-wrap: anywhere" in html_text
    assert "setWaveControlsDisabled" in html_text
    assert "&#39;" in html_text

    server = create_server(tmp_path, host="127.0.0.1", port=0)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    try:
        with urllib.request.urlopen(f"{base}/", timeout=5) as resp:
            assert resp.headers.get("X-Content-Type-Options") == "nosniff"
            assert resp.headers.get("X-Frame-Options") == "DENY"
            assert "default-src 'self'" in (resp.headers.get("Content-Security-Policy") or "")

        status_health, health_body, _ = _http_json(f"{base}/api/health")
        assert status_health == 200
        assert health_body == {"status": "ok"}

        status_g404, _, _ = _http_json(f"{base}/api/unknown")
        status_p404, _, _ = _http_json(f"{base}/api/unknown", method="POST")
        assert status_g404 == 404
        assert status_p404 == 404

        status_csrf_origin, _, _ = _http_json(
            f"{base}/api/simulate",
            method="POST",
            headers={"Origin": "https://attacker.example"},
        )
        assert status_csrf_origin == 403

        status_csrf_site, _, _ = _http_json(
            f"{base}/api/simulate",
            method="POST",
            headers={"Sec-Fetch-Site": "cross-site"},
        )
        assert status_csrf_site == 403

        status_oversize, _, _ = _http_json(
            f"{base}/api/simulate",
            method="POST",
            data=b"x" * 5000,
        )
        assert status_oversize == 413

        status_same_origin, ok_body, _ = _http_json(
            f"{base}/api/simulate",
            method="POST",
            headers={"Origin": f"http://127.0.0.1:{port}", "Sec-Fetch-Site": "same-origin"},
        )
        assert status_same_origin == 200
        assert ok_body["status"] == "ready"

        (tmp_path / "checkpoints" / "demo_wave.json").write_text("[]", encoding="utf-8")
        status_bad_wave, bad_wave_body, _ = _http_json(f"{base}/api/simulate", method="POST")
        assert status_bad_wave == 500
        assert str(tmp_path) not in bad_wave_body["error"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
