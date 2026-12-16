"""Notification stage: restock digest, or a circuit-breaker alert.

Two outcomes, one channel-agnostic message builder:

* breaker promoted  -> digest of restocks and current resale premiums (what the hobby side wants)
* breaker tripped   -> alert with the failing checks and the partition they came from

Delivery: `SLACK_WEBHOOK_URL` when set, otherwise stdout plus a markdown file under
`data/quality/`. Nothing needs to be configured to run the project.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any

import duckdb
import requests

from .. import config
from ..logging_utils import get_logger

log = get_logger("notify")


@dataclass
class NotifyResult:
    channel: str
    delivered: bool
    path: str
    title: str
    body: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _latest_gate_report() -> dict[str, Any] | None:
    quality_root = config.quality_dir()
    reports = sorted(quality_root.glob("*/quality_gate.json"), key=lambda path: path.stat().st_mtime)
    if not reports:
        return None
    try:
        return json.loads(reports[-1].read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None


def _query(sql: str, params: list | None = None) -> list[tuple]:
    path = config.warehouse_path()
    if not path.exists():
        return []
    connection = duckdb.connect(str(path), read_only=True)
    try:
        return connection.execute(sql, params or []).fetchall()
    except duckdb.CatalogException:
        return []
    finally:
        connection.close()


def _fmt_hours(hours: float | None) -> str:
    """3-hour sampling cannot resolve a sub-hour sell-out — say so instead of printing 0."""
    if hours is None:
        return "미상"
    if hours < 1:
        return "1시간 이내"
    return f"{hours:.0f}시간"


def build_digest(top_restocks: int = 5) -> tuple[str, str]:
    """Returns (title, markdown body) for a healthy run."""
    restocks = _query(
        """
        select sku, brand, product_name, size, restocked_at, sold_out_duration_hours
        from marts.fct_restock_events
        order by restocked_at desc
        limit ?
        """,
        [top_restocks],
    )
    premiums = _query(
        """
        select sku, brand, product_name, availability_status, resale_premium_pct, resale_price_krw, landed_cost_krw
        from marts.mart_drop_premium
        where resale_premium_pct is not null
        order by resale_premium_pct desc
        limit ?
        """,
        [top_restocks],
    )
    sellouts = _query(
        """
        select sku, product_name, hours_to_first_sellout, restock_count
        from marts.mart_drop_premium
        where hours_to_first_sellout is not null
        order by hours_to_first_sellout asc
        limit ?
        """,
        [top_restocks],
    )

    lines = ["### 🔔 drop-radar — 재입고 & 리셀 프리미엄", ""]
    if restocks:
        lines.append("**최근 재입고**")
        for sku, brand, name, size, restocked_at, hours in restocks:
            duration = f"{_fmt_hours(hours)} 품절 후" if hours is not None else "품절 기간 미상"
            lines.append(f"- `{sku}` {brand} {name} ({size}) — {duration} 재입고 ({restocked_at:%Y-%m-%d %H:%M})")
    else:
        lines.append("_최근 24시간 내 재입고 이벤트 없음_")
    lines.append("")

    if premiums:
        lines.append("**리셀 프리미엄 상위**")
        for sku, brand, name, status, premium, resale, landed in premiums:
            lines.append(
                f"- `{sku}` {brand} {name} — {premium:+.1f}% (리셀 {resale:,.0f}원 / 실착지 {landed:,.0f}원, {status})"
            )
        lines.append("")

    if sellouts:
        lines.append("**품절 속도**")
        for sku, name, hours, restock_count in sellouts:
            lines.append(f"- `{sku}` {name} — 첫 품절까지 {_fmt_hours(hours)}, 재입고 {restock_count}회")
    return "🔔 drop-radar 재입고 다이제스트", "\n".join(lines)


def build_alert(report: dict[str, Any]) -> tuple[str, str]:
    failed = [check for check in report.get("checks", []) if check["severity"] == "error" and not check["passed"]]
    lines = [
        f"### 🚨 drop-radar 품질 게이트 차단 (breaker={report.get('circuit_state')})",
        "",
        f"- run_id: `{report.get('run_id')}`",
        f"- mode: `{report.get('mode')}`, as_of: `{report.get('as_of')}`",
        f"- reason: {report.get('reason')}",
        "",
        "**실패 체크**",
    ]
    for check in failed:
        lines.append(f"- `{check['name']}` — {check['detail']}")
    inputs = report.get("inputs", {})
    if inputs:
        lines.append("")
        lines.append("**차단된 파티션**")
        for source, payload in inputs.items():
            lines.append(f"- {source}: dt={payload['dt']}/hr={payload['hr']} ({payload['rows']} rows)")
    lines.append("")
    lines.append("_Gold(marts) 승격을 건너뛰었습니다. 원천을 고친 뒤 같은 파티션을 재실행하면 브레이커가 닫힙니다._")
    return "🚨 drop-radar 품질 게이트 차단", "\n".join(lines)


def send(title: str, body: str, *, run_id: str | None = None) -> NotifyResult:
    webhook = os.environ.get(config.load_config()["notify"].get("slack_webhook_env", "SLACK_WEBHOOK_URL"))
    target = config.quality_dir() / (run_id or datetime.now().strftime("%Y%m%dT%H%M%S")) / "digest.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"# {title}\n\n{body}\n", encoding="utf-8")

    if webhook:
        try:
            response = requests.post(webhook, json={"text": f"*{title}*\n{body}"}, timeout=15)
            delivered = response.status_code < 300
            log.info("slack delivery: HTTP %s", response.status_code)
            return NotifyResult("slack", delivered, str(target), title, body)
        except requests.RequestException as error:
            log.warning("slack delivery failed (%s); digest kept at %s", error, target)

    print(f"\n{title}\n{body}\n")
    return NotifyResult("stdout", True, str(target), title, body)


def notify_stage(*, run_id: str | None = None, top_restocks: int | None = None) -> NotifyResult:
    top_restocks = top_restocks or int(config.load_config()["notify"].get("top_restocks", 5))
    report = _latest_gate_report()
    if report and not report.get("promote", True):
        title, body = build_alert(report)
        return send(title, body, run_id=report.get("run_id") or run_id)
    title, body = build_digest(top_restocks)
    return send(title, body, run_id=run_id or (report or {}).get("run_id"))


def main() -> int:
    result = notify_stage()
    print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
    return 0
