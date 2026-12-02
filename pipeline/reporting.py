"""Safe, dependency-free static BI report generation."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from decimal import Decimal
from html import escape
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping, Sequence


def render_dashboard(rows: Sequence[Mapping[str, Any]], generated_at: datetime | None = None) -> str:
    """Render a small Persian-language HTML report; escape all data-derived text."""
    generated_at = generated_at or datetime.now(timezone.utc)
    total_amount = sum((Decimal(str(r["total_amount"])) for r in rows), Decimal("0"))
    total_orders = sum(int(r["order_count"]) for r in rows)
    body = "\n".join(
        "<tr>"
        f"<td>{escape(str(row['order_date']))}</td>"
        f"<td>{escape(str(row['city']))}</td>"
        f"<td>{int(row['order_count']):,}</td>"
        f"<td>{Decimal(str(row['total_amount'])):,.2f}</td>"
        "</tr>"
        for row in rows
    )
    if not body:
        body = '<tr><td colspan="4">هنوز فروش پرداخت‌شده‌ای ثبت نشده است.</td></tr>'
    stamp = escape(generated_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
    return f"""<!doctype html>
<html lang="fa" dir="rtl">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Lakehouse | Sales Dashboard</title>
  <style>
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; background: #f5f7fb; color: #17213a; font-family: Tahoma, Arial, sans-serif; line-height: 1.8; }}
    main {{ max-width: 1060px; margin: 48px auto; padding: 0 24px; }}
    .eyebrow {{ color: #0e7490; font-size: 13px; font-weight: bold; }}
    h1 {{ font-size: 29px; margin: 8px 0; }}
    .muted {{ color: #64748b; font-size: 13px; }}
    .metrics {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 16px; margin: 24px 0; }}
    .card {{ background: white; border: 1px solid #e2e8f0; border-radius: 16px; padding: 22px; box-shadow: 0 5px 25px #0f172a0a; }}
    .value {{ font-size: 31px; font-weight: bold; color: #0f766e; direction: ltr; text-align: right; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ text-align: right; padding: 12px 14px; border-bottom: 1px solid #e2e8f0; }}
    th {{ background: #eaf3f7; color: #334155; }}
    .table-wrap {{ overflow-x: auto; }}
    .footer {{ margin-top: 20px; color: #64748b; font-size: 12px; }}
  </style>
</head>
<body>
  <main>
    <div class="eyebrow">LAKEHOUSE / PHASE 1</div>
    <h1>داشبورد فروش</h1>
    <p class="muted">گزارش سفارش‌های پرداخت‌شده از جدول Gold در Apache Iceberg</p>
    <section class="metrics">
      <div class="card"><div class="muted">مجموع فروش</div><div class="value">{total_amount:,.2f}</div></div>
      <div class="card"><div class="muted">تعداد سفارش‌های پرداخت‌شده</div><div class="value">{total_orders:,}</div></div>
      <div class="card"><div class="muted">تعداد گروه‌های روز / شهر</div><div class="value">{len(rows):,}</div></div>
    </section>
    <section class="card table-wrap">
      <h2>فروش روزانه به تفکیک شهر</h2>
      <table>
        <thead><tr><th>تاریخ</th><th>شهر</th><th>تعداد سفارش</th><th>مجموع مبلغ</th></tr></thead>
        <tbody>{body}</tbody>
      </table>
    </section>
    <p class="footer">آخرین تولید گزارش: <span dir="ltr">{stamp}</span> | واحد پول: واحد فرضی</p>
  </main>
</body>
</html>
"""


def _atomic_write(destination: Path, content: str) -> None:
    """Publish a complete file so the HTTP server never serves partial output."""
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent,
                                         prefix=f".{destination.name}-", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(content)
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def publish_reports(rows: Sequence[Mapping[str, Any]], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    _atomic_write(output_dir / "dashboard.html", render_dashboard(rows))
    # CSV output stays available for BI tools and spreadsheet exploration.
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", newline="", encoding="utf-8", dir=output_dir,
                                         prefix=".daily-sales-", delete=False) as handle:
            temporary = Path(handle.name)
            writer = csv.writer(handle)
            writer.writerow(["order_date", "city", "order_count", "total_amount"])
            for row in rows:
                writer.writerow([
                    row["order_date"], row["city"], int(row["order_count"]),
                    str(Decimal(str(row["total_amount"]))),
                ])
        os.replace(temporary, output_dir / "daily_sales.csv")
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
