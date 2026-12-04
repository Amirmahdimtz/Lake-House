# Lake-House | Data Lakehouse Demo

پروژه‌ای آموزشی و قابل اجرا روی سیستم شخصی برای یادگیری مسیر **داده عملیاتی → Lakehouse → گزارش فروش**، با سه فاز توسعه.

**برای اجرای پروژه روی لپ‌تاپ دیگر:** [مستقیم برو به دستورهای انتهای README](#windows-demo).

> **وضعیت پروژه:** فاز ۱ (Batch)، فاز ۲ (CDC/Streaming) و شروع فاز ۳ (Monitoring/Alerting) کدنویسی شده‌اند. تست‌های Python و اعتبارسنجی Docker Compose موفق بوده‌اند، اما **تست End-to-End فاز ۲ هنوز تأیید نهایی نشده**؛ آخرین نتیجه تکمیل‌شدهٔ Integration ناموفق بوده است. این یک **Local Demo** است، نه Production.

## 1. هدف و فازهای پروژه

فرض کن یک فروشگاه اینترنتی سفارش‌هایش را داخل PostgreSQL ثبت می‌کند. ما داده را از منبع عملیاتی می‌گیریم، برای تحلیل آماده می‌کنیم و از آن گزارش فروش روزانه می‌سازیم.

| فاز | سؤال اصلی | آنچه در ریپو ساخته شده |
| --- | --- | --- |
| **1 — Batch MVP** | چطور داده‌های منبع را وارد Lakehouse کنیم؟ | PostgreSQL → CSV batch export → Spark → Iceberg (Bronze / Silver / Gold) → HTML/CSV report |
| **2 — CDC & Streaming** | چطور تغییرات سفارش را بدون استخراج دوباره کل جدول دریافت کنیم؟ | PostgreSQL WAL → Debezium → Kafka → Spark Structured Streaming → Iceberg MERGE |
| **3 — Observability (مرحله اول)** | از کجا بفهمیم پردازش یا خروجی دچار مشکل شده؟ | بررسی سلامت Debezium و Spark، اعتبار فایل گزارش، وضعیت JSON و Alert هنگام تغییر وضعیت |

فاز سوم **هنوز شامل** Airflow، امنیت Production، Monitoring واقعی Kafka lag یا Catalog پایدار نیست؛ این‌ها مراحل بعدی توسعه‌اند.

## 2. نمای تصویری معماری

```mermaid
flowchart TD
    PG[(PostgreSQL / orders)]
    PG -->|Full snapshot| B[Batch export to CSV]
    B --> SB[Spark Batch]
    SB --> BR[(Iceberg Bronze: orders_raw)]

    PG -->|Logical WAL| DB[Debezium CDC]
    DB --> K[(Kafka topic: orders)]
    K --> SS[Spark Structured Streaming]
    SS --> BC[(Iceberg Bronze: order_changes)]

    BR --> SI[(Iceberg Silver: current orders)]
    SS -->|MERGE changes| SI
    SI --> GO[(Iceberg Gold: daily_sales)]
    GO --> R[CSV + HTML Sales Dashboard]

    CAT[Iceberg REST Catalog] -.-> BR
    CAT -.-> BC
    CAT -.-> SI
    CAT -.-> GO
    S3[(RustFS / S3-compatible storage)] -.-> CAT
    M[Local health monitor] -.-> SS
    M -.-> R
```

**دقت:** این نمودار مسیرهای **جایگزین** Batch و Streaming را کنار هم نشان می‌دهد؛ **هرگز این دو مسیر را هم‌زمان روی Silver و Gold اجرا نکن**، چون هر دو این جدول‌ها را می‌نویسند.

### نقش ابزارها

| ابزار | چرا به آن نیاز داریم؟ |
| --- | --- |
| **PostgreSQL** | سیستم عملیاتی و منبع اصلی سفارش‌ها |
| **Debezium** | استخراج تغییرات INSERT / UPDATE / DELETE از Logical WAL |
| **Kafka** | نگهداری و انتقال ترتیبی رویدادهای CDC در یک Topic تک‌Partition آزمایشی |
| **Apache Spark** | خواندن داده و اجرای تبدیل‌ها؛ در فاز ۲ با Micro-batch |
| **Apache Iceberg** | ساختار و Snapshotهای جدول، مدیریت نوشتن و دستور MERGE |
| **RustFS (S3-compatible)** | نگهداری فایل‌های داده و Metadata |
| **Iceberg REST Catalog** | ثبت و یافتن جدول‌های Iceberg؛ نسخه فعلی صرفاً Fixture آزمایشی است |
| **Python monitor** | بررسی وضعیت Connector، سرویس Spark و خروجی Gold و ثبت هشدار |

### سه لایه داده

| لایه | فاز اول | فاز دوم |
| --- | --- | --- |
| **Bronze** | `demo.bronze.orders_raw`: کپی خام سفارش‌ها از CSV | `demo.bronze.order_changes`: پیام‌های CDC همراه Topic، Partition و Offset |
| **Silver** | `demo.silver.orders`: سفارش‌های پاک‌سازی و اعتبارسنجی‌شده | همان جدول، با Upsert/Delete برای نگهداری وضعیت فعلی سفارش‌ها |
| **Gold** | `demo.gold.daily_sales`: مبلغ و تعداد فروش پرداخت‌شده به تفکیک روز/شهر | بعد از Micro-batch جدید، مجدداً از Silver محاسبه می‌شود |

در فاز ۱ هر اجرای Batch Snapshot کامل جدول‌ها را جایگزین می‌کند. در فاز ۲ **Silver به‌صورت Incremental** آپدیت می‌شود، ولی Gold فعلاً برای سادگی دوباره محاسبه می‌شود.

## 3. ساختار فایل‌ها

```text
Lake-House/
├── docker-compose.yml                 # Base services: PostgreSQL, storage, catalog, Spark, dashboard
├── docker-compose.cdc.yml             # Phase 2 Docker overlay: WAL, Kafka, Connect, Spark CDC
├── .env.example                       # Local configuration template (copy to .env)
├── .gitignore                         # Ignore secrets, checkpoints and generated outputs
├── sql/
│   └── 001_init.sql                   # Create demo orders + seed six records
├── scripts/
│   ├── run_pipeline.py                # Phase 1 batch runner
│   ├── run_cdc.py                     # Start/status/stop of Phase 2 stack
│   └── monitor_pipeline.py            # Phase 3 local health checks and alerts
├── pipeline/
│   ├── build_lakehouse.py             # Batch Bronze → Silver → Gold
│   ├── cdc_events.py                  # Decode and validate Debezium messages
│   ├── stream_cdc.py                  # Spark Kafka consumer and Iceberg MERGE
│   └── reporting.py                   # Generate CSV and static HTML dashboard
├── tests/
│   ├── test_reporting.py              # Report unit tests
│   ├── test_cdc_events.py             # CDC parsing unit tests
│   ├── test_monitoring.py             # Monitor unit tests
│   └── phase2_smoke.py                # End-to-end expected-sales check
├── .github/workflows/
│   ├── phase1-checks.yml              # Python tests + Compose configuration checks
│   └── phase2-integration.yml         # Docker integration scenario on Pull Requests
├── docs/
│   ├── phase2-cdc.md                  # CDC architecture, restarts and test details
│   └── phase3-monitoring.md           # Monitoring, alerting and limitations
├── data/
│   ├── staging/                       # Temporary Phase 1 CSV (gitignored)
│   └── checkpoints/                   # Spark CDC checkpoint (gitignored)
└── output/                            # Generated dashboard, CSV and monitoring status (gitignored)
```

> ساختار بالا فایل‌های اصلی را نشان می‌دهد. داده‌های واقعی داخل Docker Volumes و Object Storage قرار می‌گیرند و به Git اضافه نمی‌شوند.

## 4. سناریوی Demo فروشگاه

داده‌های اولیه شامل **۶ سفارش** است که **۴ سفارش پرداخت‌شده** هستند.

| وضعیت | سفارش‌های پرداخت‌شده | مجموع فروش |
| --- | ---: | ---: |
| داده اولیه، قبل از تغییر | 4 | 730.50 |
| پس از تغییر مبلغ سفارش 101 از 120.00 به 250.00 | 4 | 860.50 |

این اعداد **خروجی مورد انتظار از داده‌های نمونه** هستند، نه ادعای موفقیت آخرین تست Integration.

مسیر تغییر: `PostgreSQL UPDATE → Debezium → Kafka → Spark → Iceberg Silver → Gold → HTML dashboard`. چون گزارش HTML ثابت است، پس از پردازش موفق باید صفحه را Refresh کنی.

## 5. Monitoring و Alerting (فاز ۳، مرحله اول)

اسکریپت `scripts/monitor_pipeline.py` سه مورد را بررسی می‌کند:

1. آیا Debezium Connector و Taskهایش در وضعیت `RUNNING` هستند؟
2. آیا سرویس `spark-cdc` در Docker اجرا می‌شود؟
3. آیا `output/daily_sales.csv` وجود دارد و مقدارهای قابل‌خواندن و معتبر دارد؟

خروجی‌ها:

- `output/monitoring/status.json` — آخرین نتیجه بررسی‌ها.
- `output/monitoring/alerts.jsonl` — هشدارهای تغییر وضعیت (خرابی یا بازیابی).
- **Optional HTTPS webhook** — ارسال هشدار به یک Endpoint تنظیم‌شده توسط کاربر؛ پیش‌فرض غیرفعال است.

**تفاوت مهم:** قدیمی بودن زمان آخرین خروجی CSV لزوماً به معنی CDC Lag نیست؛ ممکن است هیچ سفارش جدیدی ثبت نشده باشد. بررسی سن فایل گزارش صرفاً با انتخاب آگاهانه یک Threshold فعال می‌شود.

جزئیات: [Phase 3 Monitoring](docs/phase3-monitoring.md).

## 6. وضعیت تست و محدودیت‌ها

| بخش | وضعیت فعلی |
| --- | --- |
| کدهای Python و Unit Tests | در GitHub Actions موفق |
| اعتبارسنجی YAML / Compose | موفق |
| ساخت و راه‌اندازی سرویس‌های CDC در تست قبلی | انجام شده |
| تست End-to-End کامل Snapshot اولیه تا گزارش | **هنوز تأیید نشده** |
| فاز ۲ / فاز ۳ روی شاخه اصلی `main` | **هنوز ادغام نشده‌اند** |
| Production readiness | **خیر** |

در اجرای ناموفق قبلی، لاگ Spark پردازش شش رویداد اولیه را نشان می‌داد، اما تست نتوانست فایل گزارش مورد انتظار را تأیید کند. تشخیص کامل علت هنوز باز است و اسکریپت تست برای گزارش بهترِ خطا اصلاح شده است.

جزئیات توسعه: [Phase 2 — CDC](docs/phase2-cdc.md)، [Phase 3 — Monitoring](docs/phase3-monitoring.md) و [PR #3](https://github.com/Amirmahdimtz/Lake-House/pull/3).

**محدودیت‌های امنیتی و عملیاتی:** داده‌ها و رمزها Demo هستند؛ Docker و Kafka تنظیمات Local Development دارند؛ REST Catalog از نوع Fixture تستی است و تداوم ثبت جدول‌ها پس از بازسازی Container تضمین نشده؛ عملیات روی Bronze، Silver و Gold یک تراکنش اتمیک مشترک نیست؛ از Restart و Recovery برای Production هنوز آزمون کامل انجام نشده است. برای ارائه یا یادگیری از اطلاعات واقعی شرکت استفاده نکن.

## 7. عیب‌یابی سریع (Troubleshooting)

| مشکل | اولین چیزی که بررسی می‌کنی |
| --- | --- |
| `docker info` خطا می‌دهد | روشن بودن Docker Desktop، فعال بودن Engine و تنظیمات WSL2 / Virtualization |
| `python` یا `git` شناخته نمی‌شود | نصب ابزار و PATH در ترمینال جدید |
| Connector اجرا نمی‌شود | `python scripts/run_cdc.py status` و لاگ سرویس `connect` |
| Kafka/Spark دیر شروع می‌شوند | اینترنت و دریافت اولیه Docker Images و Spark Packages، سپس لاگ `spark-cdc` |
| داشبورد خطای 404 یا صفحه خالی دارد | وجود `output/dashboard.html`؛ بررسی `output/daily_sales.csv` و لاگ Spark |
| Monitoring وضعیت `unhealthy` نشان می‌دهد | محتوای `output/monitoring/status.json` و سالم بودن سه Check |
| داده پس از Restart درست بازسازی نمی‌شود | سلامت Kafka Volume، Checkpoint و Catalog؛ بدون حذف داده‌ها و بدون Reset کورکورانه بررسی کن |
| بعد از UPDATE گزارش عوض نمی‌شود | وضعیت Connector، لاگ Spark و زمان آخرین تولید فایل خروجی؛ Refresh مرورگر |

**هشدار:** دستور `docker compose down -v` داده‌های Volume محلی را حذف می‌کند. در اجرای نمایشی به آن نیاز نداری و نباید بدون بررسی استفاده شود.

## 8. چک‌لیست ارائه به مدیر

- [ ] مجوز نصب Docker و اجرای Container روی لپ‌تاپ وجود دارد.
- [ ] Git، Python و Docker Engine فعال‌اند؛ اینترنت برای دریافت اولیه Imageها در دسترس است.
- [ ] شاخه `feat/phase-3-observability` انتخاب شده است (نه `main`).
- [ ] `.env` فقط برای محیط محلی Demo ایجاد شده است.
- [ ] سرویس‌ها شروع شده‌اند و وضعیت Debezium و Spark بررسی شده.
- [ ] فایل Gold و Dashboard واقعاً تولید شده‌اند؛ **صرفاً روشن بودن Container کافی نیست**.
- [ ] مبلغ اولیه 730.50 در گزارش دیده می‌شود؛ سپس UPDATE سفارش آزمایشی اجرا و تغییر مورد انتظار بررسی می‌شود.
- [ ] در صورت مشکل، لاگ‌ها و وضعیت مانیتورینگ بررسی می‌شوند؛ هیچ Volume یا Checkpoint حذف نمی‌شود.

---

## مستندات فنی بیشتر

برای اینکه README سریع خوانده شود، توضیحات تخصصی‌تر اینجا نگهداری شده‌اند:

- [CDC + Kafka + Spark Streaming — Phase 2](docs/phase2-cdc.md)
- [Monitoring + Alerting — Phase 3](docs/phase3-monitoring.md)

**👇 بخش آخر مخصوص اجرای سریع روی لپ‌تاپ دیگر است. تمام دستورهای قبلی انتقال و اجرای پروژه عمداً اینجا نگه داشته شده‌اند.**

---

## Windows demo


این راهنما برای اجرای آزمایشی فاز سوم روی لپ‌تاپ دیگری (مثلاً سیستم مدیر یا رئیس) است. همه دستورات زیر را در **PowerShell** اجرا کنید. پروژه با داده‌های نمونه کار می‌کند و نباید به سیستم یا اطلاعات واقعی شرکت متصل شود.

### 1. Prerequisites

قبل از شروع، این موارد را روی لپ‌تاپ بررسی یا با مجوز شرکت نصب کنید:

- [Git for Windows](https://git-scm.com/downloads/win) برای دریافت پروژه.
- [Python](https://www.python.org/downloads/windows/) نسخه **3.10+** برای اجرای اسکریپت‌ها.
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) همراه **Docker Compose v2** برای اجرای PostgreSQL، Kafka، Debezium، Spark و Object Storage.
- Docker Engine باید روشن باشد. در ویندوز، تنظیمات **WSL2** و **Virtualization** هم ممکن است لازم باشند.
- حدود **16 GB RAM** توصیه می‌شود (به‌خصوص برای Kafka و Spark). برای دریافت اولیه Docker Images و Spark Packages اینترنت لازم است.

برای بررسی پیش‌نیازها:

```powershell
git --version
python --version
docker --version
docker compose version
docker info
```

اگر `docker info` خطا داد، ابتدا Docker Desktop را باز کنید و وضعیت Docker Engine را بررسی کنید.

### 2. Clone and checkout the Phase 3 branch

```powershell
Set-Location $HOME
git clone https://github.com/Amirmahdimtz/Lake-House.git
Set-Location Lake-House
git switch feat/phase-3-observability
```

**Important:** فاز سوم هنوز روی `main` ادغام نشده؛ پس انتخاب شاخه `feat/phase-3-observability` ضروری است.

### 3. Local configuration

```powershell
if (-not (Test-Path .env)) {
    Copy-Item .env.example .env
}
```

فایل `.env` فقط برای تنظیمات محلی است؛ رمزهای نمونه را برای محیط واقعی استفاده نکنید و این فایل را در Git ثبت نکنید.

### 4. Start the CDC pipeline

با Docker Desktop فعال:

```powershell
python scripts/run_cdc.py start
python scripts/run_cdc.py status
```

اسکریپت سرویس‌های اصلی، Kafka و Debezium را راه‌اندازی و Spark Streaming را شروع می‌کند. خروجی این دستور به معنی تضمین موفقیت کل پردازش داده‌ها نیست؛ وضعیت تست و فایل گزارش را هم بررسی کنید.

### 5. Check monitoring and the dashboard

```powershell
python scripts/monitor_pipeline.py
```

بعد از اینکه گزارش Gold واقعاً تولید شد، آدرس زیر را **روی همان لپ‌تاپ** در مرورگر باز کنید:

**http://localhost:8501/dashboard.html**

خروجی‌های Monitoring در `output/monitoring/status.json` و `output/monitoring/alerts.jsonl` ذخیره می‌شوند.

برای پایش پیوسته در یک پنجره جدا:

```powershell
python scripts/monitor_pipeline.py --watch --interval-seconds 30
```

### 6. Demo: change an order and inspect the result

با داده‌های نمونه، سفارش `101` در ابتدا مبلغ `120.00` دارد. بعد از آماده‌شدن Snapshot و گزارش اولیه، این دستور را اجرا کنید:

```powershell
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc exec postgres psql -U lakehouse -d lakehouse -c "UPDATE public.orders SET amount = 250.00 WHERE order_id = 101;"
```

اگر هیچ تغییر دیگری در داده‌های نمونه ایجاد نشده باشد و مسیر CDC درست کار کند، مجموع فروش پرداخت‌شده باید از **730.50** به **860.50** برسد. بعد از پردازش Micro-batch جدید، صفحه داشبورد را Refresh کنید.

برای دیدن خطاهای Spark:

```powershell
docker compose -f docker-compose.yml -f docker-compose.cdc.yml --profile cdc logs --tail=100 spark-cdc
```

### 7. Stop the optional CDC services

```powershell
python scripts/run_cdc.py stop
```

این دستور سرویس‌های CDC را متوقف می‌کند و عمداً Volumeها را پاک نمی‌کند. برای پاک‌کردن داده‌ها، بدون بررسی اثر دستورهای حذف Volume اقدام نکنید.

### Demo limitations

**این پروژه هنوز یک نمونه آموزشی است، نه یک سرویس Production تأییدشده.** تست‌های Python و اعتبارسنجی Compose موفق شده‌اند، اما تست یکپارچه قبلی Snapshot اولیه شکست خورده بود و اجرای کامل فاز دوم/سوم هنوز نیازمند تأیید است. پیش از ارائه، همین مراحل را روی سیستم شخصی آزمایش کنید و برای مشکلات احتمالی زمان در نظر بگیرید.

همچنین فاز اول Batch را هم‌زمان با Streaming فاز دوم اجرا نکنید؛ هر دو ممکن است جدول‌های Silver و Gold یکسان را تغییر دهند.
