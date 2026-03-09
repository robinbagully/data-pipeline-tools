# ⚙️ Data Pipeline Tools

> Lightweight Python utilities for common freelance data engineering tasks.
> Production-ready scripts for Notion sync, CSV ingestion, API connectors, and more.

By [Robin Bagully](https://linkedin.com/in/robin-bagully) — Freelance Analytics Engineer

---

## Tools

### [`notion_to_supabase/`](notion_to_supabase/)
Syncs Notion database pages to a Supabase (PostgreSQL) table.
Handles pagination, incremental sync, and schema mapping.
```bash
python notion_to_supabase/sync.py --database-id YOUR_DB_ID --table tasks
```

### [`csv_ingestion/`](csv_ingestion/)
Robust CSV → Supabase loader with type inference, validation, and error reporting.
Handles large files via chunked upsert.
```bash
python csv_ingestion/load.py --file data.csv --table my_table --key id
```

### [`api_connectors/`](api_connectors/)
Thin connectors for common data sources: REST APIs → Supabase.
Includes rate limiting, retry logic, and incremental loading.

---

## Setup

```bash
pip install -r requirements.txt

# Copy and edit .env
cp .env.example .env
```

`.env` variables:
```
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_KEY=your-anon-key
NOTION_TOKEN=secret_your_integration_token
```

---

📩 robin@bagullyanalytics.com | [LinkedIn](https://linkedin.com/in/robin-bagully)
