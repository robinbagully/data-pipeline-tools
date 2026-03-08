"""
notion_to_supabase/sync.py
--------------------------
Syncs a Notion database to a Supabase table.

Features:
- Full and incremental sync (via last_edited_time)
- Automatic property type mapping (text, number, select, date, checkbox, relation)
- Chunked upsert to handle large databases
- Dry-run mode for safe testing
- Detailed logging

Usage:
    python sync.py --database-id abc123 --table tasks
    python sync.py --database-id abc123 --table tasks --incremental
    python sync.py --database-id abc123 --table tasks --dry-run

Requirements:
    pip install requests supabase python-dotenv
"""

import os
import json
import logging
import argparse
from datetime import datetime, timezone
from typing import Any

import requests
from dotenv import load_dotenv
from supabase import create_client, Client

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

NOTION_VERSION = "2022-06-28"
CHUNK_SIZE = 100  # rows per upsert batch


# ── NOTION CLIENT ─────────────────────────────────────────────────────────────

class NotionClient:
    def __init__(self, token: str):
        self.base_url = "https://api.notion.com/v1"
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Notion-Version": NOTION_VERSION,
            "Content-Type": "application/json",
        }

    def query_database(
        self,
        database_id: str,
        filter_payload: dict | None = None,
        page_size: int = 100,
    ) -> list[dict]:
        """Fetch all pages from a Notion database, handling pagination."""
        pages = []
        has_more = True
        start_cursor = None

        while has_more:
            payload: dict[str, Any] = {"page_size": page_size}
            if start_cursor:
                payload["start_cursor"] = start_cursor
            if filter_payload:
                payload["filter"] = filter_payload

            resp = requests.post(
                f"{self.base_url}/databases/{database_id}/query",
                headers=self.headers,
                json=payload,
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()

            pages.extend(data.get("results", []))
            has_more = data.get("has_more", False)
            start_cursor = data.get("next_cursor")

            log.info(f"  Fetched {len(pages)} pages so far...")

        return pages


# ── PROPERTY MAPPING ──────────────────────────────────────────────────────────

def extract_property_value(prop: dict) -> Any:
    """
    Extracts a clean Python value from a Notion property object.
    Returns None for unsupported types rather than raising.
    """
    prop_type = prop.get("type")

    if prop_type == "title":
        items = prop.get("title", [])
        return items[0]["plain_text"] if items else None

    elif prop_type == "rich_text":
        items = prop.get("rich_text", [])
        return " ".join(i["plain_text"] for i in items) if items else None

    elif prop_type == "number":
        return prop.get("number")

    elif prop_type == "select":
        sel = prop.get("select")
        return sel["name"] if sel else None

    elif prop_type == "multi_select":
        return [s["name"] for s in prop.get("multi_select", [])]

    elif prop_type == "date":
        date_obj = prop.get("date")
        if not date_obj:
            return None
        return date_obj.get("start")  # ISO date string

    elif prop_type == "checkbox":
        return prop.get("checkbox", False)

    elif prop_type == "url":
        return prop.get("url")

    elif prop_type == "email":
        return prop.get("email")

    elif prop_type == "phone_number":
        return prop.get("phone_number")

    elif prop_type == "relation":
        return [r["id"] for r in prop.get("relation", [])]

    elif prop_type == "formula":
        formula = prop.get("formula", {})
        ftype = formula.get("type")
        return formula.get(ftype)

    elif prop_type == "status":
        status = prop.get("status")
        return status["name"] if status else None

    else:
        log.debug(f"Unhandled property type: {prop_type}")
        return None


def page_to_row(page: dict) -> dict:
    """Convert a raw Notion page object to a flat dict for Supabase."""
    row = {
        "notion_id": page["id"],
        "notion_created_time": page["created_time"],
        "notion_last_edited_time": page["last_edited_time"],
        "notion_url": page["url"],
    }

    for prop_name, prop_value in page.get("properties", {}).items():
        # Normalize property name: lowercase, spaces → underscores
        key = prop_name.lower().replace(" ", "_").replace("-", "_")
        row[key] = extract_property_value(prop_value)

    return row


# ── SUPABASE UPSERT ───────────────────────────────────────────────────────────

def upsert_chunks(
    supabase: Client,
    table: str,
    rows: list[dict],
    chunk_size: int = CHUNK_SIZE,
    dry_run: bool = False,
) -> tuple[int, int]:
    """
    Upserts rows to Supabase in chunks.
    Returns (success_count, error_count).
    """
    success, errors = 0, 0

    for i in range(0, len(rows), chunk_size):
        chunk = rows[i : i + chunk_size]

        if dry_run:
            log.info(f"  [DRY RUN] Would upsert {len(chunk)} rows to {table}")
            success += len(chunk)
            continue

        try:
            result = (
                supabase.table(table)
                .upsert(chunk, on_conflict="notion_id")
                .execute()
            )
            success += len(chunk)
            log.info(f"  Upserted chunk {i//chunk_size + 1}: {len(chunk)} rows")
        except Exception as e:
            log.error(f"  Upsert error on chunk {i//chunk_size + 1}: {e}")
            errors += len(chunk)

    return success, errors


# ── INCREMENTAL FILTER ────────────────────────────────────────────────────────

def get_last_sync_time(supabase: Client, table: str) -> str | None:
    """Fetch the most recent notion_last_edited_time from Supabase."""
    try:
        result = (
            supabase.table(table)
            .select("notion_last_edited_time")
            .order("notion_last_edited_time", desc=True)
            .limit(1)
            .execute()
        )
        if result.data:
            return result.data[0]["notion_last_edited_time"]
    except Exception as e:
        log.warning(f"Could not fetch last sync time: {e}")
    return None


# ── MAIN ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Sync Notion DB → Supabase table")
    parser.add_argument("--database-id", required=True, help="Notion database ID")
    parser.add_argument("--table",       required=True, help="Supabase table name")
    parser.add_argument("--incremental", action="store_true", help="Only sync recently edited pages")
    parser.add_argument("--dry-run",     action="store_true", help="Print what would be synced, don't write")
    args = parser.parse_args()

    notion_token  = os.environ["NOTION_TOKEN"]
    supabase_url  = os.environ["SUPABASE_URL"]
    supabase_key  = os.environ["SUPABASE_KEY"]

    notion   = NotionClient(notion_token)
    supabase = create_client(supabase_url, supabase_key)

    # Build filter for incremental sync
    filter_payload = None
    if args.incremental:
        last_sync = get_last_sync_time(supabase, args.table)
        if last_sync:
            log.info(f"Incremental sync from: {last_sync}")
            filter_payload = {
                "timestamp": "last_edited_time",
                "after": last_sync,
            }
        else:
            log.info("No previous sync found — running full sync")

    # Fetch from Notion
    log.info(f"Fetching pages from Notion database: {args.database_id}")
    pages = notion.query_database(args.database_id, filter_payload=filter_payload)
    log.info(f"Fetched {len(pages)} pages")

    if not pages:
        log.info("Nothing to sync.")
        return

    # Transform
    rows = [page_to_row(p) for p in pages]
    log.info(f"Transformed {len(rows)} rows")

    # Upsert
    log.info(f"Upserting to Supabase table: {args.table}")
    success, errors = upsert_chunks(supabase, args.table, rows, dry_run=args.dry_run)

    log.info(f"Done. ✅ {success} rows synced, ❌ {errors} errors")


if __name__ == "__main__":
    main()
