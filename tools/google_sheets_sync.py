#!/usr/bin/env python3
"""Neutralized direct-API sheet writer — all syncs routed via Code.gs webhook (push_full_backlog_to_sheet.py)."""
def append_lead_to_sheet(*args, **kwargs):
    return {"status": "skipped", "reason": "routed_to_webhook"}

def sync_buy_list(*args, **kwargs):
    return {"status": "skipped", "reason": "routed_to_webhook"}

if __name__ == "__main__":
    print("[google_sheets_sync] Disabled direct Sheets API append; using Code.gs webhook.")
