#!/usr/bin/env python3
"""
Hourly "apply now" alerts for Arav's job pipeline. No LLM, no Claude tokens.

1. Load the Company Watchlist (Notion API if NOTION_TOKEN is set, else watchlist.json).
2. Run source_jobs.py with a short window (default 3 hours) so only fresh postings pass.
3. Send each new posting above ALERT_MIN_PRESCORE to Telegram, once.
4. Remember what was alerted in state/alerted.json (kept between runs by the workflow cache).

Env: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID (required)
     NOTION_TOKEN (optional), WATCHLIST_DS (Notion data source id)
     ALERT_HOURS (default 3), ALERT_MIN_PRESCORE (default 10), DRY_RUN=1 to print instead of send
"""
import json, os, subprocess, sys, urllib.request, html

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state", "alerted.json")
DS = os.environ.get("WATCHLIST_DS", "bdbd8bb4-85fb-480f-9517-53a05b0845ae")


def http_json(url, data=None, headers=None):
    req = urllib.request.Request(url, data=json.dumps(data).encode() if data is not None else None,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def notion_watchlist(token):
    """Read every watchlist row through the Notion API (data sources endpoint)."""
    rows, cursor = [], None
    hdr = {"Authorization": f"Bearer {token}", "Notion-Version": "2025-09-03"}
    while True:
        body = {"page_size": 100, **({"start_cursor": cursor} if cursor else {})}
        d = http_json(f"https://api.notion.com/v1/data_sources/{DS}/query", body, hdr)
        for pg in d.get("results", []):
            p = pg.get("properties", {})
            txt = lambda k: "".join(t.get("plain_text", "") for t in (p.get(k, {}).get("title") or p.get(k, {}).get("rich_text") or []))
            sel = lambda k: ((p.get(k, {}) or {}).get("select") or {}).get("name", "")
            rows.append({
                "company": txt("Company"),
                "board": sel("Board").lower(),
                "slug": txt("Slug").strip(),
                "status": sel("Status"),
                "lanes": [o["name"] for o in (p.get("Lanes", {}).get("multi_select") or [])],
                "dream": bool(p.get("Dream Company", {}).get("checkbox")),
            })
        if not d.get("has_more"):
            return rows
        cursor = d.get("next_cursor")


def load_watchlist():
    tok = os.environ.get("NOTION_TOKEN")
    if tok:
        try:
            return notion_watchlist(tok)
        except Exception as e:
            print(f"Notion read failed ({e}); falling back to watchlist.json", file=sys.stderr)
    return json.load(open(os.path.join(HERE, "watchlist.json")))


def send(text):
    if os.environ.get("DRY_RUN"):
        print(text, "\n---")
        return
    tok, chat = os.environ["TELEGRAM_BOT_TOKEN"], os.environ["TELEGRAM_CHAT_ID"]
    http_json(f"https://api.telegram.org/bot{tok}/sendMessage",
              {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True})


def fmt(c, dream):
    e = html.escape
    star = "⭐ " if dream else ""
    lines = [f"{star}<b>{e(c['title'])}</b> @ {e(c['company'])}",
             f"{e(c['location'] or 'location n/a')} · {c['hours_old']}h old · prescore {c['prescore']}",
             f"Lane: {', '.join(c['lane_guess'])} · Start: {c['start_timing']}"]
    if c["flags"]:
        lines.append("⚠️ " + e("; ".join(c["flags"])))
    lines.append(f'<a href="{e(c["url"] or "")}">Open posting</a>')
    return "\n".join(lines)


def main():
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    alerted = set(json.load(open(STATE))) if os.path.exists(STATE) else set()
    watch = load_watchlist()
    dream = {w["company"].lower() for w in watch if w.get("dream")}
    tmp = os.path.join(HERE, "tmp"); os.makedirs(tmp, exist_ok=True)
    json.dump(watch, open(f"{tmp}/watchlist.json", "w"))
    json.dump(sorted(alerted), open(f"{tmp}/seen.json", "w"))

    hours = os.environ.get("ALERT_HOURS", "3")
    subprocess.run([sys.executable, os.path.join(HERE, "source_jobs.py"), f"{tmp}/watchlist.json",
                    f"{tmp}/seen.json", f"{tmp}/out", "--hours", hours, "--top", "200"],
                   check=True, stdout=subprocess.DEVNULL)
    cands = json.load(open(f"{tmp}/out/candidates.json"))

    min_score = int(os.environ.get("ALERT_MIN_PRESCORE", "10"))
    hits = [c for c in cands if c["key"] not in alerted and c["company_key"] not in alerted
            and (c["prescore"] >= min_score or c["company"].lower() in dream)]
    hits.sort(key=lambda c: (c["company"].lower() not in dream, -c["prescore"], c["hours_old"]))

    if hits:
        msgs = [fmt(c, c["company"].lower() in dream) for c in hits[:15]]
        head = f"🔔 <b>{len(hits)} fresh posting(s) — apply now</b>"
        chunk = head
        for m in msgs:
            if len(chunk) + len(m) > 3800:
                send(chunk); chunk = ""
            chunk += "\n\n" + m
        send(chunk.strip())
    for c in hits:
        alerted.update([c["key"], c["company_key"]])
    json.dump(sorted(alerted), open(STATE, "w"))
    print(f"candidates={len(cands)} alerted_now={len(hits)} remembered={len(alerted)}")


if __name__ == "__main__":
    main()
