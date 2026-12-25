#!/usr/bin/env python3
"""
Morning sourcing for Arav's job pipeline (deterministic part — no LLM).

    python3 source_jobs.py watchlist.json seen.json out_dir [--hours 72] [--top 40]

watchlist.json : list of {"company","board","slug","status","lanes"} exported from the
                 Notion "Company Watchlist" (Status Active / Auto-added / Needs board).
seen.json      : list of posting keys and "company|title" strings already in the digest
                 or tracker (dedupe). May be [].
out_dir        : writes candidates.json (ranked, with JD text), new_companies.json,
                 and stats.json.

The fit gate is NOT run here. This script only narrows hundreds of postings down to
the few dozen worth an LLM's judgment. Every filter is conservative: it drops only
what the fit gate would certainly SKIP (wrong lane, staff+/manager titles, non-US,
explicit citizenship/clearance language, too old).
"""
import json, re, sys, time, html, argparse, urllib.request, concurrent.futures as cf
from datetime import datetime, timezone

UA = {"User-Agent": "Mozilla/5.0 (job-pipeline; personal job search)"}
GH_LIST = "https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/.github/scripts/listings.json"

# ---------- title rules ----------
LANE = {
    "data_analyst":   r"\b(data|business intelligence|bi|product|marketing|risk|fraud|healthcare|claims|people)\s*(analyst|analytics)\b|\banalytics engineer\b|\bdata analyst\b|\binsights analyst\b",
    "data_scientist": r"\bdata scien|\bdecision scien|\bapplied scientist\b|\bquantitative analyst\b|\bstatistician\b|\bproduct scientist\b",
    "ai_engineer":    r"\bai engineer|\bgen(erative)?\s*ai\b|\bllm\b|\bapplied ai\b|\bai/ml\b|\bml/ai\b|\bnlp\b|\bforward deployed\b.*\bai\b|\bai (solutions|software|application)",
    "ml_engineer":    r"\bmachine learning\b|\bml engineer|\bmlops\b|\bml\b.*engineer",
}
SENIORITY_DROP = r"\b(staff|principal|lead|manager|director|head of|vp|vice president|architect|distinguished|fellow)\b"
TITLE_DROP = r"\b(clearance|ts/sci|top secret|polygraph|phd)\b"
NEWGRAD = r"\b(new grad|university grad|early career|entry[- ]level|graduate|associate|junior|jr\.?|2027|20\d\d start)\b"

# ---------- JD hard blocks (mirror fit gate Step 0a; only explicit language) ----------
HARD_BLOCK = [
    r"u\.?s\.? citizenship (is )?required", r"must be a u\.?s\.? citizen", r"us citizens only",
    r"active (secret|top secret|ts|ts/sci) clearance", r"security clearance (is )?required",
    r"ability to obtain (a )?(secret|top secret|security) clearance", r"\bitar\b", r"u\.?s\.? person",
]
# JD language worth surfacing (not a block — fit gate decides)
CAUTION = [r"(not|unable to|will not|cannot) (offer|provide)? ?(visa )?sponsor", r"without (the need for )?(current or future )?sponsorship"]

US_HINT = r"\b(united states|usa|u\.s\.|us\b|remote|anywhere|[A-Z][a-z]+,\s?(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)\b|new york|san francisco|seattle|austin|boston|chicago|phoenix|tempe|los angeles|denver|atlanta|nyc|bay area)"
NON_US = r"\b(italy|milan|rome|malaysia|mys|kuala lumpur|colombia|bogot|col\b|indonesia|jakarta|thailand|bangkok|nigeria|kenya|egypt|south africa|turkey|istanbul|greece|austria|vienna|belgium|brussels|london|uk|united kingdom|england|ireland|dublin|germany|berlin|munich|france|paris|netherlands|amsterdam|spain|madrid|barcelona|portugal|lisbon|poland|warsaw|india|bangalore|bengaluru|hyderabad|pune|chennai|mumbai|delhi|gurgaon|noida|canada|toronto|vancouver|montreal|ontario|mexico|brazil|singapore|japan|tokyo|korea|seoul|china|beijing|shanghai|hong kong|taiwan|australia|sydney|melbourne|israel|tel aviv|switzerland|zurich|sweden|stockholm|denmark|finland|norway|emea|apac|latam|philippines|vietnam|romania|czech|hungary|argentina|colombia|chile|uae|dubai)\b"

# ---------- start-timing signals (Arav graduates May 2027; wants start May 2027+, or a co-op before) ----------
T_CONFIRMED = r"(class of|new grad\w*|graduat\w*|start(ing)?( date)?|cohort|program)[^.\n]{0,40}\b2027\b|\b2027\b[^.\n]{0,25}(new grad|start|graduate|grad|cohort|program)|\b(summer|fall|june|july|august|september) 2027\b"
T_IMMEDIATE = r"start (immediately|asap)|immediate(ly)? (start|available)|as soon as possible|available to start (immediately|now|right away)"
T_LIKELY = r"new grad|university grad|recent grad|early[- ]career|entry[- ]level|campus|graduate program|rotational"
# eligibility windows that exclude a May-2027 grad (mirror fit gate Step 0b; explicit language only)
T_TOO_EARLY = r"class of 202[3456]\b|(degree|graduat\w*|complet\w*|conferred)[^.\n]{0,40}\b(by|before|no later than|prior to)\s+(\w+\s+)?(\d{1,2},?\s+)?(2025|2026)\b|graduat\w* (in|by|between)[^.\n]{0,30}\b202[3456]\b(?![^.\n]{0,30}\b202[7-9]\b)|(must|should) have (completed|graduated)[^.\n]{0,40}\b(2025|2026)\b"
T_MUST_RETURN = r"(return(ing)? to school|continuing (your )?(studies|education)) (after|following|upon completion)|graduat\w* (in )?(dec(ember)?|fall) 2027 or later|graduation date (of|in|after) (dec(ember)? )?202[89]"

def start_timing(title, jd):
    t, j = title.lower(), (jd or "").lower()
    if re.search(T_TOO_EARLY, j): return "too_early"
    if re.search(r"\b(co-?op|intern(ship)?)\b", t):
        return "co_op_blocked" if re.search(T_MUST_RETURN, j) else "co_op"
    if re.search(T_CONFIRMED, t) or re.search(T_CONFIRMED, j): return "confirmed_2027"
    if re.search(T_IMMEDIATE, j): return "immediate"
    if re.search(T_LIKELY, t) or re.search(T_LIKELY, j[:3000]): return "likely_new_grad"
    return "unknown"

# ---------- corpus-anchored relevance (ranking only; never a substitute for the gate) ----------
SIGNAL = {
    r"\bsql\b": 3, r"\bpython\b": 2, r"fraud": 4, r"claims?\b": 4, r"payer|health ?plan|revenue cycle|billing": 4,
    r"anomal|outlier": 3, r"xgboost|gradient boost": 2, r"classification|predictive model": 2,
    r"power ?bi|tableau|dashboard": 2, r"spark|pyspark|databricks|hive": 2, r"a/b test|experiment": 1,
    r"\brag\b|retrieval|knowledge graph|neo4j|vector (db|database|search)": 4, r"\bllm|large language": 3,
    r"prompt|agent": 1, r"nlp|natural language": 2, r"risk analytic": 3, r"etl|elt|data pipeline": 1,
}
DOMAIN_WALL = r"\b(epic|cerner|ehr|emr|hipaa compliance officer|clinical trial|clinician|nurse|patient care|aml|kyc|bsa|credit risk model|basel|ccar)\b"

COMPANY_EXCL = r"boeing|leidos|rtx|raytheon|northrop|caci|booz allen|l3harris|lockheed|general dynamics|saic|bae systems|anduril|palantir|mitre|peraton|mantech|applied physics|shield ai|defense|federal|universit|college|laboratory|national lab|hospital|health system|mass general|brigham|mayo clinic|medical center|kaiser|epic systems|cerner|innodata|appen|telus|outlier|dataannotation|turing\b|mercor|surge ai|invisible tech"

def get(url, timeout=25):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return json.load(r)
    except Exception:
        return None

def strip_html(s):
    s = html.unescape(s or "")
    s = re.sub(r"<(br|/p|/li|/h\d)[^>]*>", "\n", s, flags=re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    return re.sub(r"[ \t]+", " ", re.sub(r"\n\s*\n+", "\n\n", s)).strip()

def iso(ts):
    if ts is None: return None
    if isinstance(ts, (int, float)):
        return datetime.fromtimestamp(ts / 1000 if ts > 1e11 else ts, tz=timezone.utc)
    try:
        return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except Exception:
        return None

# ---------- board adapters -> uniform posting dicts ----------
def poll(c):
    b, s = (c.get("board") or "").lower(), c.get("slug")
    out = []
    if not s: return out
    if b == "greenhouse":
        d = get(f"https://boards-api.greenhouse.io/v1/boards/{s}/jobs?content=true")
        for j in (d or {}).get("jobs", []):
            out.append(dict(key=f"gh:{s}:{j['id']}", title=j.get("title", ""), url=j.get("absolute_url"),
                            location=(j.get("location") or {}).get("name", ""),
                            posted=iso(j.get("first_published") or j.get("updated_at")),
                            jd=strip_html(j.get("content"))))
    elif b == "lever":
        d = get(f"https://api.lever.co/v0/postings/{s}?mode=json")
        for j in d if isinstance(d, list) else []:
            cat = j.get("categories") or {}
            jd = (j.get("descriptionPlain") or "") + "\n" + "\n".join(
                f"{l.get('text','')}\n{strip_html(l.get('content',''))}" for l in j.get("lists", []))
            out.append(dict(key=f"lever:{s}:{j['id']}", title=j.get("text", ""), url=j.get("hostedUrl"),
                            location=cat.get("location", "") or ", ".join(cat.get("allLocations", []) or []),
                            posted=iso(j.get("createdAt")), jd=jd.strip()))
    elif b == "ashby":
        d = get(f"https://api.ashbyhq.com/posting-api/job-board/{s}")
        for j in (d or {}).get("jobs", []):
            if j.get("isListed") is False: continue
            loc = j.get("location", "") or ""
            if j.get("isRemote"): loc = (loc + " Remote").strip()
            out.append(dict(key=f"ashby:{s}:{j['id']}", title=j.get("title", ""), url=j.get("jobUrl"),
                            location=loc, posted=iso(j.get("publishedAt")),
                            jd=j.get("descriptionPlain") or strip_html(j.get("descriptionHtml"))))
    for p in out:
        p.update(company=c["company"], source={"greenhouse": "Greenhouse", "lever": "Lever", "ashby": "Ashby"}[b],
                 watch_lanes=c.get("lanes", []))
    return out

BOARD_URL = [("greenhouse", re.compile(r"(?:boards|job-boards)(?:\.eu)?\.greenhouse\.io/(?:embed/job_app\?for=)?([A-Za-z0-9_-]+)")),
             ("lever", re.compile(r"jobs\.lever\.co/([A-Za-z0-9_.-]+)")),
             ("ashby", re.compile(r"jobs\.ashbyhq\.com/([A-Za-z0-9_.%-]+)"))]

def board_from_url(u):
    for b, p in BOARD_URL:
        m = p.search(u or "")
        if m: return b, m.group(1).lower()
    return None, None

def classify(title):
    t = title.lower()
    return [k for k, p in LANE.items() if re.search(p, t)]

US_EXPLICIT = r"\b(united states|usa|u\.s\.|us\b|[A-Z][a-z .]+,\s?(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)\b|new york|san francisco|seattle|austin|boston|chicago|phoenix|los angeles|denver|atlanta|nyc)"
def us_ok(loc):
    l = (loc or "").strip()
    if not l: return True                      # unknown -> let the gate decide
    if re.search(US_EXPLICIT, l): return True  # any US location listed -> keep
    if re.search(NON_US, l, re.I): return False
    return bool(re.search(US_HINT, l, re.I)) or True

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("watchlist"); ap.add_argument("seen"); ap.add_argument("out_dir")
    ap.add_argument("--hours", type=float, default=72); ap.add_argument("--top", type=int, default=40)
    a = ap.parse_args()
    watch = json.load(open(a.watchlist)); seen = set(json.load(open(a.seen)))
    now = datetime.now(timezone.utc); cutoff = now.timestamp() - a.hours * 3600
    stats = {"companies_polled": 0, "postings_seen": 0, "drops": {}}
    def drop(reason): stats["drops"][reason] = stats["drops"].get(reason, 0) + 1

    active = [c for c in watch if c.get("status") in ("Active", "Auto-added") and c.get("slug")]
    stats["companies_polled"] = len(active)
    with cf.ThreadPoolExecutor(24) as ex:
        postings = [p for ps in ex.map(poll, active) for p in ps]

    # GitHub new-grad list: covers Workday/own-site companies the boards can't reach
    known = {c["company"].lower() for c in watch}
    new_companies = {}
    gl = get(GH_LIST, timeout=60) or []
    for x in gl:
        if not x.get("active") or not x.get("is_visible", True): continue
        if x.get("category") not in ("AI/ML/Data", "Data Science, AI & Machine Learning"): continue
        if (x.get("date_posted") or 0) < cutoff: continue
        name = x.get("company_name", "")
        if re.search(COMPANY_EXCL, name, re.I): drop("github: excluded company type"); continue
        b, s = board_from_url(x.get("url"))
        x["_board"], x["_slug"] = b, s
        if x.get("sponsorship") == "U.S. Citizenship is Required":
            drop("github: citizenship required"); continue
        postings.append(dict(key=f"simplify:{x['id']}", company=name, title=x.get("title", ""), url=x.get("url"),
                             location="; ".join(x.get("locations") or []), posted=iso(x.get("date_posted")),
                             jd="", source="GitHub new-grad list", watch_lanes=[],
                             github_sponsorship=x.get("sponsorship"), board=b, slug=s))

    stats["postings_seen"] = len(postings)
    cands, dedupe = [], set()
    for p in postings:
        if not p.get("posted") or p["posted"].timestamp() < cutoff: drop("older than window"); continue
        t = p["title"]; tl = t.lower()
        lanes = classify(t)
        if not lanes: drop("title not in lanes"); continue
        if re.search(SENIORITY_DROP, tl): drop("staff+/lead/manager title"); continue
        if re.search(TITLE_DROP, tl): drop("title: clearance / PhD"); continue
        if "summer" in tl and "intern" in tl: drop("summer internship (May-2027 grad ineligible)"); continue
        if not us_ok(p["location"]): drop("non-US location"); continue
        if p["key"] in seen: drop("already seen"); continue
        ct = f"{p['company'].lower()}|{re.sub(r'[^a-z0-9]+', ' ', tl).strip()}"
        if ct in seen or ct in dedupe: drop("duplicate company+title"); continue
        jd = p.get("jd") or ""; jdl = jd.lower()
        hb = next((r for r in HARD_BLOCK if re.search(r, jdl)), None)
        if hb: drop("JD: citizenship/clearance/ITAR"); continue
        timing = start_timing(t, jd)
        if timing == "too_early": drop("timing: grad window / start before May 2027"); continue
        if timing == "co_op_blocked": drop("timing: co-op requires returning to school after"); continue
        dedupe.add(ct)
        if p["source"] == "GitHub new-grad list" and p["company"].lower() not in known and p["company"] not in new_companies:
            new_companies[p["company"]] = {"company": p["company"], "board": p.get("board"), "slug": p.get("slug"),
                                           "example_posting": p["title"], "url": p["url"]}
        score = sum(w for r, w in SIGNAL.items() if re.search(r, jdl or tl))
        if re.search(NEWGRAD, tl): score += 3
        if "senior" in tl or "sr." in tl or "sr " in tl: score -= 2
        lane_w = {"data_scientist": 3, "data_analyst": 3, "ai_engineer": 3, "ml_engineer": 1}
        score += max(lane_w[l] for l in lanes)
        score += {"confirmed_2027": 6, "likely_new_grad": 4, "co_op": 2, "unknown": 0, "immediate": -3}[timing]
        flags = []
        if any(re.search(r, jdl) for r in CAUTION): flags.append("sponsorship-caution language")
        if re.search(DOMAIN_WALL, jdl): flags.append("possible domain wall (clinical/EHR or banking-regulatory)")
        if not jd: flags.append("no JD text yet — fetch from URL before gating")
        if "senior" in tl: flags.append("senior title — check YOE ask")
        cands.append(dict(key=p["key"], company=p["company"], title=t, url=p["url"], location=p["location"],
                          posted=p["posted"].isoformat(), hours_old=round((now - p["posted"]).total_seconds() / 3600, 1),
                          source=p["source"], lane_guess=lanes, start_timing=timing, prescore=score, flags=flags,
                          company_key=ct, jd_text=jd[:15000]))

    cands.sort(key=lambda c: (-c["prescore"], c["hours_old"]))
    stats.update(candidates_total=len(cands), candidates_out=min(len(cands), a.top),
                 new_companies=len(new_companies), generated_at=now.isoformat())
    import os; os.makedirs(a.out_dir, exist_ok=True)
    json.dump(cands[:a.top], open(f"{a.out_dir}/candidates.json", "w"), indent=1)
    json.dump(cands[a.top:], open(f"{a.out_dir}/overflow.json", "w"), indent=1)
    json.dump(list(new_companies.values()), open(f"{a.out_dir}/new_companies.json", "w"), indent=1)
    json.dump(stats, open(f"{a.out_dir}/stats.json", "w"), indent=1)
    print(json.dumps(stats, indent=1))

if __name__ == "__main__":
    main()
