"""Cross-check analytics results (A4, A8, A8b, A9b) against public sources.

Usage (Ubuntu WSL, repo root; no token or login needed):

    python3 scripts/github_check.py > docs/data/github_check.txt

Uses about 20 of the 60 unauthenticated GitHub API requests per hour, 6 GitHub
search requests and a few Hacker News (Algolia) requests. Run it at most twice an hour.

Sections:
  1. GitHub repo metadata: does the repo still exist, created_at, current stars/forks.
     created_at close to the day GH Archive first saw a burst = repo made public then.
  2. Hacker News stories linking to the repo, posted from 2 days before to 1 day after
     the peak day found by A4/A8/A8b: an outside explanation for a one-day star burst.
     (Star timestamps per user would be more direct, but GitHub's stargazers API
     now requires login, so it is not used.)
  3. Issue-flood repos (A8 / A9b): issues created in the GH Archive window that are
     still on GitHub, how many have a comment, sample titles, and who commented.

GitHub numbers are as of the run date, not March 2025: deleted repos, issues removed
as spam, and un-starred repos are gone from the API but stay in GH Archive.
"""
import datetime as dt
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

GH = "https://api.github.com"
HN = "https://hn.algolia.com/api/v1/search"
UA = {"User-Agent": "bigdata-course-check"}

# repo, analysis, peak day in GH Archive, what GH Archive showed (jobs/analytics/results/*.txt)
REPOS = [
    ("microsoft/typescript-go", "A8b", "2025-03-11", "first big day; 4569 actors"),
    ("openai/openai-agents-python", "A8b", "2025-03-11", "first big day; 748 actors"),
    ("ai-dynamo/dynamo", "A8b", "2025-03-18", "first big day; 304 actors"),
    ("langmanus/langmanus", "A8b", "2025-03-18", "first big day; 712 actors"),
    ("othmerinqw/Solana_Trading_Mev-Bot", "A8b", "2025-03-18", "first big day; 231 actors, 1697 events"),
    ("camel-ai/owl", "A4", "2025-03-07", "2434 stars that day"),
    ("browser-use/browser-use", "A4", "2025-03-11", "1737 stars that day"),
    ("suitenumerique/docs", "A8", "2025-03-16", "2176 stars that day (z = 541)"),
    ("kern/filepizza", "A8", "2025-03-12", "558 stars that day (z = 299)"),
    ("ZachGoldberg/Startup-CTO-Handbook", "A8", "2025-03-12", "1197 stars that day (z = 117)"),
    ("ocrmypdf/OCRmyPDF", "A8", "2025-03-21", "1059 stars that day (z = 148)"),
    ("Devolutions/IronRDP", "A8", "2025-03-21", "326 stars that day (z = 145)"),
    ("vj013il/abyss-trader-pro", "A8", "2025-03-20", "200 stars, 0 forks, 0 pushes that day"),
    ("session-foundation/session-desktop", "A8/A9b", "2025-03-20", "983 issues opened that day; IRR72 = 0"),
    ("oxen-io/session-desktop-temp", "A8b/A9b", "2025-03-20", "1010 issues 03-03..20; IRR72 = 0"),
    ("Kas-tle/java2bedrock.sh", "A9b", None, "1302 issues 03-03..20, 389 openers; IRR72 = 0"),
    ("stackblitz/bolt.new", "A9b", None, "759 issues 03-03..20; IRR72 = 0.096"),
]

# repo, created range, IssuesEvent(opened) count in GH Archive for that range
ISSUE_RANGES = [
    ("session-foundation/session-desktop", "2025-03-20", "2025-03-20", 983),
    ("Kas-tle/java2bedrock.sh", "2025-03-03", "2025-03-20", 1302),
    ("stackblitz/bolt.new", "2025-03-03", "2025-03-20", 759),
]

calls = {"github": 0, "search": 0, "hn": 0}


def fetch(url, kind):
    calls[kind] += 1
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf8", "replace")[:200]
        if e.code in (403, 429) and "rate limit" in body.lower():
            sys.exit(f"rate limit hit ({calls}); rerun after an hour")
        return e.code, None


def hn_stories(repo, day):
    d = dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc)
    lo, hi = int((d - dt.timedelta(days=2)).timestamp()), int((d + dt.timedelta(days=2)).timestamp())
    q = urllib.parse.urlencode({"query": f"github.com/{repo}", "restrictSearchableAttributes": "url",
                                "tags": "story", "numericFilters": f"created_at_i>={lo},created_at_i<{hi}"})
    st, js = fetch(f"{HN}?{q}", "hn")
    hits = js["hits"] if st == 200 else []
    return sorted(hits, key=lambda h: -(h.get("points") or 0))


def gh_search(q):
    time.sleep(7)  # search API: 10 requests/minute without login
    st, js = fetch(f"{GH}/search/issues?per_page=5&q=" + urllib.parse.quote(q), "search")
    return (js["total_count"], js["items"]) if st == 200 else (None, [])


def main():
    print(f"# Cross-check of A4/A8/A8b/A9b, run {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC")
    print("# GitHub numbers are as of the run date (see docstring of scripts/github_check.py).\n")

    print("## 1. GitHub repo metadata")
    print(f"{'repo':36} {'from':8} {'status':6} {'created':10} {'stars':>7} {'forks':>6}  GH Archive (peak day)")
    for repo, src, day, claim in REPOS:
        st, js = fetch(f"{GH}/repos/{repo}", "github")
        if st == 200:
            print(f"{repo:36} {src:8} {'ok':6} {js['created_at'][:10]:10} {js['stargazers_count']:>7} "
                  f"{js['forks_count']:>6}  {day or '':10} {claim}")
        else:
            print(f"{repo:36} {src:8} {st!s:6} {'-':10} {'-':>7} {'-':>6}  {day or '':10} {claim}")

    print("\n## 2. Hacker News stories linking to the repo (peak day -2d .. +1d, UTC)")
    for repo, src, day, claim in REPOS:
        if not day:
            continue
        hits = hn_stories(repo, day)
        top = hits[0] if hits else None
        if top:
            print(f"{repo:36} peak {day}: {len(hits)} stor{'y' if len(hits) == 1 else 'ies'}; top "
                  f"{top['created_at'][:16]}Z, {top.get('points')} points: {top['title'][:70]}")
        else:
            print(f"{repo:36} peak {day}: no story")

    print("\n## 3. Issue-flood repos: issues still on GitHub (search API)")
    for repo, d1, d2, gha in ISSUE_RANGES:
        base = f"repo:{repo} is:issue created:{d1}..{d2}"
        total, items = gh_search(base)
        commented, _ = gh_search(base + " comments:>0")
        print(f"{repo}  created {d1}..{d2}: GH Archive {gha} opened; on GitHub now {total}, "
              f"with >=1 comment {commented}")
        for it in items[:3]:
            print(f"    #{it['number']} {it['title'][:60]!r} by {it['user']['login']}, {it['comments']} comment(s)")
        if items and items[0]["comments"]:
            st, cm = fetch(items[0]["comments_url"], "github")
            who = sorted({f"{c['user']['login']} ({c['user']['type']})" for c in (cm or [])})
            print(f"    commenters on #{items[0]['number']}: {', '.join(who)}")

    print(f"\n# requests: GitHub core {calls['github']}, GitHub search {calls['search']}, Hacker News {calls['hn']}")


if __name__ == "__main__":
    main()
