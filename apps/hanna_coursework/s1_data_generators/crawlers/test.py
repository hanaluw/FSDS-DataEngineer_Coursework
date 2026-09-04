# import re
# import time
# import requests
# from bs4 import BeautifulSoup
# from pathlib import Path
# import pandas as pd

# BASE_URL_TEST = "https://cafef.vn/smart-money.chn"
# ARTICLE_CSS   = "div.tlitem.box-category-item"
# CSV_PATH      = Path("~/Documents/FSDS/DE/coursework/hanna_coursework/data/cafef_urls.csv").expanduser()

# headers = {"User-Agent": "Mozilla/5.0"}

# # ── 1. Category ID ───────────────────────────────────────────────────────────
# print("=" * 55)
# print("TEST 1: get_category_id")
# resp = requests.get(BASE_URL_TEST, headers=headers, timeout=10)
# match = re.search(r'zoneid(\d+)', resp.text)
# if match:
#     category_id = int(match.group(1))
#     print(f"  OK  category_id = {category_id}")
# else:
#     print("  FAIL  Cannot find category_id — page structure may have changed")
#     category_id = None

# # ── 2. Page HTML & CSS selector ──────────────────────────────────────────────
# print("=" * 55)
# print("TEST 2: CSS selector  ->  article.d-flex")
# if category_id:
#     url = f"https://cafef.vn/timelinelist/{category_id}/1.chn"
#     print(f"  Fetching: {url}")
#     resp2 = requests.get(url, headers=headers, timeout=10)
#     soup = BeautifulSoup(resp2.text, "html.parser")

#     articles = soup.select(ARTICLE_CSS)
#     print(f"  Found {len(articles)} elements matching '{ARTICLE_CSS}'")

#     if articles:
#         # Show raw HTML of first match for inspection
#         print("\n  First element (truncated):")
#         print("  ", str(articles[0])[:300])
#     else:
#         print("\n  FAIL — selector returned nothing.")
#         print("  All <article> tags on the page:")
#         for tag in soup.find_all("article")[:5]:
#             print("   ", tag.get("class"), str(tag)[:100])
# else:
#     print("  SKIP (no category_id)")

# # ── 3. Check existing CSV size ───────────────────────────────────────────────
# print("=" * 55)
# print("TEST 3: Existing CSV / seen set")
# if CSV_PATH.exists():
#     df = pd.read_csv(CSV_PATH, usecols=["url"])
#     seen = set(df["url"].dropna().astype(str))
#     print(f"  {len(seen)} URLs already in CSV  ->  {CSV_PATH}")
# else:
#     seen = set()
#     print(f"  CSV not found at {CSV_PATH}  ->  seen is empty, fresh crawl")

# # ── 4. Overlap check ─────────────────────────────────────────────────────────
# print("=" * 55)
# print("TEST 4: Overlap — are page-1 URLs all already in CSV?")
# if category_id and seen:
#     from urllib.parse import urljoin
#     time.sleep(0.5)
#     url = f"https://cafef.vn/timelinelist/{category_id}/1.chn"
#     resp3 = requests.get(url, headers=headers, timeout=10)
#     soup3 = BeautifulSoup(resp3.text, "html.parser")
#     page_urls = []
#     for el in soup3.select(ARTICLE_CSS):
#         a = el.select_one("h3 a")
#         if a and a.get("href"):
#             page_urls.append(urljoin("https://cafef.vn", a["href"]))

#     overlap = [u for u in page_urls if u in seen]
#     print(f"  Page-1 articles : {len(page_urls)}")
#     print(f"  Already in CSV  : {len(overlap)}")
#     if len(overlap) == len(page_urls):
#         print("  => All duplicates — crawl exits immediately (expected behaviour)")
#     elif not page_urls:
#         print("  => No URLs parsed — CSS selector is the problem")
#     else:
#         print("  => Some new URLs exist — crawl should work")
# else:
#     print("  SKIP")

# print("=" * 55)
# print("Done.")


"""
Test parse_tnck against a live TNCK article.
Run: python -m hanna_coursework.s1_data_generators.crawlers.test_parse_tnck
"""
import requests
from datetime import datetime
from bs4 import BeautifulSoup

TEST_URL = "https://www.tinnhanhchungkhoan.vn/tai-chinh-tieu-dung-tang-toc-so-hoa-post392177.html"

def parse_tnck(soup: BeautifulSoup, row: dict) -> dict:
    title      = soup.find("h1", class_="article__header cms-title")
    pub_date   = soup.find("time", class_="time")
    snippet    = soup.find("div", class_="article__sapo cms-desc")
    tags       = [a.get_text(strip=True)
                  for a in soup.select("div.article__tag > div > a")]
    related_div = soup.find("div", id="related_article__list")
    related_articles = [
        {
            "title": a["title"].strip(),
            "url":   a["href"].strip()
        }
        for a in related_div.select("article > h2 > a")
    ] if related_div else []

    author = soup.select_one("div.article__meta p > a.cms-author")
    source = soup.select_one("div.article__meta p > em > a")

    return {
        "url":      row["url"],
        "site":     "tnck",
        "title":    title.get_text(strip=True) if title else None,
        "author":   author.get_text(strip=True) if author else None,
        "source":   source.get_text(strip=True) if source else None,
        "pub_date": (datetime.fromisoformat(pub_date["datetime"]).isoformat()
                     if pub_date and pub_date.has_attr("datetime") else None),
        "category": row["category"],
        "snippet":  snippet.get_text(strip=True) if snippet else None,
        "tags":     tags,
        "related_articles": related_articles,
    }


def check(label: str, value):
    status = "✅" if value else "❌ MISSING"
    print(f"  {status}  {label}: {value!r:.120}" if value else f"  {status}  {label}")


def main():
    print(f"Fetching: {TEST_URL}\n")
    headers = {"User-Agent": "Mozilla/5.0"}
    resp = requests.get(TEST_URL, headers=headers, timeout=10)
    resp.raise_for_status()

    soup = BeautifulSoup(resp.text, "html.parser")
    row  = {"url": TEST_URL, "category": "Tài chính tiêu dùng"}
    result = parse_tnck(soup, row)

    print("=" * 55)
    print("TEST: parse_tnck")
    print("=" * 55)
    check("url",              result["url"])
    check("site",             result["site"])
    check("title",            result["title"])
    check("author",           result["author"])
    check("source",           result["source"])
    check("pub_date",         result["pub_date"])
    check("category",         result["category"])
    check("snippet",          result["snippet"])
    check("tags",             result["tags"])
    check("related_articles", result["related_articles"])

    print("\n--- tags ---")
    for t in result["tags"]:
        print(f"  {t}")

    print("\n--- related_articles ---")
    for r in result["related_articles"]:
        print(f"  {r['title'][:60]} | {r['url'][:60]}")

    missing = [k for k, v in result.items() if not v and k not in ("author", "source")]
    if missing:
        print(f"\n⚠️  Missing fields: {missing}")
    else:
        print("\n✅ All required fields parsed successfully.")

    print("=" * 55)


if __name__ == "__main__":
    main()