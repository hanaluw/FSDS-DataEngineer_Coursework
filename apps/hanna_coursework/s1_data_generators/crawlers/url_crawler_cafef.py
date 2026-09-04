import csv
from datetime import datetime
import time
import hashlib
import pandas as pd
from pathlib import Path
import re
import requests
from bs4 import BeautifulSoup, Tag

import sys
sys.path.append(str(Path(__file__).resolve().parent.parent))
from hanna_coursework.config import URL_OUTPUT_FILE_CAFEF
from urllib.parse import urljoin

#  Constants 

BASE_URL = "https://cafef.vn"

URLS = [
    "https://cafef.vn/smart-money.chn",
    "https://cafef.vn/kinh-te-so.chn",
]

ARTICLE_CSS   = "div.tlitem.box-category-item"

START_PAGE = 1
MAX_PAGES = 5000  # Limit the number of pages to crawl

#  get_category_id()
def get_category_id(url: str) -> int:
    headers = {"User-Agent": "Mozilla/5.0"}

    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()

    match = re.search(r'zoneid(\d+)', response.text)

    if not match:
        raise ValueError(f"Cannot find category_id from {url}")

    return int(match.group(1))

#  get_page_html()
def get_page_html(category_id: int, page: int) -> BeautifulSoup:
    headers = {"User-Agent": "Mozilla/5.0"}

    url = f"https://cafef.vn/timelinelist/{category_id}/{page}.chn"

    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    time.sleep(0.5)

    return BeautifulSoup(response.text, "html.parser")

#  Article parsing 

def parse_article(element: Tag) -> dict:
    url = urljoin(BASE_URL, element.select_one("h3 a")["href"])
    date_str = element.select_one(".time.time-ago")["title"]
    published_dt = datetime.fromisoformat(date_str)

    discovered_at = datetime.utcnow()
    url_hash = hashlib.sha256(url.lower().encode("utf-8")).hexdigest()

    return {
        "url":          url,
        "published_dt": published_dt,
        "year":         published_dt.year,
        "month":        published_dt.month,
        # tracking
        "discovered_at": discovered_at,
        "url_hash": url_hash,
        # orchestration metadata
        "status":       "NEW",
        "processed_at": None,
        "retry_count":  0,
    }


#  Save All Articles to CSV 
def save_to_csv(articles: list[dict], output_file: Path) -> None:
    if not articles:
        print("No articles to save.")
        return

    output_file.parent.mkdir(parents=True, exist_ok=True)

    file_exists = output_file.exists()

    with open(output_file, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=articles[0].keys())
        if not file_exists:
            writer.writeheader()
        writer.writerows(articles)
    print(f"\nAppended {len(articles)} articles to {output_file}")

#  Load existing URLs from CSV to avoid duplicates
def load_existing_urls_from_csv(output_file: Path) -> set[str]:
    if not output_file.exists():
        return set()
    
    try:
        df = pd.read_csv(output_file, usecols=["url"])
        urls = set(df["url"].dropna().astype(str))
        return urls

    except Exception as e:
        print(f"Error reading existing URLs from {output_file}: {e}")
        return set()

def collect_articles_from_page(soup: BeautifulSoup, seen: set) -> tuple[list[dict], bool]:
    new_articles = []
    stop_crawling = False
    last_article = None

    for element in soup.select(ARTICLE_CSS):
        article = parse_article(element)
        last_article = article

        if article["url"] in seen:
            continue

        seen.add(article["url"])
        new_articles.append(article)
        print(f"New: {article['published_dt'].date()} -- {article['url']}")

    if last_article:
        print(
            f"Last article on this page:"
            f"{last_article['published_dt'].date()} -- {last_article['url']}"
        )

    if new_articles:
        last_new = new_articles[-1]
        print(f"Last new: {last_new['published_dt'].date()} -- {last_new['url']}")

    return new_articles, stop_crawling

def crawl_one_url(url: str, seen: set, start_page: int = 1, max_pages: int | None = None) -> None:
    """Crawl a single listing URL to exhaustion, updating seen in-place."""
    print(f"\n{'='*60}\nCrawling: {url}\n{'='*60}")

    category_id = get_category_id(url)
    pending = []
    new_articles_count = 0
    page = start_page

    try:
        while True:
            if max_pages is not None and page >= start_page + max_pages:
                break
            print(f"\nPage {page}")

            soup = get_page_html(category_id, page)
            new_articles, stop_crawling = collect_articles_from_page(soup, seen)
            if not new_articles:
                print("No more news. I'm out. Peace!")
                break

            pending.extend(new_articles)
            new_articles_count += len(new_articles)
            print(f"Found {len(new_articles)} new articles | Run total: {new_articles_count}")

            save_to_csv(pending, URL_OUTPUT_FILE_CAFEF)
            pending.clear()

            if stop_crawling:
                break
            page += 1

    finally:
        if pending:
            save_to_csv(pending, URL_OUTPUT_FILE_CAFEF)

def main():
    seen   = load_existing_urls_from_csv(URL_OUTPUT_FILE_CAFEF)
    for url in URLS:
        crawl_one_url(url, seen, start_page=START_PAGE, max_pages=MAX_PAGES)

    print("\nAll URLs done.")


if __name__ == "__main__":
    main()


# clean up task: rm -f ~/.wdm/.wdm-lock-chromedriver-linux64