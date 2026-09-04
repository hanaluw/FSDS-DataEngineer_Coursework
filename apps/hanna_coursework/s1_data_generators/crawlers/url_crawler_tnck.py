import csv
from datetime import datetime
import time
import hashlib
import pandas as pd
from pathlib import Path
import re
import requests
from urllib.parse import urljoin

import sys

sys.path.append(str(Path(__file__).resolve().parent.parent))
from hanna_coursework.config import URL_OUTPUT_FILE_TNCK

#  Constants 

BASE_URL = "https://www.tinnhanhchungkhoan.vn"

URLS = [
    "https://www.tinnhanhchungkhoan.vn/fin-tech/",
    "https://www.tinnhanhchungkhoan.vn/dich-vu-tai-chinh/",
    "https://www.tinnhanhchungkhoan.vn/cong-nghe/",
    "https://www.tinnhanhchungkhoan.vn/so-hoa/",
    "https://www.tinnhanhchungkhoan.vn/y-tuong/",
]

URL_CATEGORY = {
    "https://www.tinnhanhchungkhoan.vn/fin-tech/":          "Fintech",
    "https://www.tinnhanhchungkhoan.vn/dich-vu-tai-chinh/": "Dịch vụ tài chính",
    "https://www.tinnhanhchungkhoan.vn/cong-nghe/":         "Công nghệ",
    "https://www.tinnhanhchungkhoan.vn/so-hoa/":            "Số hóa",
    "https://www.tinnhanhchungkhoan.vn/y-tuong/":           "Ý tưởng",
}

CHECKPOINT_EVERY = 1
START_PAGE = 1
MAX_PAGES = 5000  # Limit the number of pages to crawl for testing purposes

#  get_category_id()
def get_category_id(url: str) -> int:
    headers = {"User-Agent": "Mozilla/5.0"}

    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()

    match = re.search(r'object_id=(\d+)&', response.text)

    if not match:
        raise ValueError(f"Cannot find category_id from {url}")

    return int(match.group(1))

#  get_page_html()
def get_page_data(category_id: int, page: int) -> dict:
    headers = {"User-Agent": "Mozilla/5.0"}

    url = f"https://api.tinnhanhchungkhoan.vn/api/morenews-zone-{category_id}-{page}.html?phrase="
    print(url)

    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    time.sleep(0.5)

    return response.json()

#  Article parsing 

def parse_article(article: dict, category: str) -> dict:
    url = urljoin(BASE_URL, article["url"])

    # Unix timestamp -> datetime
    published_dt = datetime.fromtimestamp(article["date"])

    discovered_at = datetime.utcnow()
    url_hash = hashlib.sha256(url.lower().encode("utf-8")).hexdigest()

    return {
        "url": url,
        "published_dt": published_dt,
        "year": published_dt.year,
        "month": published_dt.month,
        "discovered_at": discovered_at,
        "url_hash": url_hash,
        "status": "NEW",
        "processed_at": None,
        "retry_count": 0,
        "category": category,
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

def collect_articles_from_page(page_data: dict, seen: set, category: str) -> tuple[list[dict], bool]:
    new_articles = []
    for article_json in page_data["data"]["contents"]:
        article = parse_article(article_json, category)
        if article["url"] in seen:
            continue
        seen.add(article["url"])
        new_articles.append(article)
        print(f"New: {article['published_dt'].date()} -- {article['url']}")
    stop_crawling = len(new_articles) == 0   # whole page was seen
    return new_articles, stop_crawling

def crawl_one_url(url: str, seen: set, start_page: int = 1, max_pages: int | None = None) -> None:
    """Crawl a single listing URL to exhaustion, updating seen in-place."""
    print(f"\n{'='*60}\nCrawling: {url}\n{'='*60}")
    category = URL_CATEGORY.get(url, "Unknown")
    category_id = get_category_id(url)
    pending = []
    new_articles_count = 0
    page = start_page
    try:
        while True:
            if max_pages is not None and page >= start_page + max_pages:
                break
            print(f"\nPage {page}")
            page_data = get_page_data(category_id, page)
            new_articles, stop_crawling = collect_articles_from_page(page_data, seen, category)

            if new_articles:
                pending.extend(new_articles)
                new_articles_count += len(new_articles)
                print(f"Found {len(new_articles)} new articles | Run total: {new_articles_count}")    
                save_to_csv(pending, URL_OUTPUT_FILE_TNCK)
                pending.clear()

            if stop_crawling:
                print(f"Stopping crawl for {url} at page {page} due to duplicate URL.")
                break
            if not page_data["data"]["load_more"]:
                print(f"No more pages to load for {url}.")
                break
        
            page += 1

    finally:
        if pending:
            save_to_csv(pending, URL_OUTPUT_FILE_TNCK)

def main():
    seen   = load_existing_urls_from_csv(URL_OUTPUT_FILE_TNCK)
    for url in URLS:
        crawl_one_url(url, seen, start_page=START_PAGE, max_pages=MAX_PAGES)

    print("\nAll URLs done.")


if __name__ == "__main__":
    main()
