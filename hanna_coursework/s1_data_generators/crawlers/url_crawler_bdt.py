import csv
import time
from bs4 import BeautifulSoup, Tag
import pandas as pd
from pathlib import Path
import hashlib
import requests
import sys

sys.path.append(str(Path(__file__).resolve().parent.parent))
from hanna_coursework.config import URL_OUTPUT_FILE_BDT

#  Constants 

BASE_URL = "https://baodautu.vn"

URLS = [
    "https://baodautu.vn/kinh-te-so-d77/",
    "https://baodautu.vn/phat-trien-ben-vung-d52/",
    "https://baodautu.vn/khoa-hoc-va-cong-nghe-d10/",
]
ARTICLE_CSS   = "article.d-flex"

CHECKPOINT_EVERY = 1
START_PAGE = 1
MAX_PAGES = 5000  # Limit the number of pages to crawl for testing purposes

def get_page_html(base_url: str, page: int) -> BeautifulSoup:
    headers = {"User-Agent": "Mozilla/5.0"}

    if page ==1:
        url = base_url
    else:
        url = f"{base_url.rstrip('/')}/p{page}"
    print(url)

    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    time.sleep(0.5)

    return BeautifulSoup(response.text, "html.parser")

#  Article parsing 

def parse_article(element: Tag) -> dict:
    title_tag = (
        element.select_one("a.fs22.fbold")
        or element.select_one("a.title_thumb_square")
    )

    if title_tag is None:
        return None

    category_tag = element.select_one("a.cl_green")
    # snippet_tag = element.select_one("div.sapo_thumb_news")

    url = title_tag["href"]
    title = title_tag.get_text(strip=True)
    category = category_tag.get_text(strip=True) if category_tag else ""
    # snippet = snippet_tag.get_text(strip=True) if snippet_tag else ""

    url_hash = hashlib.sha256(url.lower().encode("utf-8")).hexdigest()

    return {
        "url": url,
        "title": title,
        # "snippet": snippet,
        "category": category,
        "url_hash": url_hash,
        "status": "NEW",
        "processed_at": None,
        "retry_count": 0,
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

    for element in soup.select(ARTICLE_CSS):
        article = parse_article(element)
        if article["url"] in seen:
            stop_crawling = True
            continue

        seen.add(article["url"])
        new_articles.append(article)
        print(f"New:{article['url']}")
    return new_articles, stop_crawling

def crawl_one_url(url: str, seen: set, start_page: int = 1, max_pages: int | None = None) -> None:
    """Crawl a single listing URL to exhaustion, updating seen in-place."""
    print(f"\n{'='*60}\nCrawling: {url}\n{'='*60}")

    # category_id = get_category_id(url)
    pending = []
    new_articles_count = 0
    empty_pages = 0
    page = start_page
    MAX_EMPTY_PAGES = 50

    try:
        while True:
            if max_pages is not None and page >= start_page + max_pages:
                break
            print(f"\nPage {page}")

            soup = get_page_html(url, page)
            new_articles, stop_crawling = collect_articles_from_page(soup, seen)

            if not new_articles:
                empty_pages += 1
                print(f"No new articles on page {page} ({empty_pages}/{MAX_EMPTY_PAGES} empty pages)")
                if empty_pages >= MAX_EMPTY_PAGES:
                    print(f"{MAX_EMPTY_PAGES} consecutive empty pages. Stopping.")
                    break

            else:
                empty_pages = 0      # reset counter when new articles found
                pending.extend(new_articles)
                new_articles_count += len(new_articles)
                print(f"Found {len(new_articles)} new | Run total: {new_articles_count}")
                save_to_csv(pending, URL_OUTPUT_FILE_BDT)
                pending.clear()

            page += 1

    finally:
        if pending:
            save_to_csv(pending, URL_OUTPUT_FILE_BDT)

def main():
    seen   = load_existing_urls_from_csv(URL_OUTPUT_FILE_BDT)
    for url in URLS:
        crawl_one_url(url, seen, start_page=START_PAGE, max_pages=MAX_PAGES)

    print("\nAll URLs done.")


if __name__ == "__main__":
    main()
