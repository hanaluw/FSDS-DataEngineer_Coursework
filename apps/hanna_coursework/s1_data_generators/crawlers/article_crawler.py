from datetime import datetime, time
from pathlib import Path
import csv
import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin
import json

from ...config import *

# Download HTML page
HEADERS = {"User-Agent": "Mozilla/5.0"}

def download_page(url: str) -> BeautifulSoup:
    response = requests.get(url, headers=HEADERS, timeout=30)
    response.raise_for_status()
    response.encoding = response.apparent_encoding
    return BeautifulSoup(response.text, "html.parser")

# Get parser
def parse_cafef(soup: BeautifulSoup, row: dict) -> dict:
    title = soup.find("title")
    pub = soup.find("span", {"data-role": "publishdate"})
    cate = soup.find("a", {"data-role": "cate-name"})
    snippet = soup.find("p", {"data-role": "sapo"})
    tag_div = soup.find("div", {"data-marked-zoneid": "cafef_detail_tag"})
    author = soup.select_one("div.t-contentdetail.content_source > p.author")
    source = soup.select_one("div.t-contentdetail.content_source > p.source")

    return {
    "url": row["url"],
    "site": "cafef",
    "title": title.get_text(strip=True) if title else None,
    "author": author.get_text(strip=True) if author else None,
    "source": source.get_text(strip=True) if source else None,
    "pub_date": datetime.fromisoformat(pub["datetime"]).isoformat() if pub and pub.has_attr("datetime") else None,
    "category": cate.get_text(strip=True) if cate else None,
    "snippet": snippet.get_text(strip=True) if snippet else None,
    "tags": [a.get_text(strip=True) for a in tag_div.find_all("a")] if tag_div else [],
    "related_articles": [
        {
            "title": li.a["title"].strip(),
            "url": urljoin("https://cafef.vn", li.a["href"])
        }
        for li in soup.select("ul.tinlienquan li")
        if li.a and li.a.get("href") and li.a.get("title")
    ]}

def parse_bdt(soup: BeautifulSoup, row: dict) -> dict:
    title = soup.find("div", class_="title-detail")
    pub_date = soup.find("span", class_="post-time")
    snippet = soup.find("div", class_="sapo_detail")
    tags = [a.get_text(strip=True)
            for a in soup.select("div.tag_detail a.tag_detail_item")]
    related_div = soup.find("div", class_="list_news_relation_top pkg")
    related_articles = [{
        "title": a["title"].strip(),
        "url": a["href"].strip()}
        for a in related_div.select("ul li a[title][href]")
        ] if related_div else []    
    author = soup.select_one("a.author.cl_green")
    
    return {
        "url": row["url"],
        "site": "bdt",
        "title": title.get_text(strip=True) if title else None,
        "author": author.get_text(strip=True) if author else None,
        "source": None,
        "pub_date": (datetime.strptime(
            pub_date.get_text(strip=True).lstrip("- ").strip(),
            "%d/%m/%Y %H:%M" ).isoformat() if pub_date else None),
        "category": row["category"],
        "snippet": snippet.get_text(strip=True) if snippet else None,
        "tags": tags,
        "related_articles": related_articles
        }

def parse_tnck(soup: BeautifulSoup, row: dict) -> dict:
    title = soup.find("h1", class_="article__header cms-title")
    pub_date = soup.find("time", class_="time")
    category = soup.find("div", class_="article__category")
    snippet = soup.find("div", class_="article__sapo cms-desc")
    tags = [a.get_text(strip=True)
            for a in soup.select("div.article__tag > div > a")]
    related_div = soup.find("div", id="related_article__list")
    related_articles = [{
        "title": a["title"].strip(),
        "url": a["href"].strip()}
        for a in related_div.select("article > h2 > a")
        ] if related_div else []
    author = soup.select_one("div.article__meta p > a.cms-author")
    source = soup.select_one("div.article__meta p > em > a") 
    
    return {
        "url": row["url"],
        "site": "tnck",
        "title": title.get_text(strip=True) if title else None,
        "author": author.get_text(strip=True) if author else None,
        "source": source.get_text(strip=True) if source else None,
        "pub_date": (datetime.fromisoformat(pub_date["datetime"]).isoformat()
                     if pub_date and pub_date.has_attr("datetime") else None),
        "category": row["category"],
        "snippet": snippet.get_text(strip=True) if snippet else None,
        "tags": tags,
        "related_articles": related_articles,
    }

PARSERS = {
    URL_OUTPUT_FILE_CAFEF: parse_cafef,
    URL_OUTPUT_FILE_BDT: parse_bdt,
    URL_OUTPUT_FILE_TNCK: parse_tnck,
}

# save_json
RAW_JSON_FILE.parent.mkdir(parents=True, exist_ok=True)
def save_json(record: dict):
    with RAW_JSON_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")

# Load urls
def load_urls(csv_file: Path):
    with csv_file.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["status"] in {"NEW", "failed"}:
                yield row

def update_status(csv_file: Path, url_hash: str, status: str, retry_count: int, processed_at: str):
    tmp_file = csv_file.with_suffix(".tmp")

    with csv_file.open("r", newline="", encoding="utf-8") as fin, \
         tmp_file.open("w", newline="", encoding="utf-8") as fout:

        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()

        for row in reader:
            if row["url_hash"] == url_hash:
                row["status"] = status
                row["retry_count"] = retry_count
                row["processed_at"] = processed_at

            writer.writerow(row)

    tmp_file.replace(csv_file)

# main
for csv_file, parser in PARSERS.items():
    for row in load_urls(csv_file):
        try:
            update_status(
                csv_file=csv_file,
                url_hash=row["url_hash"],
                status="processing",
                retry_count=int(row["retry_count"]),
                processed_at=row["processed_at"],
            )
            soup = download_page(row["url"])
            article = parser(soup, row)
            save_json(article)

            update_status(
                csv_file=csv_file,
                url_hash=row["url_hash"],
                status="processed",
                retry_count=int(row["retry_count"]),
                processed_at=datetime.utcnow().isoformat(),
            )

        except requests.exceptions.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                update_status(
                    csv_file=csv_file,
                    url_hash=row["url_hash"],
                    status="failed",
                    retry_count=int(row["retry_count"]) + 1,
                    processed_at=datetime.utcnow().isoformat(),
                )
                continue
            raise

        except Exception as e:
            print(f"Failed: {row['url']}")
            print(e)

            update_status(
                csv_file=csv_file,
                url_hash=row["url_hash"],
                status="failed",
                retry_count=int(row["retry_count"]) + 1,
                processed_at=datetime.utcnow().isoformat(),
            )