#!/usr/bin/env python3
"""
Async IMDB scraper (educational)
- Fetches the "Most Popular Movies" chart
- Visits each movie page concurrently (asyncio + aiohttp)
- Extracts: title, year, rating (if available) and the movie URL
- Saves results to CSV

Requirements:
    pip install aiohttp aiodns cchardet beautifulsoup4 lxml

Run:
    python async_scraper_imdb.py --limit 100 --concurrency 15 --out movies.csv

Notes:
- IMDB may change markup; selectors include sensible fallbacks.
- For classroom use only; be respectful (rate limiting, headers).
"""
import asyncio
import csv
import random
import time
import re
from dataclasses import dataclass
from typing import List, Optional

import aiohttp
from bs4 import BeautifulSoup

IMDB_POPULAR = "https://www.imdb.com/chart/moviemeter/?ref_=nv_mv_mpm"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

@dataclass
class Movie:
    title: str
    year: Optional[str]
    rating: Optional[str]
    url: str

def clean_text(s: Optional[str]) -> Optional[str]:
    if not s:
        return s
    s = re.sub(r"\s+", " ", s).strip()
    return s or None

async def fetch(session: aiohttp.ClientSession, url: str, *, retry: int = 3) -> Optional[str]:
    delay = 0.5
    for attempt in range(retry):
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status == 200:
                    return await resp.text()
                # Backoff for non-200
                await asyncio.sleep(delay + random.uniform(0, 0.2))
                delay *= 2
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await asyncio.sleep(delay + random.uniform(0, 0.2))
            delay *= 2
    return None

def parse_popular_links(html: str, limit: int) -> List[str]:
    soup = BeautifulSoup(html, "lxml")
    links: List[str] = []

    # New layout attempt: anchor tags within chart listing
    # fallback to older table structure
    anchors = soup.select("a.ipc-title-link-wrapper[href*='/title/']")
    if not anchors:
        anchors = soup.select("td.titleColumn a[href^='/title/']")

    for a in anchors[:limit]:
        href = a.get("href") or ""
        # normalize to absolute
        if href.startswith("/"):
            href = "https://www.imdb.com" + href
        # strip query params/fragments
        href = href.split("?")[0].split("#")[0]
        if "/title/" in href and href not in links:
            links.append(href)
    return links

def parse_movie(html: str, url: str) -> Movie:
    soup = BeautifulSoup(html, "lxml")

    # Title & year: try modern header first
    title = None
    year = None

    # modern selector
    tnode = soup.select_one("h1[data-testid='hero__pageTitle']") or soup.select_one("h1")
    if tnode:
        title = clean_text(tnode.get_text())

    # year: modern pill or near title
    y = soup.select_one("a[href*='releaseinfo'][role='link']") or soup.select_one("li[data-testid='title-details-releasedate'] a")
    if y:
        # Often contains a year (YYYY). Extract first 4-digit year.
        m = re.search(r"(19|20)\d{2}", y.get_text())
        year = m.group(0) if m else clean_text(y.get_text())

    # rating
    rating_node = soup.select_one("[data-testid='hero-rating-bar__aggregate-rating__score'] span") or soup.select_one("span[itemprop='ratingValue']")
    rating = clean_text(rating_node.get_text()) if rating_node else None

    return Movie(title=title or "N/A", year=year, rating=rating, url=url)

async def scrape_movie(session: aiohttp.ClientSession, url: str, sem: asyncio.Semaphore) -> Optional[Movie]:
    async with sem:
        await asyncio.sleep(random.uniform(0, 0.2))  # small jitter
        html = await fetch(session, url)
        if not html:
            return None
        return parse_movie(html, url)

async def main_async(limit: int, concurrency: int, outfile: str):
    t0 = time.time()
    sem = asyncio.Semaphore(concurrency)

    async with aiohttp.ClientSession(headers=HEADERS) as session:
        # 1) fetch popular page
        popular_html = await fetch(session, IMDB_POPULAR)
        if not popular_html:
            raise RuntimeError("Falha ao baixar a página de filmes populares do IMDB")

        # 2) extract links
        links = parse_popular_links(popular_html, limit)
        if not links:
            raise RuntimeError("Nenhum link de filme encontrado. O layout do IMDB pode ter mudado.")

        # 3) scrape details concurrently
        tasks = [asyncio.create_task(scrape_movie(session, url, sem)) for url in links]
        movies = [m for m in await asyncio.gather(*tasks) if m]

    # 4) save CSV
    with open(outfile, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["title", "year", "rating", "url"])
        for m in movies:
            writer.writerow([m.title, m.year or "", m.rating or "", m.url])

    print(f"Saved {len(movies)} movies to {outfile} in {time.time()-t0:.2f}s")

if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="Async IMDB scraper")
    p.add_argument("--limit", type=int, default=50, help="Número de filmes (máx. 100 na página)")
    p.add_argument("--concurrency", type=int, default=15, help="Número de requisições simultâneas")
    p.add_argument("--out", type=str, default="movies.csv", help="Arquivo CSV de saída")
    args = p.parse_args()

    asyncio.run(main_async(args.limit, args.concurrency, args.out))
# nota: ajuste mínimo para abrir PR
