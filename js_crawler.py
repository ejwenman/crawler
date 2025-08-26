# js_crawler.py
# Python 3.10+
# Usage example:
#   python3 js_crawler.py https://masterclasses.nature.com \
#     --max-pages 10 --concurrency 6 --wait-until load --delay-s 0.5 \
#     --nav-timeout-ms 60000 \
#     --include "^https?://(www\.)?masterclasses\.nature\.com(/|$)" \
#     --exclude "\.(pdf|jpe?g|png|svg|gif|webp|zip|mp4|mov|avi|wmv|css|js)(\?|$)" \
#     --exclude-selectors "footer, .site-footer, .global-footer" \
#     --check-links

import asyncio
import csv
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse, urldefrag
from urllib import robotparser
from typing import Optional

import tldextract
from playwright.async_api import async_playwright


@dataclass
class PageInfo:
    url: str
    title: str = ""
    status: Optional[int] = None
    content_type: Optional[str] = None
    depth: int = 0
    inlinks: int = 0
    outlinks: int = 0


def normalize_url(base: str, href: str) -> Optional[str]:
    """Resolve relative → absolute, strip fragments, normalise scheme/host casing, remove default ports."""
    if href is None:
        return None
    abs_url = urljoin(base, href)
    abs_url, _frag = urldefrag(abs_url)
    parsed = urlparse(abs_url)
    if not parsed.scheme.startswith("http"):
        return None
    scheme = parsed.scheme.lower()
    netloc = parsed.netloc.lower()
    # Strip default ports
    if (scheme == "http" and netloc.endswith(":80")) or (scheme == "https" and netloc.endswith(":443")):
        netloc = netloc.rsplit(":", 1)[0]
    # Collapse duplicate slashes in path
    path = re.sub(r"/{2,}", "/", parsed.path) or "/"
    norm = f"{scheme}://{netloc}{path}"
    if parsed.query:
        norm += f"?{parsed.query}"
    return norm


def same_registrable_domain(a: str, b: str) -> bool:
    ea = tldextract.extract(a)
    eb = tldextract.extract(b)
    da = f"{ea.domain}.{ea.suffix}".lower()
    db = f"{eb.domain}.{eb.suffix}".lower()
    return da == db and da != "."


async def crawl(
    start_url: str,
    max_pages: int = 1000,
    concurrency: int = 5,
    same_domain_only: bool = True,
    obey_robots: bool = True,
    include_regex: Optional[str] = None,
    exclude_regex: Optional[str] = None,
    wait_until: str = "networkidle",  # "load" is often best for SPAs
    nav_timeout_ms: int = 30000,
    per_page_delay_s: float = 0.0,
    verbose: bool = False,
    wait_selector: Optional[str] = None,  # e.g. "a[href]"
    check_links: bool = False,
    check_external: bool = False,
    check_timeout_ms: int = 15000,
    exclude_selectors: Optional[str] = None,  # e.g. "footer, .site-footer, .global-footer"
    max_depth: Optional[int] = None,
):
    # Compile filters
    include_re = re.compile(include_regex) if include_regex else None
    exclude_re = re.compile(exclude_regex) if exclude_regex else None

    # Normalise start url
    start_url = normalize_url(start_url, "") or start_url
    start_host = f"{urlparse(start_url).scheme}://{urlparse(start_url).netloc}"

    def allowed_by_filters(u: str, *, is_start: bool = False) -> bool:
        # Always allow start URL even if include is set
        if is_start:
            return True
        if include_re and not include_re.search(u):
            return False
        if exclude_re and exclude_re.search(u):
            return False
        return True

    # Robots
    rp = robotparser.RobotFileParser()
    if obey_robots:
        robots_url = urljoin(start_host, "/robots.txt")
        try:
            rp.set_url(robots_url)
            rp.read()
            if verbose:
                print(f"[robots] Loaded {robots_url}")
        except Exception as e:
            if verbose:
                print(f"[robots] Failed to read robots.txt: {e}")

    visited: set[str] = set()
    enqueued: set[str] = set()
    queue: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
    await queue.put((start_url, 0))
    enqueued.add(start_url)

    # Edges now store: (source, target, anchor_text, rel, http_status, is_broken)
    edges: set[tuple[str, str, str, str, str, str]] = set()
    nodes: dict[str, PageInfo] = {}

    semaphore = asyncio.Semaphore(concurrency)

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        context = await browser.new_context()
        # Correct: use playwright.request.new_context()
        api = await p.request.new_context()

        async def worker():
            nonlocal visited, edges, nodes
            while not queue.empty() and len(visited) < max_pages:
                try:
                    url, depth = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                if url in visited:
                    continue

                # Domain restriction
                if same_domain_only and not same_registrable_domain(start_url, url):
                    if verbose:
                        print(f"[skip] cross-domain: {url}")
                    continue

                # robots
                if obey_robots:
                    try:
                        if not rp.can_fetch("*", url):
                            if verbose:
                                print(f"[skip] robots disallow: {url}")
                            continue
                    except Exception:
                        pass

                # include/exclude
                if not allowed_by_filters(url, is_start=(url == start_url)):
                    if verbose:
                        print(f"[skip] include/exclude: {url}")
                    continue

                async with semaphore:
                    page = await context.new_page()
                    page.set_default_navigation_timeout(nav_timeout_ms)
                    resp_main = None

                    try:
                        if verbose:
                            print(f"[goto] {url}")
                        resp_main = await page.goto(url, wait_until=wait_until)
                        # Optional: wait for a selector guaranteed to exist when the page is "ready"
                        if wait_selector:
                            try:
                                await page.wait_for_selector(wait_selector, timeout=nav_timeout_ms)
                            except Exception:
                                if verbose:
                                    print(f"[warn] selector timeout: {wait_selector} on {url}")
                        # Polite delay + scroll to trigger lazy content
                        if per_page_delay_s > 0:
                            await asyncio.sleep(per_page_delay_s)
                        try:
                            await page.evaluate("""
                                const sleep = ms => new Promise(r => setTimeout(r, ms));
                                let last = 0;
                                for (let i = 0; i < 5; i++) {
                                  window.scrollTo(0, document.body.scrollHeight);
                                  await sleep(300);
                                  const h = document.body.scrollHeight;
                                  if (h === last) break;
                                  last = h;
                                }
                            """)
                        except Exception:
                            pass
                    except Exception as e:
                        if verbose:
                            print(f"[error] navigation failed: {url} ({e})")
                        await page.close()
                        visited.add(url)
                        nodes.setdefault(url, PageInfo(url=url, depth=depth))
                        continue

                    # Metadata
                    title = (await page.title()) or ""
                    status = None
                    ctype = None
                    try:
                        if resp_main:
                            status = resp_main.status
                            ctype = resp_main.headers.get("content-type")
                    except Exception:
                        pass

                    # Extract links, excluding anchors inside any provided selectors
                    try:
                        links = await page.evaluate(
                            """(excludeSelCSV) => {
                                const anchors = Array.from(document.querySelectorAll("a[href]"));
                                const excludeSels = (excludeSelCSV || "")
                                  .split(",")
                                  .map(s => s.trim())
                                  .filter(Boolean);
                                const isExcluded = el => excludeSels.some(sel => el.closest(sel));
                                return anchors
                                  .filter(a => !isExcluded(a))
                                  .map(a => ({
                                    href: a.getAttribute('href'),
                                    text: (a.innerText || '').trim(),
                                    rel: a.getAttribute('rel') || ''
                                  }));
                            }""",
                            exclude_selectors
                        )
                    except Exception:
                        links = []

                    await page.close()

                    visited.add(url)
                    info = nodes.get(url, PageInfo(url=url))
                    info.title = title
                    info.status = status
                    info.content_type = ctype
                    info.depth = min(info.depth or depth, depth) if info.depth else depth
                    nodes[url] = info

                    out_count = 0
                    # Iterate links
                    for item in links or []:
                        raw_href = item.get("href")
                        tgt = normalize_url(url, raw_href)
                        if not tgt:
                            continue

                        internal = same_registrable_domain(start_url, tgt)
                        # Edge-level filters
                        if same_domain_only and not internal:
                            continue
                        if include_re and not include_re.search(tgt):
                            continue
                        if exclude_re and exclude_re.search(tgt):
                            continue

                        # Optional link check
                        http_status = ""
                        is_broken = ""
                        if check_links and (internal or check_external):
                            try:
                                r = await api.fetch(tgt, method="HEAD", timeout=check_timeout_ms)
                                st = r.status
                                if st in (405, 501):
                                    r = await api.fetch(tgt, method="GET", timeout=check_timeout_ms)
                                    st = r.status
                                http_status = str(st)
                                is_broken = "1" if st >= 400 else "0"
                            except Exception:
                                http_status = "ERR"
                                is_broken = "1"

                        anchor_text = (item.get("text") or "").replace("\n", " ").strip()
                        rel = item.get("rel") or ""

                        edges.add((url, tgt, anchor_text, rel, http_status, is_broken))
                        out_count += 1

                        # Enqueue new targets (respect max_depth if set)
                        next_depth = depth + 1
                        within_depth = (max_depth is None) or (next_depth <= max_depth)

                        if within_depth and tgt not in visited and tgt not in enqueued and (len(visited) + len(enqueued) < max_pages):
                            if not obey_robots or rp.can_fetch("*", tgt):
                                await queue.put((tgt, next_depth))
                                enqueued.add(tgt)

                    nodes[url].outlinks = out_count

            return

        tasks = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*tasks, return_exceptions=True)
        await browser.close()

    # Compute inlink counts
    in_deg = defaultdict(int)
    for s, t, *_rest in edges:
        in_deg[t] += 1
    for url, cnt in in_deg.items():
        nodes.setdefault(url, PageInfo(url=url))
        nodes[url].inlinks = cnt

    # Write CSVs
    with open("edges.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["source_url", "target_url", "anchor_text", "rel", "http_status", "is_broken"])
        for s, t, text, rel, status, broken in sorted(edges):
            w.writerow([s, t, text, rel, status, broken])

    with open("nodes.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["url", "title", "http_status", "content_type", "depth", "inlinks", "outlinks"])
        for url, info in sorted(nodes.items()):
            w.writerow([info.url, info.title, info.status or "", info.content_type or "", info.depth, info.inlinks, info.outlinks])


def parse_args(argv):
    import argparse
    ap = argparse.ArgumentParser(
        description="JavaScript-rendered site crawler → edges.csv & nodes.csv (with optional link checking and footer/header DOM exclusion)"
    )
    ap.add_argument("start_url", help="Starting URL (e.g. https://example.com)")
    ap.add_argument("--max-pages", type=int, default=1000, help="Max pages to visit (default 1000)")
    ap.add_argument("--concurrency", type=int, default=5, help="Concurrent headless pages (default 5)")
    ap.add_argument("--same-domain-only", action="store_true", default=True, help="Restrict to same registrable domain (default on)")
    ap.add_argument("--allow-cross-domain", action="store_true", help="Disable domain restriction")
    ap.add_argument("--obey-robots", action="store_true", default=True, help="Respect robots.txt (default on)")
    ap.add_argument("--ignore-robots", action="store_true", help="Ignore robots.txt")
    ap.add_argument("--include", type=str, default=None, help="Regex: only crawl URLs matching this")
    ap.add_argument("--exclude", type=str, default=None, help="Regex: skip URLs matching this")
    ap.add_argument("--wait-until", type=str, default="networkidle",
                    choices=["load", "domcontentloaded", "networkidle", "commit"],
                    help="Playwright wait condition (default networkidle)")
    ap.add_argument("--nav-timeout-ms", type=int, default=30000, help="Navigation timeout ms (default 30000)")
    ap.add_argument("--delay-s", type=float, default=0.0, help="Polite delay after page load (seconds)")
    # Existing flags
    ap.add_argument("--verbose", action="store_true", help="Log crawl decisions")
    ap.add_argument("--wait-selector", type=str, default=None,
                    help="CSS selector to wait for before extracting links (e.g., 'a[href]')")
    ap.add_argument("--check-links", action="store_true",
                    help="Check HTTP status of discovered links (adds http_status,is_broken to edges)")
    ap.add_argument("--check-external", action="store_true",
                    help="Also check off-domain links (default: only internal)")
    ap.add_argument("--check-timeout-ms", type=int, default=15000,
                    help="Per-link check timeout in ms (default 15000)")
    # NEW: DOM exclusion flag
    ap.add_argument("--exclude-selectors", type=str, default=None,
                    help="Comma-separated CSS selectors; links inside these will be ignored (e.g., 'footer, .site-footer, .global-footer')")
    ap.add_argument("--max-depth", type=int, default=None,
                help="Do not enqueue new pages beyond this depth (0=start page)")

    args = ap.parse_args(argv)
    # Normalise flags
    if args.allow_cross_domain:
        args.same_domain_only = False
    if args.ignore_robots:
        args.obey_robots = False
    return args


if __name__ == "__main__":
    args = parse_args(sys.argv[1:])
    asyncio.run(crawl(
        start_url=args.start_url,
        max_pages=args.max_pages,
        concurrency=args.concurrency,
        same_domain_only=args.same_domain_only,
        obey_robots=args.obey_robots,
        include_regex=args.include,
        exclude_regex=args.exclude,
        wait_until=args.wait_until,
        nav_timeout_ms=args.nav_timeout_ms,
        per_page_delay_s=args.delay_s,
        verbose=args.verbose,
        wait_selector=args.wait_selector,
        check_links=args.check_links,
        check_external=args.check_external,
        check_timeout_ms=args.check_timeout_ms,
        exclude_selectors=args.exclude_selectors,
        max_depth=args.max_depth,
    ))
    print("Done. Wrote edges.csv and nodes.csv")
