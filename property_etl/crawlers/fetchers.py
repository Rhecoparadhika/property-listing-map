"""Page fetchers: curl_cffi (fast, TLS-impersonating) and Playwright (JS sites)."""

from __future__ import annotations

import logging
import random
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from property_etl.config import constant as C
from property_etl.utils.time import utc_now


@dataclass
class FetchResult:
    url: str
    final_url: str
    status_code: int
    html: str
    fetched_at: datetime
    fetcher: str
    elapsed_seconds: float

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300 and bool(self.html)


class FetchError(RuntimeError):
    pass


class BaseFetcher(ABC):
    name: str = "base"

    def __init__(self, logger: logging.Logger | Any, proxy: str | None = None,
                 headers: dict[str, str] | None = None):
        self.log = logger
        self.proxy = proxy
        self.headers = {**C.DEFAULT_HEADERS, **(headers or {})}

    def __enter__(self):
        self.open()
        return self

    def __exit__(self, *exc):
        self.close()

    def open(self) -> None:  # noqa: B027 - optional hook
        pass

    def close(self) -> None:  # noqa: B027 - optional hook
        pass

    @abstractmethod
    def _fetch_once(self, url: str, **kwargs) -> FetchResult: ...

    def fetch(self, url: str, **kwargs) -> FetchResult:
        """Fetch with retry + exponential backoff and jitter."""
        last_error: Exception | None = None
        for attempt in range(1, C.MAX_RETRIES + 1):
            try:
                result = self._fetch_once(url, **kwargs)
                if result.status_code in C.RETRY_STATUS_CODES:
                    raise FetchError(f"HTTP {result.status_code} for {url}")
                return result
            except Exception as exc:  # noqa: BLE001 - network libs raise many types
                last_error = exc
                wait = C.RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 2)
                self.log.warning(
                    f"[{self.name}] attempt {attempt}/{C.MAX_RETRIES} failed for {url}: {exc}. "
                    f"Retrying in {wait:.1f}s"
                )
                if attempt < C.MAX_RETRIES:
                    time.sleep(wait)
        raise FetchError(f"Giving up on {url}: {last_error}") from last_error


class CurlCffiFetcher(BaseFetcher):
    name = "curl_cffi"

    def open(self) -> None:
        from curl_cffi import requests as curl_requests

        self._session = curl_requests.Session(impersonate=C.CURL_IMPERSONATE)
        self._session.headers.update(self.headers)
        if self.proxy:
            self._session.proxies = {"http": self.proxy, "https": self.proxy}

    def close(self) -> None:
        session = getattr(self, "_session", None)
        if session is not None:
            session.close()

    def _fetch_once(self, url: str, **kwargs) -> FetchResult:
        if not hasattr(self, "_session"):
            self.open()
        start = time.perf_counter()
        resp = self._session.get(url, timeout=C.REQUEST_TIMEOUT_SECONDS, allow_redirects=True)
        return FetchResult(
            url=url,
            final_url=str(resp.url),
            status_code=resp.status_code,
            html=resp.text,
            fetched_at=utc_now(),
            fetcher=self.name,
            elapsed_seconds=round(time.perf_counter() - start, 3),
        )

    def get_text(self, url: str) -> str | None:
        """Small helper (robots.txt etc.) - no retries."""
        try:
            if not hasattr(self, "_session"):
                self.open()
            resp = self._session.get(url, timeout=C.REQUEST_TIMEOUT_SECONDS)
            return resp.text if resp.status_code == 200 else None
        except Exception:  # noqa: BLE001
            return None


class PlaywrightFetcher(BaseFetcher):
    """Headless Chromium. One browser per crawl, one page reused for all URLs."""

    name = "playwright"

    def __init__(self, logger, proxy: str | None = None, headers: dict[str, str] | None = None,
                 headless: bool = True):
        super().__init__(logger, proxy, headers)
        self.headless = headless
        self._pw = self._browser = self._context = self._page = None

    def open(self) -> None:
        from playwright.sync_api import sync_playwright

        self._pw = sync_playwright().start()
        launch_kwargs: dict[str, Any] = {"headless": self.headless}
        if self.proxy:
            launch_kwargs["proxy"] = {"server": self.proxy}
        self._browser = self._pw.chromium.launch(**launch_kwargs)
        self._context = self._browser.new_context(
            locale="id-ID",
            timezone_id="Asia/Jakarta",
            viewport={"width": 1366, "height": 900},
            extra_http_headers={k: v for k, v in self.headers.items() if k.lower() != "accept"},
        )
        # Block heavy resources -> faster & lighter crawl
        self._context.route(
            "**/*",
            lambda route: route.abort()
            if route.request.resource_type in {"font", "media"}
            else route.continue_(),
        )
        self._page = self._context.new_page()
        self._page.set_default_timeout(C.PLAYWRIGHT_NAV_TIMEOUT_MS)

    def close(self) -> None:
        for obj in (self._context, self._browser):
            try:
                if obj is not None:
                    obj.close()
            except Exception:  # noqa: BLE001
                pass
        if self._pw is not None:
            self._pw.stop()
        self._pw = self._browser = self._context = self._page = None

    @property
    def page(self):
        if self._page is None:
            self.open()
        return self._page

    def scroll(self, steps: int = C.PLAYWRIGHT_SCROLL_STEPS) -> None:
        """Scroll down to trigger lazy loading."""
        for _ in range(steps):
            self.page.mouse.wheel(0, 2500)
            self.page.wait_for_timeout(random.randint(400, 900))

    def _fetch_once(self, url: str, wait_for_selector: str | None = None,
                    scroll: bool = True, **kwargs) -> FetchResult:
        start = time.perf_counter()
        response = self.page.goto(url, wait_until="domcontentloaded")
        if wait_for_selector:
            try:
                self.page.wait_for_selector(wait_for_selector, timeout=C.PLAYWRIGHT_NAV_TIMEOUT_MS)
            except Exception:  # noqa: BLE001 - keep whatever rendered
                self.log.warning(f"[playwright] selector '{wait_for_selector}' not found on {url}")
        if scroll:
            self.scroll()
        return self.snapshot(url, response.status if response else 200, start)

    def snapshot(self, url: str, status_code: int = 200, start: float | None = None) -> FetchResult:
        """Capture the current DOM as a FetchResult (used after clicks)."""
        start = start or time.perf_counter()
        return FetchResult(
            url=url,
            final_url=self.page.url,
            status_code=status_code,
            html=self.page.content(),
            fetched_at=utc_now(),
            fetcher=self.name,
            elapsed_seconds=round(time.perf_counter() - start, 3),
        )


def build_fetcher(fetcher_type: C.FetcherType | str, logger, proxy: str | None,
                  headers: dict[str, str] | None, headless: bool = True) -> BaseFetcher:
    fetcher_type = C.FetcherType(fetcher_type)
    if fetcher_type is C.FetcherType.PLAYWRIGHT:
        return PlaywrightFetcher(logger, proxy=proxy, headers=headers, headless=headless)
    return CurlCffiFetcher(logger, proxy=proxy, headers=headers)
