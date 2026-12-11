"""Resolve the crawler class for a SiteConfig."""

from __future__ import annotations

import importlib

from property_etl.config.models import SiteConfig
from property_etl.config.settings import Settings
from property_etl.crawlers.base import BaseCrawler, GenericCrawler


def load_crawler_class(site: SiteConfig) -> type[BaseCrawler]:
    if not site.crawler_class:
        return GenericCrawler
    module_path, _, class_name = site.crawler_class.rpartition(".")
    cls = getattr(importlib.import_module(module_path), class_name)
    if not issubclass(cls, BaseCrawler):
        raise TypeError(f"{site.crawler_class} must subclass BaseCrawler")
    return cls


def build_crawler(site: SiteConfig, settings: Settings, logger, batch_id: str) -> BaseCrawler:
    return load_crawler_class(site)(site=site, settings=settings, logger=logger, batch_id=batch_id)
