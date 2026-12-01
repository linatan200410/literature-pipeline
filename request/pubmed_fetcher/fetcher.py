"""PubMed 元数据批量抓取。"""

from __future__ import annotations

import logging
import ssl
import time
from pathlib import Path
from typing import Dict, List, Optional, Union

import pandas as pd
from Bio import Entrez
from tqdm import tqdm

from .config import FetchConfig, load_config_from_env
from .parser import parse_pubmed_xml

logger = logging.getLogger(__name__)

METADATA_COLUMNS = [
    "PMID",
    "Title",
    "Authors",
    "Affiliations",
    "Journal",
    "PubDate",
    "DOI",
    "Abstract",
    "URL",
]


class PubMedMetadataFetcher:
    """基于 NCBI E-utilities 的 PubMed 文献元数据抓取器。"""

    def __init__(self, config: FetchConfig):
        self.config = config
        if config.relax_ssl:
            ssl._create_default_https_context = ssl._create_unverified_context
        self._configure_entrez()

    def _configure_entrez(self) -> None:
        Entrez.email = self.config.email
        Entrez.tool = self.config.tool
        if self.config.api_key:
            Entrez.api_key = self.config.api_key

    def count(self, query: str) -> int:
        """返回检索式匹配文献总数（不下载详情）。"""
        handle = Entrez.esearch(db="pubmed", term=query, retmax=0, usehistory="y")
        try:
            results = Entrez.read(handle)
        finally:
            handle.close()
        return int(results["Count"])

    def fetch_records(
        self,
        query: str,
        *,
        max_records: Optional[int] = None,
    ) -> List[Dict[str, str]]:
        """按关键词批量获取文献元数据，返回字典列表。"""
        search_handle = Entrez.esearch(db="pubmed", term=query, retmax=1, usehistory="y")
        try:
            search_results = Entrez.read(search_handle)
        except Exception as exc:
            logger.error("PubMed 搜索失败: %s", exc)
            raise
        finally:
            search_handle.close()

        webenv = search_results["WebEnv"]
        query_key = search_results["QueryKey"]
        total_count = int(search_results["Count"])
        limit = total_count if max_records is None else max_records
        target = min(limit, total_count)

        logger.info("检索 '%s...' 命中 %d 篇，计划获取 %d 篇。", query[:80], total_count, target)
        if target == 0:
            return []

        articles: List[Dict[str, str]] = []
        batch_size = self.config.batch_size
        total_batches = (target + batch_size - 1) // batch_size
        batch_starts = range(0, target, batch_size)
        iterator = batch_starts
        if self.config.show_progress:
            iterator = tqdm(
                batch_starts,
                total=total_batches,
                desc="PubMed 元数据",
                unit="批",
            )

        for start in iterator:
            end = min(start + batch_size, target)
            current_batch_size = end - start
            fetch_handle = self._efetch_with_retry(
                webenv=webenv,
                query_key=query_key,
                start=start,
                batch_size=current_batch_size,
                end=end,
            )
            if fetch_handle is None:
                continue

            try:
                xml_data = fetch_handle.read()
                batch_articles = parse_pubmed_xml(xml_data)
                articles.extend(batch_articles)
                logger.debug(
                    "批次 %d-%d 解析 %d 篇，累计 %d 篇。",
                    start + 1,
                    end,
                    len(batch_articles),
                    len(articles),
                )
            except Exception as exc:
                logger.warning("批次 %d-%d 解析失败: %s", start + 1, end, exc)
            finally:
                fetch_handle.close()

            time.sleep(self.config.effective_request_delay())

        return articles

    def _efetch_with_retry(
        self,
        *,
        webenv: str,
        query_key: str,
        start: int,
        batch_size: int,
        end: int,
    ):
        fetch_handle = None
        for attempt in range(1, self.config.max_retries + 1):
            try:
                fetch_handle = Entrez.efetch(
                    db="pubmed",
                    rettype="xml",
                    retmode="xml",
                    retstart=start,
                    retmax=batch_size,
                    webenv=webenv,
                    query_key=query_key,
                )
                return fetch_handle
            except Exception as exc:
                logger.warning(
                    "批次 %d-%d 获取失败 (%d/%d): %s",
                    start + 1,
                    end,
                    attempt,
                    self.config.max_retries,
                    exc,
                )
                time.sleep(self.config.retry_delay)
        logger.error("批次 %d-%d 已跳过。", start + 1, end)
        return None

    def fetch_dataframe(
        self,
        query: str,
        *,
        max_records: Optional[int] = None,
    ) -> pd.DataFrame:
        """获取文献元数据并返回 DataFrame。"""
        records = self.fetch_records(query, max_records=max_records)
        if not records:
            return pd.DataFrame(columns=METADATA_COLUMNS)
        df = pd.DataFrame(records)
        return df.reindex(columns=[col for col in METADATA_COLUMNS if col in df.columns])

    def save_csv(
        self,
        query: str,
        output_path: Union[str, Path],
        *,
        max_records: Optional[int] = None,
    ) -> Path:
        """获取文献元数据并保存为 CSV（utf-8-sig）。"""
        df = self.fetch_dataframe(query, max_records=max_records)
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(path, index=False, encoding="utf-8-sig")
        logger.info("已保存 %d 篇文献至 %s", len(df), path)
        return path


def fetch_pubmed_df(
    query: str,
    *,
    max_records: Optional[int] = 500,
    batch_size: int = 500,
    email: Optional[str] = None,
    api_key: Optional[str] = None,
    **config_kwargs,
) -> pd.DataFrame:
    """函数式入口：按关键词获取 PubMed 元数据 DataFrame。"""
    config = load_config_from_env(
        email=email,
        api_key=api_key,
        batch_size=batch_size,
        **config_kwargs,
    )
    fetcher = PubMedMetadataFetcher(config)
    return fetcher.fetch_dataframe(query, max_records=max_records)


def fetch_pubmed(
    query: str,
    *,
    max_records: Optional[int] = 500,
    batch_size: int = 500,
    email: Optional[str] = None,
    api_key: Optional[str] = None,
    output_csv: Union[str, Path] = "pubmed_results.csv",
    **config_kwargs,
) -> Path:
    """函数式入口：按关键词获取 PubMed 元数据并保存 CSV。"""
    config = load_config_from_env(
        email=email,
        api_key=api_key,
        batch_size=batch_size,
        **config_kwargs,
    )
    fetcher = PubMedMetadataFetcher(config)
    return fetcher.save_csv(query, output_csv, max_records=max_records)
