#!/usr/bin/env python3
"""
文献元数据获取入口（NCBI PubMed）。

依赖同目录下的 ``pubmed_fetcher`` 包，可独立运行于 ``pipeline/request/``。

用法::

    export NCBI_EMAIL="you@example.com"
    export NCBI_API_KEY="..."   # 可选

    # 自定义检索式
    python "import requests-final.py" --query "your keywords" -o metadata.csv

    # 或使用内置 preset（野生动物病毒示例，跨领域请改用 --query）
    python -m pubmed_fetcher --query "..." -o metadata.csv
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# 确保可 import 同目录 pubmed_fetcher
_REQUEST_DIR = Path(__file__).resolve().parent
if str(_REQUEST_DIR) not in sys.path:
    sys.path.insert(0, str(_REQUEST_DIR))

from pubmed_fetcher import (  # noqa: E402
    WILDLIFE_VIRUS_SEARCH_QUERY,
    FetchConfig,
    PubMedMetadataFetcher,
    build_date_range_query,
    extract_pub_date,
    fetch_pubmed,
    fetch_pubmed_df,
    parse_pubmed_xml,
)

SEARCH_QUERY = WILDLIFE_VIRUS_SEARCH_QUERY

__all__ = [
    "SEARCH_QUERY",
    "WILDLIFE_VIRUS_SEARCH_QUERY",
    "FetchConfig",
    "PubMedMetadataFetcher",
    "build_date_range_query",
    "extract_pub_date",
    "fetch_pubmed",
    "fetch_pubmed_df",
    "parse_pubmed_xml",
]

if __name__ == "__main__":
    from pubmed_fetcher.cli import main as cli_main

    if len(sys.argv) > 1:
        raise SystemExit(cli_main())

    config = FetchConfig(
        email=os.environ["NCBI_EMAIL"],
        api_key=os.environ.get("NCBI_API_KEY"),
        batch_size=1000,
        relax_ssl=True,
    )
    fetcher = PubMedMetadataFetcher(config)
    query = build_date_range_query(
        os.environ.get("PUBMED_QUERY", "wildlife virus"),
        date_from=int(os.environ.get("PUBMED_DATE_FROM", "1800")),
        date_to=int(os.environ.get("PUBMED_DATE_TO", "2026")),
    )
    fetcher.save_csv(
        query,
        os.environ.get("PUBMED_OUTPUT", "metadata.csv"),
        max_records=int(os.environ["PUBMED_MAX_RECORDS"]) if os.environ.get("PUBMED_MAX_RECORDS") else None,
    )
