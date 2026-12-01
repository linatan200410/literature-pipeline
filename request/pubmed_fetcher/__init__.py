"""
PubMed 文献元数据获取模块（NCBI E-utilities）。

用法示例::

    from pubmed_fetcher import PubMedMetadataFetcher, FetchConfig

    fetcher = PubMedMetadataFetcher(FetchConfig(email="you@example.com", api_key="..."))
    df = fetcher.fetch_dataframe("wildlife virus", max_records=100)
    fetcher.save_csv("wildlife virus", "results.csv")
"""

from .config import FetchConfig, load_config_from_env
from .fetcher import (
    METADATA_COLUMNS,
    PubMedMetadataFetcher,
    fetch_pubmed,
    fetch_pubmed_df,
)
from .parser import extract_pub_date, parse_pubmed_xml
from .queries import WILDLIFE_VIRUS_SEARCH_QUERY, build_date_range_query

__all__ = [
    "FetchConfig",
    "PubMedMetadataFetcher",
    "METADATA_COLUMNS",
    "WILDLIFE_VIRUS_SEARCH_QUERY",
    "build_date_range_query",
    "extract_pub_date",
    "fetch_pubmed",
    "fetch_pubmed_df",
    "load_config_from_env",
    "parse_pubmed_xml",
]

__version__ = "1.0.0"
