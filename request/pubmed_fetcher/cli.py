#!/usr/bin/env python3
"""PubMed 文献元数据抓取命令行入口。"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from .config import load_config_from_env
from .fetcher import PubMedMetadataFetcher
from .queries import WILDLIFE_VIRUS_SEARCH_QUERY, build_date_range_query


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="从 NCBI PubMed 按关键词批量获取文献元数据并导出 CSV。",
    )
    parser.add_argument(
        "--query",
        help="PubMed 检索式。与 --preset wildlife_virus 二选一。",
    )
    parser.add_argument(
        "--preset",
        choices=["wildlife_virus"],
        help="使用内置检索式预设。",
    )
    parser.add_argument("--date-from", type=int, help="发表年份下限（PDAT）。")
    parser.add_argument("--date-to", type=int, help="发表年份上限（PDAT）。")
    parser.add_argument(
        "-o",
        "--output",
        default="pubmed_results.csv",
        help="输出 CSV 路径（默认: pubmed_results.csv）。",
    )
    parser.add_argument(
        "--max-records",
        type=int,
        default=None,
        help="最多获取篇数（默认: 全部命中结果）。",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="每批 eFetch 篇数（默认: 500）。",
    )
    parser.add_argument("--email", help="NCBI 联系邮箱（也可用环境变量 NCBI_EMAIL）。")
    parser.add_argument(
        "--api-key",
        help="NCBI API Key（也可用环境变量 NCBI_API_KEY）。",
    )
    parser.add_argument(
        "--count-only",
        action="store_true",
        help="仅统计命中数量，不下载元数据。",
    )
    parser.add_argument(
        "--relax-ssl",
        action="store_true",
        help="跳过 SSL 证书校验（仅在不信任证书的环境中使用）。",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="输出 DEBUG 日志。",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if args.query:
        query = args.query
    elif args.preset == "wildlife_virus":
        query = WILDLIFE_VIRUS_SEARCH_QUERY
    else:
        parser.error("请指定 --query 或 --preset wildlife_virus。")

    if args.date_from is not None or args.date_to is not None:
        query = build_date_range_query(
            query,
            date_from=args.date_from,
            date_to=args.date_to,
        )

    config = load_config_from_env(
        email=args.email,
        api_key=args.api_key,
        batch_size=args.batch_size,
        relax_ssl=args.relax_ssl,
    )
    fetcher = PubMedMetadataFetcher(config)

    if args.count_only:
        total = fetcher.count(query)
        print(f"命中 {total} 篇文献。")
        return 0

    output_path = fetcher.save_csv(
        query,
        Path(args.output),
        max_records=args.max_records,
    )
    print(f"已保存: {output_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
