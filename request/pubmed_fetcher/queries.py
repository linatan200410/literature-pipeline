"""示例 PubMed 检索式。正式题目请替换 EXAMPLE_SEARCH_QUERY 或使用 --query。"""

from __future__ import annotations

EXAMPLE_SEARCH_QUERY = r"""(
    (
        "machine learning"[Title/Abstract] OR
        "deep learning"[Title/Abstract] OR
        "artificial intelligence"[Title/Abstract]
    )
    AND
    (
        review[Title/Abstract] OR
        survey[Title/Abstract] OR
        benchmark[Title/Abstract]
    )
)"""


def build_date_range_query(
    query: str,
    *,
    date_from: int | str | None = None,
    date_to: int | str | None = None,
) -> str:
    """
    为检索式附加 PubMed 发表日期范围（PDAT）。

    示例: build_date_range_query("machine learning", date_from=2015, date_to=2020)
    """
    if date_from is None and date_to is None:
        return query

    start = str(date_from) if date_from is not None else "1800"
    end = str(date_to) if date_to is not None else "3000"
    return f'("{start}"[PDAT]:"{end}"[PDAT]) AND ({query})'
