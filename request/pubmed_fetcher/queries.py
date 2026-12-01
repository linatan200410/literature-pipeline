"""常用 PubMed 检索式预设。"""

from __future__ import annotations

WILDLIFE_VIRUS_SEARCH_QUERY = r"""(
    (
        wildlife[Title/Abstract] OR
        "wild animal"[Title/Abstract] OR
        "feral animal"[Title/Abstract] OR
        sylvatic[Title/Abstract] OR
        bat*[Title/Abstract] OR
        chiroptera[Title/Abstract] OR
        rodent*[Title/Abstract] OR
        primate*[Title/Abstract] OR
        marsupial*[Title/Abstract] OR
        carnivore*[Title/Abstract] OR
        mustelid*[Title/Abstract] OR
        lagomorph*[Title/Abstract] OR
        ungulate*[Title/Abstract]
    )
    AND
    (
        virus[Title/Abstract] OR
        viral[Title/Abstract] OR
        virome[Title/Abstract]
    )
    AND
    (
        surveillance[Title/Abstract] OR
        infection[Title/Abstract] OR
        detection[Title/Abstract] OR
        prevalence[Title/Abstract] OR
        "pathogen discovery"[Title/Abstract] OR
        diversity[Title/Abstract]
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

    示例: build_date_range_query("wildlife virus", date_from=2015, date_to=2020)
    """
    if date_from is None and date_to is None:
        return query

    start = str(date_from) if date_from is not None else "1800"
    end = str(date_to) if date_to is not None else "3000"
    return f'("{start}"[PDAT]:"{end}"[PDAT]) AND ({query})'
