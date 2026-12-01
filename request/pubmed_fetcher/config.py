"""PubMed 抓取配置。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class FetchConfig:
    """NCBI E-utilities 抓取参数。"""

    email: str
    api_key: Optional[str] = None
    batch_size: int = 500
    max_retries: int = 3
    retry_delay: float = 2.0
    request_delay: Optional[float] = None
    tool: str = "pubmed_fetcher"
    relax_ssl: bool = False
    show_progress: bool = True

    def effective_request_delay(self) -> float:
        if self.request_delay is not None:
            return self.request_delay
        return 0.2 if self.api_key else 0.34


def load_config_from_env(
    *,
    email: Optional[str] = None,
    api_key: Optional[str] = None,
    **overrides,
) -> FetchConfig:
    """
    从环境变量与显式参数构建配置。

    环境变量:
        NCBI_EMAIL   : NCBI 联系邮箱（必填，若未传入 email）
        NCBI_API_KEY : NCBI API Key（可选）
    """
    resolved_email = email or os.environ.get("NCBI_EMAIL")
    if not resolved_email:
        raise ValueError("缺少 NCBI 邮箱：请设置 NCBI_EMAIL 环境变量或传入 email 参数。")

    resolved_api_key = api_key if api_key is not None else os.environ.get("NCBI_API_KEY")

    defaults = {
        "email": resolved_email,
        "api_key": resolved_api_key or None,
    }
    defaults.update(overrides)
    return FetchConfig(**defaults)
