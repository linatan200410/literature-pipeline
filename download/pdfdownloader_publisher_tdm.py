#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
出版商 TDM API 全文下载器（pipeline/download/pdfdownloader_publisher_tdm.py）

适用场景：机构已订阅 Wiley / Elsevier，并持有 TDM API Token。

路由规则：
  - Wiley DOI 前缀（10.1002/、10.1111/、10.1046/）→ Wiley TDM API
  - Elsevier DOI 前缀（10.1016/）→ Elsevier TDM API
  - 其他出版商：不尝试，直接记为失败

凭证（必填其一）：
  - 环境变量 TDM_API_TOKEN（推荐）
  - 命令行 --tdm-api-token

输入 CSV 需含 DOI 列（默认列名 DOI）；也支持 pubmed / auto 模式。

开放获取下载（Unpaywall/PMC）请使用 pdfdownloader_open_access.py。
详见 pipeline/download/README.md。
"""

import html
import json
import os
import re
import time
import random
import requests
import pandas as pd
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse, quote
from pathlib import Path
import logging
from typing import Optional, List, Dict
from xml.etree import ElementTree as ET

# 出版商 DOI 前缀（用于路由）
WILEY_DOI_PREFIXES = ("10.1002/", "10.1111/", "10.1046/")
ELSEVIER_DOI_PREFIXES = ("10.1016/",)

# 商业出版商网页：403 为指纹识别拦截，重试无意义，直接跳过
FINGERPRINT_BLOCKED_DOMAINS = (
    "onlinelibrary.wiley.com",
    "sciencedirect.com",
    "linkinghub.elsevier.com",
    "www.sciencedirect.com",
)

# TDM / API 域名：403/401 多为权限问题，不做无意义重试
API_NO_RETRY_DOMAINS = (
    "api.wiley.com",
    "api.elsevier.com",
)

RATE_LIMIT_LOW_THRESHOLD = 5

# 条目间随机等待（秒）
ITEM_WAIT_MIN = 3.0
ITEM_WAIT_MAX = 5.0
# 大批量运行：累计 2000 / 4000 / 8000 篇时各休息 3–5 分钟
BULK_REST_MILESTONES = (2000, 4000, 8000)
BULK_REST_MIN = 180.0   # 3 分钟
BULK_REST_MAX = 300.0   # 5 分钟

_SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DOI_COLUMN = "DOI"
DEFAULT_MODE = "doi"
CHECKPOINT_FILENAME = ".download_checkpoint.json"

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pdf_download.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class PdfDownloader:
    """PDF下载器类"""
    
    def __init__(
        self,
        csv_path: str,
        output_dir: str = "pdfs",
        delay: float = 0.6,
        unpaywall_email: str = "your_email@example.com",
        ncbi_api_key: Optional[str] = None,
        proxy: Optional[str] = None,
        shuffle: bool = False,
        debug: bool = True,
        use_scihub: bool = False,
        tdm_api_token: Optional[str] = None,
        wiley_tdm_token: Optional[str] = None,
        publisher_filter: Optional[str] = None,
    ):
        """
        初始化PDF下载器
        
        参数:
            csv_path: CSV文件路径
            output_dir: PDF保存目录
            delay: 请求间隔（秒），用于域名节流基准
            unpaywall_email: Unpaywall API需要的邮箱地址
            debug: 开启 DEBUG 日志
            use_scihub: 是否启用 Sci-Hub（默认关闭，优先级最低）
            tdm_api_token: Wiley / Elsevier 共用 TDM API Token
            wiley_tdm_token: 已废弃，与 tdm_api_token 等价（向后兼容）
            publisher_filter: 仅处理指定出版商（wiley / elsevier / other）
        """
        self.csv_path = csv_path
        self.output_dir = Path(output_dir)
        self.delay = delay
        self.unpaywall_email = unpaywall_email
        self.ncbi_api_key = (ncbi_api_key or "").strip() or None
        self.shuffle = shuffle
        self.debug = debug
        self.use_scihub = use_scihub
        self.tdm_api_token = self._resolve_tdm_token(tdm_api_token, wiley_tdm_token)
        self.publisher_filter = (publisher_filter or "").strip().lower() or None
        if debug:
            logger.setLevel(logging.DEBUG)
        self.session = requests.Session()
        self.proxy = proxy
        if self.proxy:
            logger.info("已启用单代理（未使用代理池）")

        self.session.headers.update({
            'Accept': 'application/xml,text/xml,application/json,application/pdf,text/html,*/*',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
        })

        # 每个域名的最小间隔秒数，降低频率；基于 delay 设置下限（缩短但保留防护）
        self.per_domain_min_gap = max(0.6, self.delay * 0.7)
        self._last_request_time: Dict[str, float] = {}
        self.domain_penalty: Dict[str, float] = {}
        # 域名级冷却：若触发 403/429，则对该域名施加更强的等待窗口
        self.domain_block_until: Dict[str, float] = {}
        self.block_cooldown_base = max(20.0, self.delay * 10.0)
        self.default_referer = "https://pubmed.ncbi.nlm.nih.gov/"
        
        # 创建输出目录
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        # 统计信息
        self.stats = {
            'total': 0,
            'success': 0,
            'failed': 0,
            'no_fulltext': 0,
            'skipped': 0,
            'pmc_xml_success': 0,
            'unpaywall_success': 0,
            'wiley_tdm_success': 0,
            'elsevier_tdm_success': 0,
            'unsupported_publisher': 0,
            'pmc_pdf_success': 0,
            'scihub_success': 0,
            'other_success': 0
        }
        
        # 失败记录
        self.failed_downloads = []

        # 本批次已触发的大批量休息节点（2000 / 4000 / 8000）
        self._bulk_rest_triggered: set = set()
        
        # SciHub 镜像列表（定期更新）
        self.scihub_mirrors = [
            # 常见域名（可用性会波动，按“更常见/更可能可用”排序）
            "https://sci-hub.st",
            "https://sci-hub.se",
            "https://sci-hub.ru",
            "https://sci-hub.ee",
            "https://sci-hub.wf",
            "https://sci-hub.ren",
            # 兼容部分镜像仅支持 http 的情况
            "http://sci-hub.st",
            "http://sci-hub.se",
        ]

    @staticmethod
    def _resolve_tdm_token(
        tdm_api_token: Optional[str] = None,
        wiley_tdm_token: Optional[str] = None,
    ) -> Optional[str]:
        """Wiley / Elsevier 共用 Token；兼容旧参数与环境变量名。"""
        for candidate in (
            tdm_api_token,
            wiley_tdm_token,
            os.environ.get("TDM_API_TOKEN"),
            os.environ.get("WILEY_TDM_TOKEN"),
            os.environ.get("ELSEVIER_API_KEY"),
        ):
            if candidate and str(candidate).strip():
                return str(candidate).strip()
        return None

    def _wait_between_items(self):
        """每条文献处理后的随机等待（3–5 秒）。"""
        wait = random.uniform(ITEM_WAIT_MIN, ITEM_WAIT_MAX)
        logger.debug(f"条目间隔等待 {wait:.1f}s")
        time.sleep(wait)

    def _maybe_bulk_rest(self, cumulative_count: int):
        """累计处理达 2000 / 4000 / 8000 篇时，各休息 3–5 分钟。"""
        if cumulative_count not in BULK_REST_MILESTONES:
            return
        if cumulative_count in self._bulk_rest_triggered:
            return
        self._bulk_rest_triggered.add(cumulative_count)
        wait = random.uniform(BULK_REST_MIN, BULK_REST_MAX)
        logger.info(
            f"大批量运行休息: 累计已处理 {cumulative_count} 篇，"
            f"长等待 {wait:.0f}s（{wait / 60:.1f} 分钟）"
        )
        time.sleep(wait)

    @staticmethod
    def detect_publisher(doi: str) -> str:
        """根据 DOI 前缀判断出版商：wiley / elsevier / other。"""
        doi_lower = doi.lower()
        if doi_lower.startswith(WILEY_DOI_PREFIXES):
            return "wiley"
        if doi_lower.startswith(ELSEVIER_DOI_PREFIXES):
            return "elsevier"
        return "other"

    @staticmethod
    def _domain_of(url: str) -> str:
        return urlparse(url).netloc.lower()

    def _is_fingerprint_blocked_url(self, url: str) -> bool:
        """商业出版商网页直连，403 无法通过冷却绕过。"""
        domain = self._domain_of(url)
        return any(blocked in domain for blocked in FINGERPRINT_BLOCKED_DOMAINS)

    def _is_api_no_retry_domain(self, url: str) -> bool:
        domain = self._domain_of(url)
        return any(api_host in domain for api_host in API_NO_RETRY_DOMAINS)

    @staticmethod
    def _encode_doi_for_tdm_api(doi: str) -> str:
        """
        将 DOI 编码为 TDM API 路径片段。
        处理早期 SICI 型 DOI 中的括号、尖括号、分号等特殊字符。
        """
        return quote(doi.strip(), safe="")

    def _wait_if_rate_limit_low(self, response: requests.Response, label: str = "API"):
        """
        读取 X-RateLimit-Remaining / X-RateLimit-Reset（及 Elsevier 变体），
        配额极低时主动等待至 Reset。
        """
        header_pairs = (
            ("X-RateLimit-Remaining", "X-RateLimit-Reset"),
            ("X-ELS-RateLimit-Remaining", "X-ELS-RateLimit-Reset"),
            ("RateLimit-Remaining", "RateLimit-Reset"),
        )
        remaining_val = None
        reset_val = None
        for rem_key, reset_key in header_pairs:
            if rem_key in response.headers:
                remaining_val = response.headers.get(rem_key)
                reset_val = response.headers.get(reset_key)
                break
        if remaining_val is None:
            return
        try:
            remaining = int(remaining_val)
        except (TypeError, ValueError):
            return
        if remaining > RATE_LIMIT_LOW_THRESHOLD:
            logger.debug(f"[{label}] RateLimit-Remaining={remaining}")
            return
        wait_seconds = 30.0
        if reset_val:
            try:
                reset_ts = float(reset_val)
                if reset_ts > 1e12:
                    reset_ts /= 1000.0
                wait_seconds = max(1.0, reset_ts - time.time() + 1.0)
            except (TypeError, ValueError):
                pass
        logger.warning(
            f"[{label}] RateLimit-Remaining={remaining} 过低，等待 {wait_seconds:.0f}s 至配额重置"
        )
        time.sleep(wait_seconds)

    def _throttle(self, domain: str):
        """对同一域名做最小时间间隔的节流，降低访问频率。"""
        if not domain:
            return
        now = time.time()
        block_until = self.domain_block_until.get(domain)
        if block_until and now < block_until:
            wait = block_until - now
            time.sleep(wait + random.uniform(0.2, 0.6))
            now = time.time()
        last = self._last_request_time.get(domain)
        penalty = self.domain_penalty.get(domain, 0.0)
        if last:
            wait = self.per_domain_min_gap * (1 + penalty) - (now - last)
            if wait > 0:
                time.sleep(wait + random.uniform(0.1, 0.3))
        self._last_request_time[domain] = time.time()

    def _mark_penalty(self, domain: str, blocked: bool):
        """根据响应情况调整域名的额外等待权重。"""
        if not domain:
            return
        if blocked:
            self.domain_penalty[domain] = min(self.domain_penalty.get(domain, 0.0) + 0.5, 3.0)
        else:
            # 成功时逐步恢复
            self.domain_penalty[domain] = max(self.domain_penalty.get(domain, 0.0) - 0.5, 0.0)

    def _safe_request(
        self,
        url: str,
        method: str = "get",
        referer: Optional[str] = None,
        max_retries: int = 3,
        timeout: int = 15,
        **kwargs,
    ) -> Optional[requests.Response]:
        """
        统一的请求入口：自动节流、带重试和指数退避。
        """
        domain = self._domain_of(url)
        for attempt in range(max_retries):
            self._throttle(domain)

            base_headers = kwargs.get("headers") or {}
            headers = {**self.session.headers, **base_headers}
            if referer:
                headers.setdefault("Referer", referer)
            else:
                headers.setdefault("Referer", self.default_referer)

            attempt_kwargs = {k: v for k, v in kwargs.items() if k != "headers"}
            attempt_kwargs["headers"] = headers
            attempt_kwargs.setdefault("allow_redirects", True)
            if self.proxy:
                attempt_kwargs["proxies"] = {"http": self.proxy, "https": self.proxy}

            # NCBI E-utilities 支持 api_key 参数：提升配额与速率；无 key 也可用（更低限额）
            if self.ncbi_api_key:
                netloc = domain
                path = urlparse(url).path.lower()
                is_ncbi_eutils = ("eutils.ncbi.nlm.nih.gov" in netloc) or (("ncbi.nlm.nih.gov" in netloc) and ("/entrez/eutils/" in path))
                if is_ncbi_eutils:
                    if "params" in attempt_kwargs and isinstance(attempt_kwargs["params"], dict):
                        attempt_kwargs["params"].setdefault("api_key", self.ncbi_api_key)
                    else:
                        attempt_kwargs["params"] = {"api_key": self.ncbi_api_key}

            try:
                resp = getattr(self.session, method)(url, timeout=timeout, **attempt_kwargs)
                self._wait_if_rate_limit_low(resp, label=domain)

                if resp.status_code == 403:
                    if self._is_fingerprint_blocked_url(url) or self._is_api_no_retry_domain(url):
                        logger.warning(f"收到 403，商业/API 站点直接跳过（不重试）: {url}")
                        return None
                    self._mark_penalty(domain, blocked=True)
                    cooldown = self.block_cooldown_base * (1.0 + 0.5 * attempt) + random.uniform(2.0, 8.0)
                    self.domain_block_until[domain] = time.time() + cooldown
                    logger.warning(f"收到 403，对域名 {domain} 冷却 {cooldown:.1f}s 后重试: {url}")
                    time.sleep(min(3.0, cooldown))
                    continue

                if resp.status_code == 429:
                    self._mark_penalty(domain, blocked=True)
                    self._wait_if_rate_limit_low(resp, label=domain)
                    logger.warning(f"收到 429，等待后重试: {url}")
                    continue

                resp.raise_for_status()
                self._mark_penalty(domain, blocked=False)
                return resp

            except requests.RequestException as e:
                if attempt == max_retries - 1:
                    logger.debug(f"请求失败且达到重试上限: {url} - {e}")
                    return None
                backoff = 2 ** attempt + random.uniform(0.2, 0.8)
                logger.debug(f"请求失败，将在 {backoff:.1f}s 后重试: {url} - {e}")
                time.sleep(backoff)

        return None
    
    def load_csv(self) -> pd.DataFrame:
        """加载CSV文件"""
        try:
            df = pd.read_csv(self.csv_path, encoding='utf-8', low_memory=False)
            logger.info(f"成功加载CSV文件: {len(df)} 条记录")
            return df
        except Exception as e:
            logger.error(f"加载CSV文件失败: {e}")
            raise
    
    def extract_doi_from_pubmed(self, soup: BeautifulSoup) -> Optional[str]:
        """
        从PubMed页面提取DOI
        
        参数:
            soup: BeautifulSoup解析对象
            
        返回:
            DOI字符串，如果未找到返回None
        """
        # 方法1: 查找DOI链接
        doi_links = soup.find_all('a', href=re.compile(r'doi\.org|dx\.doi\.org', re.I))
        for link in doi_links:
            href = link.get('href', '')
            # 提取DOI
            doi_match = re.search(r'doi\.org/(.+)', href, re.I)
            if doi_match:
                doi = doi_match.group(1).strip()
                return doi
        
        # 方法2: 查找包含"DOI"的文本
        doi_elements = soup.find_all(string=re.compile(r'DOI[:\s]+', re.I))
        for element in doi_elements:
            parent = element.parent
            if parent:
                text = parent.get_text()
                doi_match = re.search(r'DOI[:\s]+([0-9]+\.[0-9]+/[^\s]+)', text, re.I)
                if doi_match:
                    doi = doi_match.group(1).strip()
                    return doi
        
        # 方法3: 查找meta标签中的DOI
        meta_doi = soup.find('meta', {'name': re.compile(r'citation_doi|dc\.identifier', re.I)})
        if meta_doi:
            doi = meta_doi.get('content', '')
            if doi:
                return doi.strip()
        
        # 方法4: 查找所有包含DOI格式的文本
        all_text = soup.get_text()
        doi_pattern = r'\b(10\.\d+/[^\s]+)'
        doi_matches = re.findall(doi_pattern, all_text)
        if doi_matches:
            # 返回第一个匹配的DOI
            return doi_matches[0].strip()
        
        return None
    
    def get_scihub_pdf(self, doi: Optional[str] = None, pmid: Optional[str] = None) -> Optional[str]:
        """
        从 SciHub 尝试获取 PDF（最后备选方案）
        
        参数:
            doi: DOI字符串（优先使用）
            pmid: PMID（如果没有DOI则使用）
            
        返回:
            PDF直接下载链接，如果失败返回None
        """
        if not doi and not pmid:
            return None
        
        # 优先使用 DOI
        identifier = doi if doi else f"pmid:{pmid}"
        
        for mirror in self.scihub_mirrors:
            try:
                # Sci-Hub 访问随机等待：避免固定节奏触发风控（每次镜像尝试前都等待）
                # 等待区间与全局 delay 相关：delay 越大，随机等待也会相应放大
                scihub_wait = max(0.8, self.delay * 0.8) + random.uniform(0.2, max(0.8, self.delay * 2.0))
                time.sleep(scihub_wait)

                # 构造 SciHub URL
                scihub_url = f"{mirror}/{identifier}"
                logger.info(f"尝试 SciHub 镜像: {mirror}")
                
                # 访问 SciHub 页面，显式模拟浏览器
                response = self._safe_request(
                    scihub_url,
                    method="get",
                    timeout=15,
                    referer=mirror,
                    headers={
                        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
                        "Upgrade-Insecure-Requests": "1",
                    },
                )
                if not response:
                    # 失败后切换镜像前也做轻量随机等待
                    time.sleep(random.uniform(0.3, 1.2))
                    continue
                
                # 镜像被封（403/429），尝试下一个镜像前稍作等待
                if response.status_code in (403, 429):
                    logger.warning(f"SciHub 镜像 {mirror} 返回 {response.status_code}，切换下一个镜像")
                    time.sleep(max(1.0, self.delay) + random.uniform(0.6, 2.0))
                    continue
                
                # 检查是否是 PDF 直接链接
                content_type = response.headers.get('Content-Type', '').lower()
                if 'pdf' in content_type:
                    logger.info(f"SciHub 返回直接 PDF 链接: {scihub_url}")
                    return scihub_url
                
                # 解析 HTML 查找 PDF 链接
                soup = BeautifulSoup(response.text, 'html.parser')
                
                # 方法1: 查找 id="pdf" 的 iframe 或 embed
                pdf_element = soup.find('iframe', id='pdf') or soup.find('embed', id='pdf')
                if pdf_element:
                    pdf_src = pdf_element.get('src', '')
                    if pdf_src:
                        if pdf_src.startswith('//'):
                            pdf_url = f"https:{pdf_src}"
                        elif pdf_src.startswith('/'):
                            pdf_url = urljoin(mirror, pdf_src)
                        else:
                            pdf_url = urljoin(scihub_url, pdf_src)
                        logger.info(f"从 SciHub 页面提取到 PDF 链接: {pdf_url}")
                        return pdf_url
                
                # 方法2: 查找包含 "pdf" 的链接
                pdf_links = soup.find_all('a', href=re.compile(r'\.pdf$|pdf', re.I))
                if pdf_links:
                    pdf_url = urljoin(scihub_url, pdf_links[0].get('href'))
                    logger.info(f"从 SciHub 页面找到 PDF 链接: {pdf_url}")
                    return pdf_url
                
                # 方法3: 查找所有链接，寻找 PDF
                all_links = soup.find_all('a', href=True)
                for link in all_links:
                    href = link.get('href', '')
                    if '.pdf' in href.lower():
                        pdf_url = urljoin(scihub_url, href)
                        logger.info(f"从 SciHub 页面找到 PDF 链接: {pdf_url}")
                        return pdf_url
                
            except requests.RequestException as e:
                logger.debug(f"SciHub 镜像 {mirror} 失败: {e}")
                continue
            except Exception as e:
                logger.debug(f"解析 SciHub 响应失败: {e}")
                continue
        
        return None
    
    def extract_pdf_from_html(self, html_url: str) -> Optional[str]:
        """
        从HTML页面中提取PDF下载链接
        
        参数:
            html_url: HTML页面URL
            
        返回:
            PDF直接下载链接，如果失败返回None
        """
        if self._is_fingerprint_blocked_url(html_url):
            logger.warning(f"跳过商业出版商网页 HTML 解析: {html_url}")
            return None
        try:
            logger.info(f"访问HTML页面查找PDF链接: {html_url}")
            response = self._safe_request(html_url, timeout=15, referer=self.default_referer)
            if not response:
                return None
            
            # 检查Content-Type
            content_type = response.headers.get('Content-Type', '').lower()
            if 'pdf' in content_type:
                # 直接是PDF，返回URL
                return html_url
            
            # 解析HTML
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 方法1: 查找包含"pdf"、"download"等关键词的链接
            pdf_keywords = ['pdf', 'download pdf', 'full text pdf', 'article pdf', 
                          'download article', 'get pdf', 'view pdf']
            
            for keyword in pdf_keywords:
                # 查找包含关键词的链接
                links = soup.find_all('a', href=True, string=re.compile(keyword, re.I))
                for link in links:
                    href = link.get('href', '')
                    if href:
                        full_url = urljoin(html_url, href)
                        if full_url.endswith('.pdf') or 'pdf' in href.lower():
                            logger.info(f"在HTML中找到PDF链接: {full_url}")
                            return full_url
                
                # 查找包含关键词的按钮或div中的链接
                elements = soup.find_all(['a', 'button', 'div'], 
                                       string=re.compile(keyword, re.I))
                for element in elements:
                    # 查找父元素或子元素中的链接
                    link = element.find('a', href=True) if element.name != 'a' else element
                    if link and link.get('href'):
                        href = link.get('href')
                        full_url = urljoin(html_url, href)
                        if full_url.endswith('.pdf') or 'pdf' in href.lower():
                            logger.info(f"在HTML中找到PDF链接: {full_url}")
                            return full_url
            
            # 方法2: 查找所有以.pdf结尾的链接
            pdf_links = soup.find_all('a', href=re.compile(r'\.pdf$', re.I))
            if pdf_links:
                pdf_url = urljoin(html_url, pdf_links[0].get('href'))
                logger.info(f"在HTML中找到PDF链接: {pdf_url}")
                return pdf_url
            
            # 方法3: 查找包含"pdf"的href
            all_links = soup.find_all('a', href=re.compile(r'pdf', re.I))
            for link in all_links:
                href = link.get('href', '')
                if href and not href.startswith('#'):
                    full_url = urljoin(html_url, href)
                    logger.info(f"在HTML中找到PDF链接: {full_url}")
                    return full_url
            
            # 方法4: 查找data-pdf-url等属性
            elements_with_pdf = soup.find_all(attrs={'data-pdf-url': True})
            if elements_with_pdf:
                pdf_url = elements_with_pdf[0].get('data-pdf-url')
                if pdf_url:
                    full_url = urljoin(html_url, pdf_url)
                    logger.info(f"在HTML属性中找到PDF链接: {full_url}")
                    return full_url
            
            # 方法5: 查找 iframe 或 embed 标签中的 PDF
            pdf_iframe = soup.find('iframe', src=re.compile(r'\.pdf', re.I))
            if pdf_iframe:
                pdf_url = urljoin(html_url, pdf_iframe.get('src', ''))
                logger.info(f"在iframe中找到PDF链接: {pdf_url}")
                return pdf_url
            
            pdf_embed = soup.find('embed', src=re.compile(r'\.pdf', re.I))
            if pdf_embed:
                pdf_url = urljoin(html_url, pdf_embed.get('src', ''))
                logger.info(f"在embed中找到PDF链接: {pdf_url}")
                return pdf_url
            
            # 方法6: 查找 meta refresh 重定向到 PDF
            meta_refresh = soup.find('meta', attrs={'http-equiv': re.compile(r'refresh', re.I)})
            if meta_refresh:
                content = meta_refresh.get('content', '')
                url_match = re.search(r'url=(.+)', content, re.I)
                if url_match:
                    redirect_url = url_match.group(1).strip('"\';')
                    if redirect_url.endswith('.pdf'):
                        full_url = urljoin(html_url, redirect_url)
                        logger.info(f"在meta refresh中找到PDF链接: {full_url}")
                        return full_url
            
            # 方法7: 查找JavaScript中的PDF URL（常见于一些学术网站）
            scripts = soup.find_all('script')
            for script in scripts:
                if script.string:
                    # 查找包含PDF URL的模式
                    pdf_patterns = [
                        r'["\']([^"\']+\.pdf)["\']',
                        r'url["\']?\s*[:=]\s*["\']([^"\']+\.pdf)["\']',
                        r'src["\']?\s*[:=]\s*["\']([^"\']+\.pdf)["\']',
                    ]
                    for pattern in pdf_patterns:
                        matches = re.findall(pattern, script.string, re.I)
                        if matches:
                            pdf_url = urljoin(html_url, matches[0])
                            logger.info(f"在JavaScript中找到PDF链接: {pdf_url}")
                            return pdf_url
            
            logger.warning(f"在HTML页面中未找到PDF链接: {html_url}")
            return None
            
        except requests.RequestException as e:
            logger.debug(f"访问HTML页面失败: {e}")
            return None
        except Exception as e:
            logger.debug(f"解析HTML页面失败: {e}")
            return None
    
    def get_unpaywall_pdf(self, doi: str) -> Optional[str]:
        """
        使用Unpaywall API获取开放获取的PDF链接
        
        参数:
            doi: DOI字符串
            
        返回:
            PDF直接下载链接，如果失败返回None
        """
        try:
            # Unpaywall API端点
            api_url = f"https://api.unpaywall.org/v2/{doi}"
            params = {'email': self.unpaywall_email}
            
            response = self._safe_request(api_url, params=params, timeout=10)
            if not response:
                return None
            
            data = response.json()
            
            # 检查是否有开放获取的PDF
            if data.get('is_oa', False):
                # 优先选择最佳PDF链接
                best_url = None
                best_location = None
                
                # 查找OA位置中的PDF链接
                oa_locations = data.get('oa_locations', [])
                for location in oa_locations:
                    pdf_url = location.get('url_for_pdf')
                    if pdf_url:
                        # 优先选择repository（通常是更可靠的来源）
                        if location.get('repository_institution') or 'repository' in location.get('url', '').lower():
                            best_url = pdf_url
                            best_location = location
                            break
                        elif not best_url:
                            best_url = pdf_url
                            best_location = location
                
                # 如果没有找到url_for_pdf，尝试使用url_for_landing_page
                if not best_url:
                    for location in oa_locations:
                        landing_url = location.get('url_for_landing_page')
                        if landing_url:
                            best_url = landing_url
                            best_location = location
                            break
                
                if best_url:
                    # 检查URL是否是HTML页面
                    # 先尝试HEAD请求检查Content-Type
                    try:
                        head_response = self._safe_request(best_url, method="head", timeout=10, allow_redirects=True)
                        if head_response is None:
                            raise requests.RequestException("HEAD 请求失败")
                        content_type = head_response.headers.get('Content-Type', '').lower()
                        
                        # 如果是HTML，需要从HTML中提取PDF链接
                        if 'text/html' in content_type or best_url.endswith('.html') or not best_url.endswith('.pdf'):
                            logger.info(f"Unpaywall返回的是HTML页面，尝试提取PDF链接: {best_url}")
                            pdf_link = self.extract_pdf_from_html(best_url)
                            if pdf_link:
                                return pdf_link
                            else:
                                # 如果提取失败，但URL可能是PDF，仍然尝试
                                logger.warning(f"无法从HTML提取PDF，尝试直接使用URL: {best_url}")
                                return best_url
                        else:
                            # 直接是PDF链接
                            logger.info(f"Unpaywall找到PDF链接: {best_url}")
                            return best_url
                    except:
                        # HEAD请求失败，尝试直接访问
                        # 如果URL看起来像HTML，尝试提取
                        if not best_url.endswith('.pdf') and ('html' in best_url.lower() or 'article' in best_url.lower()):
                            logger.info(f"Unpaywall返回的可能是HTML页面，尝试提取PDF链接: {best_url}")
                            pdf_link = self.extract_pdf_from_html(best_url)
                            if pdf_link:
                                return pdf_link
                        
                        # 否则直接返回URL，让下载函数处理
                        logger.info(f"Unpaywall找到链接: {best_url}")
                        return best_url
            
            return None
            
        except requests.RequestException as e:
            logger.debug(f"Unpaywall API请求失败: {e}")
            return None
        except Exception as e:
            logger.debug(f"解析Unpaywall响应失败: {e}")
            return None

    @staticmethod
    def _normalize_doi(raw: str) -> Optional[str]:
        """清理 DOI：移除 doi.org 前缀、HTML 实体、空白、明显无效值。"""
        if raw is None:
            return None
        doi = html.unescape(str(raw).strip())
        if not doi:
            return None
        doi = re.sub(r'^https?://(dx\.)?doi\.org/', '', doi, flags=re.I).strip()
        doi = doi.replace("DOI:", "").replace("doi:", "").strip()
        if not doi or doi.lower() in {"n/a", "na", "nan", "none"}:
            return None
        if not re.match(r'^10\.\d+/', doi):
            return None
        return doi

    def _wiley_tdm_url(self, doi: str) -> str:
        """构造 Wiley TDM API 下载 URL（DOI 全量 URL 编码）。"""
        encoded = self._encode_doi_for_tdm_api(doi)
        return f"https://api.wiley.com/onlinelibrary/tdm/v1/articles/{encoded}"

    def _elsevier_tdm_url(self, doi: str) -> str:
        """构造 Elsevier TDM API 下载 URL（DOI 全量 URL 编码）。"""
        encoded = self._encode_doi_for_tdm_api(doi)
        return f"https://api.elsevier.com/content/article/doi/{encoded}"

    def _validate_saved_pdf(self, output_path: Path, doi: str, label: str) -> bool:
        """校验已保存文件是否为有效 PDF。"""
        if not output_path.exists() or output_path.stat().st_size < 1000:
            output_path.unlink(missing_ok=True)
            logger.warning(f"{label} 下载文件过小: {doi}")
            return False
        with open(output_path, "rb") as f:
            if f.read(4) != b"%PDF":
                output_path.unlink(missing_ok=True)
                logger.warning(f"{label} 响应非 PDF: {doi}")
                return False
        return True

    def _stream_response_to_file(self, response: requests.Response, output_path: Path) -> None:
        with open(output_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)

    def download_via_wiley_tdm(self, doi: str, output_path: Path) -> bool:
        """
        通过 Wiley TDM API 下载 PDF。
        需要机构订阅权限及有效的 TDM Token。
        """
        if not self.tdm_api_token:
            logger.warning("未配置 TDM API Token（--tdm-api-token 或环境变量 TDM_API_TOKEN）")
            return False

        doi_norm = self._normalize_doi(doi) or doi
        api_url = self._wiley_tdm_url(doi_norm)
        headers = {"Wiley-TDM-Client-Token": self.tdm_api_token}
        logger.info(f"尝试 Wiley TDM API: {doi_norm}")
        logger.debug(f"Wiley TDM URL: {api_url}")
        try:
            self._throttle("api.wiley.com")
            req_kwargs = {"headers": headers, "timeout": 60, "allow_redirects": True, "stream": True}
            if self.proxy:
                req_kwargs["proxies"] = {"http": self.proxy, "https": self.proxy}
            response = self.session.get(api_url, **req_kwargs)
            self._wait_if_rate_limit_low(response, label="Wiley TDM")
            if response.status_code in (401, 403):
                logger.warning(
                    f"Wiley TDM 访问被拒绝 ({response.status_code})，请检查 Token 与机构 IP: {doi_norm}"
                )
                return False
            if response.status_code == 404:
                logger.warning(f"Wiley TDM 未找到文章: {doi_norm}")
                return False
            if response.status_code == 429:
                self._wait_if_rate_limit_low(response, label="Wiley TDM")
                logger.warning(f"Wiley TDM 触发限速，已等待后放弃本次: {doi_norm}")
                return False
            response.raise_for_status()

            self._stream_response_to_file(response, output_path)
            if not self._validate_saved_pdf(output_path, doi, "Wiley TDM"):
                return False
            logger.info(f"Wiley TDM 下载成功: {output_path}")
            return True
        except requests.RequestException as e:
            logger.warning(f"Wiley TDM 请求失败 {doi}: {e}")
            return False

    def download_via_elsevier_tdm(self, doi: str, output_path: Path) -> bool:
        """
        通过 Elsevier TDM API 下载 PDF。
        与 Wiley 共用同一 TDM API Token（请求头为 X-ELS-APIKey）。
        """
        if not self.tdm_api_token:
            logger.warning("未配置 TDM API Token（--tdm-api-token 或环境变量 TDM_API_TOKEN）")
            return False

        doi_norm = self._normalize_doi(doi) or doi
        api_url = self._elsevier_tdm_url(doi_norm)
        headers = {
            "X-ELS-APIKey": self.tdm_api_token,
            "Accept": "application/pdf",
        }
        params = {"httpAccept": "application/pdf"}
        logger.info(f"尝试 Elsevier TDM API: {doi_norm}")
        logger.debug(f"Elsevier TDM URL: {api_url}")
        try:
            self._throttle("api.elsevier.com")
            req_kwargs = {
                "headers": headers,
                "params": params,
                "timeout": 60,
                "allow_redirects": True,
                "stream": True,
            }
            if self.proxy:
                req_kwargs["proxies"] = {"http": self.proxy, "https": self.proxy}
            response = self.session.get(api_url, **req_kwargs)
            self._wait_if_rate_limit_low(response, label="Elsevier TDM")
            if response.status_code in (401, 403):
                logger.warning(
                    f"Elsevier TDM 访问被拒绝 ({response.status_code})，请检查 Token 与机构 IP: {doi_norm}"
                )
                return False
            if response.status_code == 404:
                logger.warning(f"Elsevier TDM 未找到文章: {doi_norm}")
                return False
            if response.status_code == 429:
                self._wait_if_rate_limit_low(response, label="Elsevier TDM")
                logger.warning(f"Elsevier TDM 触发限速，已等待后放弃本次: {doi_norm}")
                return False
            response.raise_for_status()

            self._stream_response_to_file(response, output_path)
            if not self._validate_saved_pdf(output_path, doi, "Elsevier TDM"):
                return False
            logger.info(f"Elsevier TDM 下载成功: {output_path}")
            return True
        except requests.RequestException as e:
            logger.warning(f"Elsevier TDM 请求失败 {doi}: {e}")
            return False

    @staticmethod
    def _short_hash(text: str) -> str:
        """短 hash，用于文件名去重（避免生成超长 hash）。"""
        import hashlib
        return hashlib.sha1(text.encode("utf-8")).hexdigest()[:10]

    def _make_output_path(
        self, pmid: Optional[str] = None, doi: Optional[str] = None, ext: str = "xml"
    ) -> Path:
        """根据 PMID/DOI 生成输出路径（.xml 或 .pdf）。"""
        ext = ext.lstrip(".")
        if pmid:
            return self.output_dir / f"{pmid}.{ext}"
        h = self._short_hash(doi or "")
        safe = re.sub(r'[^0-9A-Za-z._-]+', '_', doi or "")[:80].strip("_")
        if not safe:
            safe = f"doi_{h}"
        return self.output_dir / f"{safe}_{h}.{ext}"

    def _find_existing_output(self, pmid: Optional[str] = None, doi: Optional[str] = None) -> Optional[Path]:
        """若已有 XML 或 PDF 则返回路径。"""
        for ext in ("xml", "pdf"):
            path = self._make_output_path(pmid=pmid, doi=doi, ext=ext)
            if path.exists():
                return path
        return None

    def _checkpoint_path(self) -> Path:
        return self.output_dir / CHECKPOINT_FILENAME

    def _checkpoint_meta(self, mode: str, doi_column: str) -> Dict:
        return {
            "csv_path": str(Path(self.csv_path).resolve()),
            "mode": mode,
            "doi_column": doi_column,
            "publisher_filter": self.publisher_filter,
        }

    def _load_checkpoint(self, mode: str, doi_column: str) -> Optional[Dict]:
        path = self._checkpoint_path()
        if not path.exists():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as e:
            logger.warning(f"读取断点文件失败: {e}")
            return None
        meta = self._checkpoint_meta(mode, doi_column)
        if any(data.get(k) != v for k, v in meta.items()):
            logger.info("断点文件与当前任务配置不一致，将忽略旧断点")
            return None
        return data

    def _save_checkpoint(self, mode: str, doi_column: str, next_index: int, last_pmid: str = "", last_doi: str = ""):
        payload = {
            **self._checkpoint_meta(mode, doi_column),
            "next_index": next_index,
            "last_pmid": last_pmid,
            "last_doi": last_doi,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        self._checkpoint_path().write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    @staticmethod
    def is_complete_pmc_xml(xml_text: str) -> bool:
        """判断 PMC JATS XML 是否结构完整（含非空 body）。"""
        try:
            root = ET.fromstring(xml_text.encode("utf-8"))
        except ET.ParseError:
            return False
        body = root.find(".//{*}body")
        if body is None:
            return False
        body_text = "".join(body.itertext()).strip()
        return len(body_text) >= 100

    def fetch_pmc_xml(self, pmc_id: str) -> Optional[str]:
        """通过 NCBI eFetch 获取 PMC 全文 XML。"""
        numeric_id = re.sub(r"[^0-9]", "", pmc_id)
        api_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
        params = {"db": "pmc", "id": numeric_id, "rettype": "xml", "retmode": "xml"}
        response = self._safe_request(api_url, params=params, timeout=30)
        if response and response.text.strip().startswith("<"):
            return response.text
        return None

    def resolve_pmcid_by_doi(self, doi: str) -> Optional[str]:
        """通过 DOI 在 PMC 库中检索 PMCID。"""
        api_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
        params = {"db": "pmc", "term": f"{doi}[doi]", "retmode": "json", "retmax": 1}
        response = self._safe_request(api_url, params=params, timeout=10)
        if not response:
            return None
        try:
            ids = response.json().get("esearchresult", {}).get("idlist", [])
            if ids:
                pmc_id = f"PMC{ids[0]}"
                logger.info(f"通过 DOI 找到 PMC: {pmc_id}")
                return pmc_id
        except Exception as e:
            logger.debug(f"esearch PMC 解析失败: {e}")
        return None

    def try_download_pmc_xml(self, pmid: Optional[str] = None, doi: Optional[str] = None) -> Optional[Path]:
        """优先获取 PMC 全文 XML（结构完整才保存）。"""
        pmc_id = None
        if pmid:
            logger.info(f"查找 PMC 全文 XML (PMID: {pmid})...")
            pmc_id = self.check_pmc_availability(str(pmid))
        if not pmc_id and doi:
            logger.info(f"通过 DOI 查找 PMC (DOI: {doi})...")
            pmc_id = self.resolve_pmcid_by_doi(doi)
        if not pmc_id:
            return None

        xml_text = self.fetch_pmc_xml(pmc_id)
        if not xml_text:
            logger.warning(f"PMC XML 获取失败: {pmc_id}")
            return None
        if not self.is_complete_pmc_xml(xml_text):
            logger.warning(f"PMC XML 无完整 body，跳过: {pmc_id}")
            return None

        output_path = self._make_output_path(pmid=pmid, doi=doi, ext="xml")
        output_path.write_text(xml_text, encoding="utf-8")
        logger.info(f"PMC 全文 XML 保存成功: {output_path}")
        self.stats["pmc_xml_success"] += 1
        return output_path

    def _download_unpaywall_pdf(self, doi: str, pdf_path: Path, publisher: str = "") -> bool:
        """通过 Unpaywall 下载 PDF。"""
        if publisher == "elsevier":
            logger.info(f"Elsevier TDM 尚未实现，使用 Unpaywall: {doi}")
        unpaywall_pdf = self.get_unpaywall_pdf(doi)
        if unpaywall_pdf and self.download_pdf(unpaywall_pdf, pdf_path):
            logger.info(f"通过 Unpaywall 成功下载 PDF: {pdf_path}")
            self.stats["unpaywall_success"] += 1
            return True
        return False

    def download_from_doi(self, doi: str, pmid: Optional[str] = None, title: str = "") -> Optional[Path]:
        """以 DOI 为主入口：Wiley / Elsevier 仅 TDM；其他出版商直接记为失败。"""
        doi_norm = self._normalize_doi(doi)
        if not doi_norm:
            return None

        publisher = self.detect_publisher(doi_norm)
        existing = self._find_existing_output(pmid=pmid, doi=doi_norm)
        if existing:
            logger.info(f"全文已存在，跳过: {existing}")
            self.stats["skipped"] += 1
            return existing

        logger.info(f"DOI {doi_norm} → 出版商: {publisher}")
        pdf_path = self._make_output_path(pmid=pmid, doi=doi_norm, ext="pdf")

        if publisher == "wiley":
            if self.download_via_wiley_tdm(doi_norm, pdf_path):
                self.stats["wiley_tdm_success"] += 1
                return pdf_path
            logger.warning(f"Wiley TDM 下载失败，记为失败: {doi_norm} - {title[:50]}")
            return None

        if publisher == "elsevier":
            if self.download_via_elsevier_tdm(doi_norm, pdf_path):
                self.stats["elsevier_tdm_success"] += 1
                return pdf_path
            logger.warning(f"Elsevier TDM 下载失败，记为失败: {doi_norm} - {title[:50]}")
            return None

        logger.info(f"非 Wiley/Elsevier 出版商，跳过下载并记为失败: {doi_norm} - {title[:50]}")
        self.stats["unsupported_publisher"] += 1
        return None
    
    def find_pdf_links(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """
        在PubMed页面中查找PDF链接
        
        参数:
            soup: BeautifulSoup解析对象
            base_url: 基础URL
            
        返回:
            PDF链接列表
        """
        pdf_links = []
        
        # 方法1: 查找"Full text links"部分的链接
        fulltext_section = soup.find('div', class_='full-text-links')
        if fulltext_section:
            links = fulltext_section.find_all('a', href=True)
            for link in links:
                href = link.get('href', '')
                text = link.get_text(strip=True).lower()
                
                # 检查是否是PDF链接
                if 'pdf' in text or 'full text' in text or 'download' in text:
                    full_url = urljoin(base_url, href)
                    if full_url not in pdf_links:
                        pdf_links.append(full_url)
        
        # 方法2: 查找所有包含"pdf"的链接
        all_links = soup.find_all('a', href=True)
        for link in all_links:
            href = link.get('href', '')
            text = link.get_text(strip=True).lower()
            
            # 检查链接是否指向PDF
            if href.endswith('.pdf') or 'pdf' in href.lower():
                full_url = urljoin(base_url, href)
                if full_url not in pdf_links:
                    pdf_links.append(full_url)
            
            # 检查文本中是否包含PDF相关关键词
            if any(keyword in text for keyword in ['pdf', 'full text', 'download pdf', 'free pdf']):
                full_url = urljoin(base_url, href)
                if full_url not in pdf_links and not any(excluded in full_url for excluded in ['#', 'javascript:']):
                    pdf_links.append(full_url)
        
        # 方法3: 查找PMC (PubMed Central) 链接
        pmc_links = soup.find_all('a', href=re.compile(r'pmc|pubmed.*central', re.I))
        for link in pmc_links:
            href = link.get('href', '')
            full_url = urljoin(base_url, href)
            # PMC链接需要进一步处理，先添加到列表
            if full_url not in pdf_links:
                pdf_links.append(full_url)
        
        # 方法4: 查找"Free article"或"Open access"链接
        free_links = soup.find_all('a', string=re.compile(r'free|open access|full text', re.I))
        for link in free_links:
            href = link.get('href', '')
            if href:
                full_url = urljoin(base_url, href)
                if full_url not in pdf_links:
                    pdf_links.append(full_url)
        
        return pdf_links

    def get_fulltext_links(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """
        从PubMed页面收集指向原文献网站的全文链接（可能是HTML落地页）
        """
        links = []

        # 1) full-text-links 区域的所有链接
        fulltext_section = soup.find('div', class_='full-text-links')
        if fulltext_section:
            for link in fulltext_section.find_all('a', href=True):
                href = link.get('href', '')
                if href and not href.startswith('#'):
                    full_url = urljoin(base_url, href)
                    if full_url not in links:
                        links.append(full_url)

        # 2) PubMed 新版页面右侧 full-text links 列表
        sidebar_links = soup.find_all('a', class_=re.compile(r'full-text.*', re.I))
        for link in sidebar_links:
            href = link.get('href', '')
            if href and not href.startswith('#'):
                full_url = urljoin(base_url, href)
                if full_url not in links:
                    links.append(full_url)

        # 3) 所有外部链接（排除 ncbi 域名），作为兜底
        all_links = soup.find_all('a', href=True)
        for link in all_links:
            href = link.get('href', '')
            if href and href.startswith('http'):
                domain = urlparse(href).netloc.lower()
                if 'ncbi.nlm.nih.gov' not in domain and 'pubmed.ncbi.nlm.nih.gov' not in domain:
                    if href not in links:
                        links.append(href)

        return links
    
    def check_pmc_availability(self, pmid: str) -> Optional[str]:
        """
        使用 NCBI E-utilities API 检查是否有 PMC 全文
        
        参数:
            pmid: PubMed ID
            
        返回:
            PMC ID（如果有全文），否则返回None
        """
        try:
            # 使用 E-utilities API 查询 PMC
            api_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/elink.fcgi"
            params = {
                'dbfrom': 'pubmed',
                'db': 'pmc',
                'id': pmid,
                'retmode': 'json'
            }
            
            response = self._safe_request(api_url, params=params, timeout=10)
            if not response:
                return None
            data = response.json()
            
            # 解析返回的链接
            linksets = data.get('linksets', [])
            if linksets and len(linksets) > 0:
                linksetdbs = linksets[0].get('linksetdbs', [])
                for linksetdb in linksetdbs:
                    if linksetdb.get('dbto') == 'pmc':
                        idlist = linksetdb.get('ids', [])
                        if idlist and len(idlist) > 0:
                            pmc_id = f"PMC{idlist[0]}"
                            logger.info(f"找到PMC全文: {pmc_id}")
                            return pmc_id
            
        except Exception as e:
            logger.debug(f"查询PMC可用性失败: {e}")
        
        return None
    
    def get_pmc_pdf(self, pmc_id_or_url: str) -> Optional[str]:
        """
        从PMC ID或URL获取PDF直接下载链接
        
        参数:
            pmc_id_or_url: PMC ID (如 "PMC12345") 或 PMC URL
            
        返回:
            PDF直接下载链接，如果失败返回None
        """
        try:
            # 提取PMC ID
            pmc_match = re.search(r'PMC(\d+)', pmc_id_or_url)
            if not pmc_match:
                return None
            
            pmc_id = pmc_match.group(1)
            # PMC PDF通常在这个URL格式
            pdf_url = f"https://www.ncbi.nlm.nih.gov/pmc/articles/PMC{pmc_id}/pdf/"
            
            # 验证链接是否可访问（使用HEAD请求）
            try:
                response = self._safe_request(pdf_url, method="head", timeout=10, allow_redirects=True)
                if response and response.status_code == 200:
                    content_type = response.headers.get('Content-Type', '').lower()
                    if 'pdf' in content_type:
                        logger.info(f"PMC PDF链接可用: {pdf_url}")
                        return pdf_url
            except:
                # HEAD请求失败，尝试GET请求检查
                try:
                    response = self._safe_request(pdf_url, method="get", timeout=10, stream=True, allow_redirects=True)
                    if response and response.status_code == 200:
                        content_type = response.headers.get('Content-Type', '').lower()
                        if 'pdf' in content_type:
                            logger.info(f"PMC PDF链接可用: {pdf_url}")
                            return pdf_url
                except:
                    pass
            
        except Exception as e:
            logger.debug(f"获取PMC PDF失败: {e}")
        
        return None
    
    def download_pdf(self, pdf_url: str, output_path: Path, max_retries: int = 2) -> bool:
        """
        下载PDF文件（带重试机制）
        
        参数:
            pdf_url: PDF链接
            output_path: 保存路径
            max_retries: 最大重试次数（默认 2，减少重复请求）
            
        返回:
            是否成功
        """
        if self._is_fingerprint_blocked_url(pdf_url):
            logger.warning(f"跳过商业出版商网页直连 PDF: {pdf_url}")
            return False

        for attempt in range(max_retries):
            try:
                if attempt > 0:
                    logger.info(f"重试下载 (第 {attempt+1}/{max_retries} 次): {pdf_url}")
                    time.sleep(2 ** attempt)  # 指数退避
                
                # 先尝试HEAD请求检查Content-Type
                try:
                    head_response = self._safe_request(pdf_url, method="head", timeout=10, allow_redirects=True)
                    if head_response is None:
                        raise requests.RequestException("HEAD 请求失败")
                    content_type = head_response.headers.get('Content-Type', '').lower()
                    
                    # 如果是HTML，尝试提取PDF链接
                    if 'text/html' in content_type:
                        logger.info(f"检测到HTML页面，尝试提取PDF链接: {pdf_url}")
                        actual_pdf_url = self.extract_pdf_from_html(pdf_url)
                        if actual_pdf_url and actual_pdf_url != pdf_url:
                            logger.info(f"从HTML中提取到PDF链接，使用新链接: {actual_pdf_url}")
                            pdf_url = actual_pdf_url
                except:
                    # HEAD请求失败，继续使用GET请求
                    pass
                
                # 下载文件
                response = self._safe_request(pdf_url, method="get", timeout=30, stream=True, allow_redirects=True)
                if not response:
                    continue
                
                # 检查Content-Type是否为PDF
                content_type = response.headers.get('Content-Type', '').lower()
                if 'pdf' not in content_type and not pdf_url.endswith('.pdf'):
                    # 检查内容前几个字节是否是PDF魔数
                    first_bytes = response.content[:4]
                    if first_bytes != b'%PDF':
                        # 如果仍然是HTML，尝试提取PDF链接
                        if 'text/html' in content_type:
                            logger.info(f"响应是HTML，尝试提取PDF链接")
                            # 保存HTML内容用于解析
                            html_content = response.content
                            soup = BeautifulSoup(html_content, 'html.parser')
                            
                            # 尝试提取PDF链接
                            actual_pdf_url = None
                            # 查找PDF链接
                            pdf_links = soup.find_all('a', href=re.compile(r'\.pdf$|pdf', re.I))
                            if pdf_links:
                                actual_pdf_url = urljoin(pdf_url, pdf_links[0].get('href'))
                                logger.info(f"从HTML响应中提取到PDF链接: {actual_pdf_url}")
                                # 重新下载PDF
                                response = self._safe_request(actual_pdf_url, method="get", timeout=30, stream=True, allow_redirects=True)
                                if not response:
                                    continue
                            else:
                                logger.warning(f"URL返回HTML但未找到PDF链接: {pdf_url}")
                                continue  # 重试下一次
                        else:
                            logger.warning(f"URL可能不是PDF文件: {pdf_url}")
                            continue  # 重试下一次
                
                # 保存文件
                with open(output_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
                
                # 验证文件大小
                if output_path.stat().st_size < 1000:  # 小于1KB可能是错误页面
                    output_path.unlink()
                    logger.warning(f"下载的文件太小，可能不是有效的PDF: {pdf_url}")
                    continue  # 重试下一次
                
                # 验证文件确实是PDF（检查文件头）
                with open(output_path, 'rb') as f:
                    first_bytes = f.read(4)
                    if first_bytes != b'%PDF':
                        output_path.unlink()
                        logger.warning(f"下载的文件不是有效的PDF格式: {pdf_url}")
                        continue  # 重试下一次
                
                return True
                
            except requests.RequestException as e:
                if attempt == max_retries - 1:
                    logger.error(f"下载PDF失败 {pdf_url}: {e} (已重试 {max_retries} 次)")
                    if output_path.exists():
                        output_path.unlink()
                    return False
                else:
                    logger.warning(f"下载失败，将重试: {e}")
                    continue
            except Exception as e:
                logger.error(f"下载PDF时出错 {pdf_url}: {e}")
                if output_path.exists():
                    output_path.unlink()
                return False
        
        return False
    
    def download_from_pubmed_url(self, pubmed_url: str, pmid: str, title: str = "", doi: Optional[str] = None) -> Optional[Path]:
        """从 PubMed URL 获取全文；有 DOI 时复用 download_from_doi 路由。"""
        if doi:
            doi = self._normalize_doi(doi)
            if doi:
                return self.download_from_doi(doi, pmid=pmid, title=title)

        existing = self._find_existing_output(pmid=pmid, doi=doi)
        if existing:
            logger.info(f"全文已存在，跳过: {existing}")
            return existing

        xml_path = self.try_download_pmc_xml(pmid=pmid, doi=doi)
        if xml_path:
            return xml_path

        output_path = self._make_output_path(pmid=pmid, doi=doi, ext="pdf")

        try:
            response = self._safe_request(pubmed_url, timeout=15, referer=self.default_referer)
            if not response:
                return None

            soup = BeautifulSoup(response.text, 'html.parser')

            if not doi:
                logger.info(f"未提供 DOI，仅尝试 PMC/PDF 路径: PMID {pmid}")

            # PMC PDF 备选
            logger.info(f"尝试 PMC PDF (PMID: {pmid})...")
            pmc_id = self.check_pmc_availability(pmid)
            if pmc_id:
                pmc_pdf_url = self.get_pmc_pdf(pmc_id)
                if pmc_pdf_url and self.download_pdf(pmc_pdf_url, output_path):
                    logger.info(f"通过 PMC 成功下载 PDF: {output_path}")
                    self.stats["pmc_pdf_success"] += 1
                    return output_path
                logger.warning(f"PMC PDF 链接下载失败: {pmc_pdf_url}")

            # Unpaywall PDF
            if doi:
                logger.info(f"尝试 Unpaywall PDF (DOI: {doi})...")
                unpaywall_pdf = self.get_unpaywall_pdf(doi)
                if unpaywall_pdf and self.download_pdf(unpaywall_pdf, output_path):
                    logger.info(f"通过 Unpaywall 成功下载 PDF: {output_path}")
                    self.stats["unpaywall_success"] += 1
                    return output_path
                logger.warning(f"Unpaywall PDF 链接下载失败: {unpaywall_pdf}")

            # 策略3: SciHub（可选，优先级最低）
            if self.use_scihub and (doi or pmid):
                logger.info(f"尝试 SciHub（已启用）(DOI: {doi}, PMID: {pmid})...")
                scihub_pdf = self.get_scihub_pdf(doi=doi, pmid=pmid)
                if scihub_pdf:
                    if self.download_pdf(scihub_pdf, output_path):
                        logger.info(f"通过 SciHub 成功下载: {output_path}")
                        self.stats['scihub_success'] += 1
                        return output_path
                    logger.warning(f"SciHub PDF 链接下载失败: {scihub_pdf}")

            # 策略4: 从 PubMed 页面查找 PDF 链接（通常命中率较低，限制尝试数量）
            logger.info(f"尝试从 PubMed 页面查找 PDF 链接（最多 3 个）...")
            pdf_links = self.find_pdf_links(soup, pubmed_url)[:3]
            
            for pdf_url in pdf_links:
                logger.info(f"尝试下载 PDF: {pdf_url}")
                
                # 如果是 PMC 链接，尝试获取直接 PDF 链接
                if 'pmc' in pdf_url.lower() or 'pubmed.*central' in pdf_url.lower():
                    direct_pdf = self.get_pmc_pdf(pdf_url)
                    if direct_pdf:
                        pdf_url = direct_pdf
                
                # 尝试直接下载（如果 URL 指向 HTML，会自动提取）
                if self.download_pdf(pdf_url, output_path):
                    logger.info(f"✅ 通过其他来源成功下载: {output_path}")
                    self.stats['other_success'] += 1
                    return output_path
                else:
                    logger.warning(f"下载失败，尝试下一个链接: {pdf_url}")

            # 策略4.1: 尝试先访问原文献落地页再提取PDF（限制尝试数量）
            logger.info("尝试访问原文献落地页提取PDF链接（最多 3 个落地页）...")
            fulltext_links = self.get_fulltext_links(soup, pubmed_url)[:3]
            for ft_url in fulltext_links:
                logger.info(f"访问落地页: {ft_url}")
                pdf_candidate = self.extract_pdf_from_html(ft_url)
                if pdf_candidate:
                    if self.download_pdf(pdf_candidate, output_path):
                        logger.info(f"✅ 通过落地页提取成功下载: {output_path}")
                        self.stats['other_success'] += 1
                        return output_path
                    else:
                        logger.warning(f"从落地页提取的PDF下载失败: {pdf_candidate}")
            
            logger.warning(f"未找到可用全文: PMID {pmid} - {title[:50]}")
            return None
            
        except requests.RequestException as e:
            logger.error(f"访问PubMed页面失败 {pubmed_url}: {e}")
            return None
        except Exception as e:
            logger.error(f"处理PubMed页面时出错 {pubmed_url}: {e}")
            return None
    
    def filter_valid_doi_rows(self, df: pd.DataFrame, doi_col: str) -> pd.DataFrame:
        """筛选含有效 DOI 的记录。"""
        mask = df[doi_col].apply(lambda x: self._normalize_doi(x) is not None)
        filtered = df[mask].copy()
        logger.info(f"DOI 筛选: {len(filtered)}/{len(df)} 条含有效 DOI")
        return filtered

    def download_batch(
        self,
        limit: Optional[int] = None,
        start_from: int = 0,
        mode: str = "auto",
        doi_column: str = "doi",
        resume: bool = True,
    ):
        """
        批量下载全文。

        参数:
            limit: 限制下载数量（None 表示全部）
            start_from: 手动指定起始位置（0 基，与断点续传取较大值）
            resume: 是否启用断点续传（默认开启）
        """
        df = self.load_csv()
        
        # 列名识别（大小写不敏感）
        cols_lower = {c.lower(): c for c in df.columns}
        url_col = cols_lower.get("url")
        pmid_col = cols_lower.get("pmid")
        title_col = cols_lower.get("title")
        # DOI 列优先使用用户指定名称，其次自动识别 doi/DOI
        doi_col = cols_lower.get(doi_column.lower()) or cols_lower.get("doi")

        if mode not in {"auto", "pubmed", "doi"}:
            logger.error("mode 参数无效，应为 auto/pubmed/doi")
            return
        
        if mode == "auto":
            if doi_col and not url_col:
                mode = "doi"
            elif url_col:
                mode = "pubmed"
            elif doi_col:
                mode = "doi"
            else:
                logger.error("CSV中既没有 URL 列也没有 DOI 列，无法下载")
                return

        if mode == "doi" and not doi_col:
            logger.error(f"CSV文件中缺少 DOI 列（期望列名: {doi_column} 或 doi/DOI）")
            return

        if mode == "doi":
            df = self.filter_valid_doi_rows(df, doi_col)
            if self.publisher_filter:
                pub_mask = df[doi_col].apply(
                    lambda x: self.detect_publisher(self._normalize_doi(x) or "") == self.publisher_filter
                )
                df = df[pub_mask].copy()
                logger.info(f"出版商过滤 [{self.publisher_filter}]: 剩余 {len(df)} 条")

        if mode == "pubmed" and not url_col:
            logger.error("CSV文件中缺少 'URL' 列（pubmed 模式需要）")
            return

        df = df.reset_index(drop=True)

        start_pos = start_from
        if resume:
            checkpoint = self._load_checkpoint(mode, doi_column)
            if checkpoint:
                ck_pos = int(checkpoint.get("next_index", 0))
                start_pos = max(start_from, ck_pos)
                logger.info(f"断点续传: 从第 {start_pos + 1} 条继续（checkpoint: {self._checkpoint_path()}）")

        total = len(df)
        if start_pos >= total:
            logger.info("所有记录已处理完毕，无需继续下载")
            self.print_stats()
            return

        end_pos = min(start_pos + limit, total) if limit else total
        df_subset = df.iloc[start_pos:end_pos]
        if self.shuffle:
            df_subset = df_subset.sample(frac=1, random_state=None)

        self.stats["total"] = len(df_subset)
        logger.info(
            f"开始下载: 共 {len(df_subset)} 篇 (位置 {start_pos + 1}-{end_pos}/{total}, 模式: {mode})"
        )

        last_pmid, last_doi = "", ""
        subset_len = len(df_subset)
        for row_num, (_, row) in enumerate(df_subset.iterrows(), start=1):
            pos = start_pos + row_num - 1
            pmid = str(row[pmid_col]) if pmid_col and pd.notna(row[pmid_col]) else None
            title = str(row[title_col]) if title_col and pd.notna(row[title_col]) else ""
            pubmed_url = str(row[url_col]) if url_col and pd.notna(row[url_col]) else ""
            doi = None

            logger.info(
                f"\n[{row_num}/{subset_len}] 处理 (#{pos + 1}): "
                f"{('PMID ' + pmid) if pmid else 'row_' + str(pos)} - {title[:60]}"
            )

            if mode == "doi":
                doi_raw = row[doi_col] if doi_col else None
                doi = self._normalize_doi(doi_raw) if pd.notna(doi_raw) else None
                if not doi:
                    logger.warning(f"跳过：DOI 为空或无效: 位置 {pos + 1}")
                    self.stats["skipped"] += 1
                    if resume:
                        self._save_checkpoint(mode, doi_column, pos + 1, last_pmid, last_doi)
                    self._maybe_bulk_rest(pos + 1)
                    if row_num < subset_len:
                        self._wait_between_items()
                    continue
                logger.debug(f"从CSV读取到DOI: {doi}")
                result = self.download_from_doi(doi, pmid=pmid, title=title)
            else:
                if pd.isna(pubmed_url) or not str(pubmed_url).startswith("http"):
                    logger.warning(f"跳过无效URL: 位置 {pos + 1}")
                    self.stats["skipped"] += 1
                    if resume:
                        self._save_checkpoint(mode, doi_column, pos + 1, last_pmid, last_doi)
                    self._maybe_bulk_rest(pos + 1)
                    if row_num < subset_len:
                        self._wait_between_items()
                    continue
                if doi_col and pd.notna(row[doi_col]):
                    doi = self._normalize_doi(row[doi_col])
                pmid_for_name = pmid or f"row_{pos}"
                result = self.download_from_pubmed_url(str(pubmed_url), str(pmid_for_name), title, doi=doi)

            last_pmid = pmid or ""
            last_doi = doi or ""
            if result:
                self.stats["success"] += 1
            else:
                self.stats["no_fulltext"] += 1
                self.failed_downloads.append({
                    "PMID": pmid,
                    "Title": title,
                    "DOI": doi or "",
                    "URL": pubmed_url,
                })

            if resume:
                self._save_checkpoint(mode, doi_column, pos + 1, last_pmid, last_doi)

            self._maybe_bulk_rest(pos + 1)
            if row_num < subset_len:
                self._wait_between_items()
        
        # 打印统计信息
        self.print_stats()
        
        # 保存失败记录
        if self.failed_downloads:
            failed_df = pd.DataFrame(self.failed_downloads)
            failed_path = self.output_dir / 'failed_downloads.csv'
            failed_df.to_csv(failed_path, index=False, encoding='utf-8-sig')
            logger.info(f"失败记录已保存到: {failed_path}")
    
    def print_stats(self):
        """打印统计信息"""
        logger.info("\n" + "="*60)
        logger.info("下载统计:")
        logger.info(f"  总计: {self.stats['total']}")
        logger.info(f"  成功: {self.stats['success']}")
        logger.info(f"    - PMC XML: {self.stats['pmc_xml_success']}")
        logger.info(f"    - Wiley TDM PDF: {self.stats['wiley_tdm_success']}")
        logger.info(f"    - Elsevier TDM PDF: {self.stats['elsevier_tdm_success']}")
        logger.info(f"    - Unpaywall PDF: {self.stats['unpaywall_success']}")
        logger.info(f"    - PMC PDF: {self.stats['pmc_pdf_success']}")
        logger.info(f"    - Sci-Hub PDF: {self.stats['scihub_success']}")
        logger.info(f"    - 其他来源: {self.stats['other_success']}")
        logger.info(f"  未找到全文: {self.stats['no_fulltext']}")
        logger.info(f"  非目标出版商（直接跳过）: {self.stats['unsupported_publisher']}")
        logger.info(f"  跳过: {self.stats['skipped']}")
        logger.info(f"  失败: {self.stats['failed']}")
        logger.info("="*60)


def pdfdownloader(
    csv_path: str,
    output_dir: str = "pdfs",
    limit: Optional[int] = None,
    delay: float = 0.6,
    start_from: int = 0,
    unpaywall_email: str = "your_email@example.com",
    ncbi_api_key: Optional[str] = None,
    proxy: Optional[str] = None,
    shuffle: bool = False,
    mode: str = DEFAULT_MODE,
    doi_column: str = DEFAULT_DOI_COLUMN,
    debug: bool = True,
    use_scihub: bool = False,
    tdm_api_token: Optional[str] = None,
    wiley_tdm_token: Optional[str] = None,
    publisher_filter: Optional[str] = None,
    resume: bool = True,
):
    """
    PDF下载器主函数
    
    参数:
        csv_path: CSV文件路径
        output_dir: PDF保存目录
        limit: 限制下载数量（None表示全部）
        delay: 请求间隔（秒）
        start_from: 从第几条开始（用于断点续传）
        unpaywall_email: Unpaywall API需要的邮箱地址
    
    示例:
        pdfdownloader(
            csv_path="metadata.csv",
            output_dir="pdfs",
            limit=10,
            tdm_api_token=os.environ.get("TDM_API_TOKEN"),
        )
    """
    downloader = PdfDownloader(
        csv_path,
        output_dir,
        delay,
        unpaywall_email,
        ncbi_api_key=ncbi_api_key,
        proxy=proxy,
        shuffle=shuffle,
        debug=debug,
        use_scihub=use_scihub,
        tdm_api_token=tdm_api_token,
        wiley_tdm_token=wiley_tdm_token,
        publisher_filter=publisher_filter,
    )
    downloader.download_batch(
        limit=limit,
        start_from=start_from,
        mode=mode,
        doi_column=doi_column,
        resume=resume,
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description='出版商 TDM 全文下载器（Wiley / Elsevier，需 TDM_API_TOKEN）',
        epilog='示例: python pdfdownloader_publisher_tdm.py metadata.csv -o pdfs -l 10 --tdm-api-token "$TDM_API_TOKEN"',
    )
    parser.add_argument(
        'csv_path',
        help='CSV 文件路径（需含 DOI 列，或 pubmed 模式下含 URL/PMID）',
    )
    parser.add_argument('-o', '--output', default='pdfs', help='输出目录 (默认: pdfs)')
    parser.add_argument('-l', '--limit', type=int, default=None, help='限制下载数量')
    parser.add_argument('-d', '--delay', type=float, default=1.0, help='域名节流基准秒数 (默认: 1.0)；条目间固定随机等待 3–5s')
    parser.add_argument('-s', '--start', type=int, default=0, help='从第几条开始 (默认: 0)')
    parser.add_argument('-e', '--email', default='your_email@example.com',
                        help='Unpaywall API邮箱地址')
    parser.add_argument('--ncbi-api-key', default=None, help='NCBI E-utilities API key（可选）')
    parser.add_argument('--proxy', default=None, help='单个代理，如 http://user:pass@host:port')
    parser.add_argument('--shuffle', action='store_true', help='随机打乱下载顺序')
    parser.add_argument('--mode', default=DEFAULT_MODE, choices=['auto', 'doi', 'pubmed'],
                        help=f'下载模式 (默认: {DEFAULT_MODE})')
    parser.add_argument('--doi-column', default=DEFAULT_DOI_COLUMN,
                        help=f'DOI 列名 (默认: {DEFAULT_DOI_COLUMN})')
    parser.add_argument('--debug', action=argparse.BooleanOptionalAction, default=True,
                        help='DEBUG 日志 (默认: 开启，可用 --no-debug 关闭)')
    parser.add_argument('--use-scihub', action='store_true', help='启用 Sci-Hub（默认关闭，优先级最低）')
    parser.add_argument('--tdm-api-token', default=None,
                        help='Wiley / Elsevier 共用 TDM API Token（也可用环境变量 TDM_API_TOKEN）')
    parser.add_argument('--wiley-tdm-token', default=None,
                        help='已废弃，与 --tdm-api-token 等价（也可用环境变量 WILEY_TDM_TOKEN）')
    parser.add_argument('--publisher', default=None, choices=['wiley', 'elsevier', 'other'],
                        help='仅下载指定出版商的文献')
    parser.add_argument('--resume', action=argparse.BooleanOptionalAction, default=True,
                        help='断点续传 (默认: 开启，可用 --no-resume 从头开始)')

    args = parser.parse_args()
    
    pdfdownloader(
        csv_path=args.csv_path,
        output_dir=args.output,
        limit=args.limit,
        delay=args.delay,
        start_from=args.start,
        unpaywall_email=args.email,
        ncbi_api_key=args.ncbi_api_key,
        proxy=args.proxy,
        shuffle=args.shuffle,
        mode=args.mode,
        doi_column=args.doi_column,
        debug=args.debug,
        use_scihub=args.use_scihub,
        tdm_api_token=args.tdm_api_token,
        wiley_tdm_token=args.wiley_tdm_token,
        publisher_filter=args.publisher,
        resume=args.resume,
    )

