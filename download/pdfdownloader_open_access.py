#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
开放获取 PDF 下载器（pipeline/download/pdfdownloader_open_access.py）

适用场景：无需出版商 TDM API，通过开放渠道获取 PDF。

来源优先级（大致）：
  - Unpaywall（需邮箱 --email / UNPAYWALL_EMAIL）
  - PMC / PubMed Central
  - 出版商页面直链
  - Sci-Hub（可选 --enable-scihub，默认关闭）

输入 CSV 需含列：PMID、URL（PubMed 链接）；有 DOI 列更佳。

出版商 TDM 下载（Wiley / Elsevier API）请使用 pdfdownloader_publisher_tdm.py。
NCBI 全文 XML 请使用 ncbi_xml_fetcher.py。
详见 pipeline/download/README.md。
"""

import os
import re
import time
import requests
import urllib3
import pandas as pd
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
from pathlib import Path
import logging
from typing import Optional, List, Dict

# 压制国内访问 SciHub 时的 SSL 证书验证警告
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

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
    
    def __init__(self, csv_path: str, output_dir: str = "pdfs", delay: float = 1.0, 
                 unpaywall_email: str = "your_email@example.com", enable_scihub: bool = False):
        """
        初始化PDF下载器
        
        参数:
            csv_path: CSV文件路径
            output_dir: PDF保存目录
            delay: 请求间隔（秒），避免过于频繁的请求
            unpaywall_email: Unpaywall API需要的邮箱地址
            enable_scihub: 是否启用 SciHub 作为最后备选来源（默认关闭）
        """
        self.csv_path = csv_path
        self.output_dir = Path(output_dir)
        self.delay = delay
        self.unpaywall_email = unpaywall_email
        self.enable_scihub = enable_scihub
        self.session = requests.Session()
        
        # 设置请求头，模拟浏览器
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.5',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
        })
        
        # 创建输出目录
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        # 统计信息
        self.stats = {
            'total': 0,
            'success': 0,
            'failed': 0,
            'no_pdf': 0,
            'skipped': 0,
            'unpaywall_success': 0,
            'pmc_success': 0,
            'other_success': 0
        }
        
        # 失败记录
        self.failed_downloads = []
        
        # 更新为国内近期存活率最高的 SciHub 镜像列表
        self.scihub_mirrors = [
            "https://sci-hub.ru",
            "https://sci-hub.se",
            "https://sci-hub.st",
            "https://sci-hub.wf",
        ]

        self.blocked_domains = {
            "twitter.com",
            "x.com",
            "facebook.com",
            "linkedin.com",
            "instagram.com",
            "youtube.com",
            "youtu.be",
            "tiktok.com",
            "weibo.com",
            "whatsapp.com",
            "telegram.me",
            "t.me",
            "pinterest.com",
            "google.com",
            "maps.google.com",
        }
        self.blocked_url_keywords = [
            "socialmedia",
            "share",
            "sharing",
            "login",
            "signup",
            "register",
            "account",
            "privacy",
            "policy",
            "policies",
            "accessibility",
            "careers",
            "jobs",
            "support",
            "contact",
            "about",
            "advert",
            "newsletter",
            "subscribe",
            "vulnerability",
            "freedom-information",
            "maps/place",
        ]
        self.article_hint_keywords = [
            "pdf",
            "doi",
            "article",
            "articles",
            "abstract",
            "full",
            "fulltext",
            "full-text",
            "manuscript",
            "epdf",
            "download",
            "content/pdf",
            "pmc",
            "publisher",
            "oa",
            "open access",
            "free article",
        ]

    def normalize_doi(self, doi: Optional[str]) -> Optional[str]:
        """清理 DOI 文本，避免尾部标点或前缀污染请求。"""
        if not doi:
            return None

        normalized = str(doi).strip()
        normalized = re.sub(r'^https?://(dx\.)?doi\.org/', '', normalized, flags=re.I)
        normalized = re.sub(r'^doi:\s*', '', normalized, flags=re.I)
        normalized = normalized.strip().strip('''"'[]{}()<>.,;:''')

        doi_match = re.search(r'(10\.\d{4,9}/\S+)', normalized, re.I)
        if not doi_match:
            return None

        normalized = doi_match.group(1).rstrip('''"'[]{}()<>.,;:''')
        return normalized or None

    def _domain_matches(self, domain: str, candidates: set) -> bool:
        return any(domain == candidate or domain.endswith(f".{candidate}") for candidate in candidates)

    def is_relevant_fulltext_url(self, url: str, link_text: str = "") -> bool:
        """
        过滤明显无关或高噪声的候选链接，避免误跳转到社交媒体、地图、政策页面等。
        """
        try:
            parsed = urlparse(url)
        except Exception:
            return False

        if parsed.scheme not in {'http', 'https'}:
            return False

        domain = parsed.netloc.lower()
        path = parsed.path.lower()
        query = parsed.query.lower()
        text = (link_text or "").strip().lower()
        combined = f"{domain}{path}?{query}"

        if not domain:
            return False

        if self._domain_matches(domain, self.blocked_domains):
            return False

        if any(keyword in combined for keyword in self.blocked_url_keywords):
            return False

        if any(keyword in text for keyword in ['twitter', 'facebook', 'linkedin', 'instagram', 'youtube', 'map']):
            return False

        if path.endswith('.pdf'):
            return True

        if 'doi.org' in domain or 'dx.doi.org' in domain:
            return True

        if 'pubmed.ncbi.nlm.nih.gov' in domain or 'ncbi.nlm.nih.gov' in domain:
            return 'pmc' in combined or 'article' in combined or 'pdf' in combined

        return any(keyword in combined for keyword in self.article_hint_keywords) or \
            any(keyword in text for keyword in self.article_hint_keywords)
    
    def load_csv(self) -> pd.DataFrame:
        """加载CSV文件"""
        try:
            df = pd.read_csv(self.csv_path, encoding='utf-8')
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
                return self.normalize_doi(doi_match.group(1))
        
        # 方法2: 查找包含"DOI"的文本
        doi_elements = soup.find_all(string=re.compile(r'DOI[:\s]+', re.I))
        for element in doi_elements:
            parent = element.parent
            if parent:
                text = parent.get_text()
                doi_match = re.search(r'DOI[:\s]+([0-9]+\.[0-9]+/[^\s]+)', text, re.I)
                if doi_match:
                    return self.normalize_doi(doi_match.group(1))
        
        # 方法3: 查找meta标签中的DOI
        meta_doi = soup.find('meta', {'name': re.compile(r'citation_doi|dc\.identifier', re.I)})
        if meta_doi:
            doi = meta_doi.get('content', '')
            if doi:
                return self.normalize_doi(doi)
        
        # 方法4: 查找所有包含DOI格式的文本
        all_text = soup.get_text()
        doi_pattern = r'\b(10\.\d+/[^\s]+)'
        doi_matches = re.findall(doi_pattern, all_text)
        if doi_matches:
            # 返回第一个匹配的DOI
            return self.normalize_doi(doi_matches[0])
        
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
                # 构造 SciHub URL
                scihub_url = f"{mirror}/{identifier}"
                logger.info(f"尝试 SciHub 镜像: {mirror}")
                
                # 访问 SciHub 页面（verify=False 绕过国内 SSL 证书验证失败）
                response = self.session.get(scihub_url, timeout=15, allow_redirects=True, verify=False)
                response.raise_for_status()
                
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
        try:
            logger.info(f"访问HTML页面查找PDF链接: {html_url}")
            response = self.session.get(html_url, timeout=15)
            response.raise_for_status()

            if not self.is_relevant_fulltext_url(response.url or html_url, link_text='full text'):
                logger.info(f"跳过无关落地页: {response.url or html_url}")
                return None
            
            # 检查Content-Type
            content_type = response.headers.get('Content-Type', '').lower()
            if 'pdf' in content_type:
                # 直接是PDF，返回URL
                return response.url or html_url
            
            # 解析HTML
            soup = BeautifulSoup(response.text, 'html.parser')

            def build_candidate(href: str, context: str = "pdf") -> Optional[str]:
                if not href:
                    return None
                full_url = urljoin(response.url or html_url, href)
                if self.is_relevant_fulltext_url(full_url, link_text=context):
                    return full_url
                logger.debug(f"过滤无关PDF候选链接: {full_url}")
                return None
            
            # 方法1: 查找包含"pdf"、"download"等关键词的链接
            pdf_keywords = ['pdf', 'download pdf', 'full text pdf', 'article pdf', 
                          'download article', 'get pdf', 'view pdf']
            
            for keyword in pdf_keywords:
                # 查找包含关键词的链接
                links = soup.find_all('a', href=True, string=re.compile(keyword, re.I))
                for link in links:
                    href = link.get('href', '')
                    if href:
                        full_url = build_candidate(href, keyword)
                        if full_url and (full_url.endswith('.pdf') or 'pdf' in href.lower()):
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
                        full_url = build_candidate(href, keyword)
                        if full_url and (full_url.endswith('.pdf') or 'pdf' in href.lower()):
                            logger.info(f"在HTML中找到PDF链接: {full_url}")
                            return full_url
            
            # 方法2: 查找所有以.pdf结尾的链接
            pdf_links = soup.find_all('a', href=re.compile(r'\.pdf$', re.I))
            if pdf_links:
                pdf_url = build_candidate(pdf_links[0].get('href', ''), 'pdf')
                if pdf_url:
                    logger.info(f"在HTML中找到PDF链接: {pdf_url}")
                    return pdf_url
            
            # 方法3: 查找包含"pdf"的href
            all_links = soup.find_all('a', href=re.compile(r'pdf', re.I))
            for link in all_links:
                href = link.get('href', '')
                if href and not href.startswith('#'):
                    full_url = build_candidate(href, link.get_text(strip=True))
                    if full_url:
                        logger.info(f"在HTML中找到PDF链接: {full_url}")
                        return full_url
            
            # 方法4: 查找data-pdf-url等属性
            elements_with_pdf = soup.find_all(attrs={'data-pdf-url': True})
            if elements_with_pdf:
                pdf_url = elements_with_pdf[0].get('data-pdf-url')
                if pdf_url:
                    full_url = build_candidate(pdf_url, 'pdf')
                    if full_url:
                        logger.info(f"在HTML属性中找到PDF链接: {full_url}")
                        return full_url
            
            # 方法5: 查找 iframe 或 embed 标签中的 PDF
            pdf_iframe = soup.find('iframe', src=re.compile(r'\.pdf', re.I))
            if pdf_iframe:
                pdf_url = build_candidate(pdf_iframe.get('src', ''), 'pdf')
                if pdf_url:
                    logger.info(f"在iframe中找到PDF链接: {pdf_url}")
                    return pdf_url
            
            pdf_embed = soup.find('embed', src=re.compile(r'\.pdf', re.I))
            if pdf_embed:
                pdf_url = build_candidate(pdf_embed.get('src', ''), 'pdf')
                if pdf_url:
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
                        full_url = build_candidate(redirect_url, 'pdf')
                        if full_url:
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
                            pdf_url = build_candidate(matches[0], 'pdf')
                            if pdf_url:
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
            
            response = self.session.get(api_url, params=params, timeout=10)
            response.raise_for_status()
            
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
                        head_response = self.session.head(best_url, timeout=10, allow_redirects=True)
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

        def add_candidate(href: str, link_text: str = ""):
            if not href:
                return
            full_url = urljoin(base_url, href)
            if self.is_relevant_fulltext_url(full_url, link_text=link_text) and full_url not in pdf_links:
                pdf_links.append(full_url)
        
        # 方法1: 查找"Full text links"部分的链接
        fulltext_section = soup.find('div', class_='full-text-links')
        if fulltext_section:
            links = fulltext_section.find_all('a', href=True)
            for link in links:
                href = link.get('href', '')
                text = link.get_text(strip=True).lower()
                
                # 检查是否是PDF链接
                if 'pdf' in text or 'full text' in text or 'download' in text:
                    add_candidate(href, text)
        
        # 方法2: 查找所有包含"pdf"的链接
        all_links = soup.find_all('a', href=True)
        for link in all_links:
            href = link.get('href', '')
            text = link.get_text(strip=True).lower()
            
            # 检查链接是否指向PDF
            if href.endswith('.pdf') or 'pdf' in href.lower():
                add_candidate(href, text)
            
            # 检查文本中是否包含PDF相关关键词
            if any(keyword in text for keyword in ['pdf', 'full text', 'download pdf', 'free pdf']):
                add_candidate(href, text)
        
        # 方法3: 查找PMC (PubMed Central) 链接
        pmc_links = soup.find_all('a', href=re.compile(r'pmc|pubmed.*central', re.I))
        for link in pmc_links:
            href = link.get('href', '')
            add_candidate(href, link.get_text(strip=True))
        
        # 方法4: 查找"Free article"或"Open access"链接
        free_links = soup.find_all('a', string=re.compile(r'free|open access|full text', re.I))
        for link in free_links:
            href = link.get('href', '')
            add_candidate(href, link.get_text(strip=True))
        
        return pdf_links

    def get_fulltext_links(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """
        从PubMed页面收集指向原文献网站的全文链接（可能是HTML落地页）
        """
        links = []

        def add_candidate(href: str, link_text: str = ""):
            if not href or href.startswith('#'):
                return
            full_url = urljoin(base_url, href)
            if self.is_relevant_fulltext_url(full_url, link_text=link_text) and full_url not in links:
                links.append(full_url)

        # 1) full-text-links 区域的所有链接
        fulltext_section = soup.find('div', class_='full-text-links')
        if fulltext_section:
            for link in fulltext_section.find_all('a', href=True):
                add_candidate(link.get('href', ''), link.get_text(strip=True))

        # 2) PubMed 新版页面右侧 full-text links 列表
        sidebar_links = soup.find_all('a', class_=re.compile(r'full-text.*', re.I))
        for link in sidebar_links:
            add_candidate(link.get('href', ''), link.get_text(strip=True))

        # 3) 所有外部链接（排除 ncbi 域名），作为兜底
        all_links = soup.find_all('a', href=True)
        for link in all_links:
            href = link.get('href', '')
            if href and href.startswith('http'):
                domain = urlparse(href).netloc.lower()
                if 'ncbi.nlm.nih.gov' not in domain and 'pubmed.ncbi.nlm.nih.gov' not in domain:
                    add_candidate(href, link.get_text(strip=True))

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
            
            response = self.session.get(api_url, params=params, timeout=10)
            response.raise_for_status()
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
                response = self.session.head(pdf_url, timeout=10, allow_redirects=True)
                if response.status_code == 200:
                    content_type = response.headers.get('Content-Type', '').lower()
                    if 'pdf' in content_type:
                        logger.info(f"PMC PDF链接可用: {pdf_url}")
                        return pdf_url
            except:
                # HEAD请求失败，尝试GET请求检查
                try:
                    response = self.session.get(pdf_url, timeout=10, stream=True, allow_redirects=True)
                    if response.status_code == 200:
                        content_type = response.headers.get('Content-Type', '').lower()
                        if 'pdf' in content_type:
                            logger.info(f"PMC PDF链接可用: {pdf_url}")
                            return pdf_url
                except:
                    pass
            
        except Exception as e:
            logger.debug(f"获取PMC PDF失败: {e}")
        
        return None
    
    def download_pdf(self, pdf_url: str, output_path: Path, max_retries: int = 3) -> bool:
        """
        下载PDF文件（带重试机制）
        
        参数:
            pdf_url: PDF链接
            output_path: 保存路径
            max_retries: 最大重试次数
            
        返回:
            是否成功
        """
        if not self.is_relevant_fulltext_url(pdf_url, link_text='pdf'):
            logger.info(f"跳过无关或低可信候选链接: {pdf_url}")
            return False

        original_pdf_url = pdf_url
        for attempt in range(max_retries):
            try:
                if attempt > 0:
                    logger.info(f"重试下载 (第 {attempt+1}/{max_retries} 次): {pdf_url}")
                    time.sleep(2 ** attempt)  # 指数退避
                
                # 先尝试HEAD请求检查Content-Type
                try:
                    head_response = self.session.head(pdf_url, timeout=10, allow_redirects=True)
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
                response = self.session.get(pdf_url, timeout=30, stream=True, allow_redirects=True)
                response.raise_for_status()

                if not self.is_relevant_fulltext_url(response.url or pdf_url, link_text='pdf'):
                    logger.warning(f"下载链接重定向到无关站点，已放弃: {response.url or pdf_url}")
                    return False
                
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
                                response = self.session.get(actual_pdf_url, timeout=30, stream=True, allow_redirects=True)
                                response.raise_for_status()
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
                status_code = None
                response = getattr(e, 'response', None)
                if response is not None:
                    status_code = response.status_code

                # 403 一般表示源站明确拒绝访问，重复请求通常没有意义，直接结束当前链接尝试。
                if status_code == 403:
                    logger.warning(
                        f"下载PDF遇到 403 Forbidden，跳过后续重试: {pdf_url} "
                        f"(原始链接: {original_pdf_url})"
                    )
                    if output_path.exists():
                        output_path.unlink()
                    return False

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
        """
        从PubMed URL下载PDF
        
        参数:
            pubmed_url: PubMed文章URL
            pmid: PMID
            title: 文章标题（用于日志）
            doi: 如果已知DOI，可以直接传入（避免重复解析）
            
        返回:
            下载的PDF文件路径，如果失败返回None
        """
        # 生成输出文件名
        output_path = self.output_dir / f"{pmid}.pdf"
        
        # 如果文件已存在，跳过
        if output_path.exists():
            logger.info(f"PDF已存在，跳过: {output_path}")
            return output_path
        
        try:
            # 访问PubMed页面
            response = self.session.get(pubmed_url, timeout=15)
            response.raise_for_status()
            
            # 解析HTML
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 如果没有传入DOI，从页面提取
            if not doi:
                doi = self.extract_doi_from_pubmed(soup)
                if doi:
                    logger.info(f"从PubMed页面提取到DOI: {doi}")
                else:
                    logger.warning(f"未找到DOI: PMID {pmid}")
            
            # 策略1: 优先使用 PMC API 检查（如果有 PMID）
            logger.info(f"尝试使用 PMC API 检查全文可用性 (PMID: {pmid})...")
            pmc_id = self.check_pmc_availability(pmid)
            if pmc_id:
                pmc_pdf_url = self.get_pmc_pdf(pmc_id)
                if pmc_pdf_url:
                    if self.download_pdf(pmc_pdf_url, output_path):
                        logger.info(f"✅ 通过 PMC API 成功下载: {output_path}")
                        self.stats['pmc_success'] += 1
                        return output_path
                    else:
                        logger.warning(f"PMC PDF 链接下载失败: {pmc_pdf_url}")
            
            # 策略2: 使用 Unpaywall API（如果有 DOI）
            if doi:
                logger.info(f"尝试使用 Unpaywall API 获取 PDF (DOI: {doi})...")
                unpaywall_pdf = self.get_unpaywall_pdf(doi)
                if unpaywall_pdf:
                    if self.download_pdf(unpaywall_pdf, output_path):
                        logger.info(f"✅ 通过 Unpaywall 成功下载: {output_path}")
                        self.stats['unpaywall_success'] += 1
                        return output_path
                    else:
                        logger.warning(f"Unpaywall PDF 链接下载失败: {unpaywall_pdf}")
            
            # 策略3: 从 PubMed 页面查找 PDF 链接
            logger.info(f"尝试从 PubMed 页面查找 PDF 链接...")
            pdf_links = self.find_pdf_links(soup, pubmed_url)
            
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

            # 策略3.1: 尝试先访问原文献落地页再提取PDF
            logger.info("尝试访问原文献落地页提取PDF链接...")
            fulltext_links = self.get_fulltext_links(soup, pubmed_url)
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
            
            # 策略4: 最后尝试 SciHub（高风险备选方案，默认关闭）
            if self.enable_scihub and (doi or pmid):
                logger.info(f"尝试使用 SciHub 获取 PDF (DOI: {doi}, PMID: {pmid})...")
                scihub_pdf = self.get_scihub_pdf(doi=doi, pmid=pmid)
                if scihub_pdf:
                    if self.download_pdf(scihub_pdf, output_path):
                        logger.info(f"✅ 通过 SciHub 成功下载: {output_path}")
                        self.stats['other_success'] += 1
                        return output_path
                    else:
                        logger.warning(f"SciHub PDF 链接下载失败: {scihub_pdf}")
            elif doi or pmid:
                logger.info("已跳过 SciHub 备选方案（默认关闭，可通过参数显式启用）")
            
            # 所有方法都失败
            logger.warning(f"未找到可用的 PDF 链接: PMID {pmid} - {title[:50]}")
            return None
            
        except requests.RequestException as e:
            logger.error(f"访问PubMed页面失败 {pubmed_url}: {e}")
            return None
        except Exception as e:
            logger.error(f"处理PubMed页面时出错 {pubmed_url}: {e}")
            return None
    
    def download_batch(self, limit: Optional[int] = None, start_from: int = 0):
        """
        批量下载PDF
        
        参数:
            limit: 限制下载数量（None表示全部）
            start_from: 从第几条开始（用于断点续传）
        """
        # 加载CSV
        df = self.load_csv()
        
        # 检查必要的列
        if 'URL' not in df.columns:
            logger.error("CSV文件中缺少'URL'列")
            return
        
        # 获取列名（如果存在）
        pmid_col = 'PMID' if 'PMID' in df.columns else None
        title_col = 'Title' if 'Title' in df.columns else None
        doi_col = 'DOI' if 'DOI' in df.columns else None
        
        # 确定处理范围
        total = len(df)
        end_idx = min(start_from + limit, total) if limit else total
        df_subset = df.iloc[start_from:end_idx]
        
        self.stats['total'] = len(df_subset)
        logger.info(f"开始下载PDF: 共 {len(df_subset)} 篇文献 (从第 {start_from+1} 条开始)")
        
        # 遍历每行
        for idx, row in df_subset.iterrows():
            pubmed_url = row['URL']
            pmid = str(row[pmid_col]) if pmid_col else f"row_{idx}"
            title = str(row[title_col]) if title_col else ""
            doi = None
            
            # 如果CSV中有DOI列，直接使用
            if doi_col and pd.notna(row[doi_col]):
                doi = self.normalize_doi(row[doi_col])
                if doi and doi != 'N/A' and doi.lower() != 'nan':
                    logger.info(f"从CSV读取到DOI: {doi}")
            
            # 检查URL是否有效
            if pd.isna(pubmed_url) or not pubmed_url.startswith('http'):
                logger.warning(f"跳过无效URL: 行 {idx+1}")
                self.stats['skipped'] += 1
                continue
            
            logger.info(f"\n[{idx-start_from+1}/{len(df_subset)}] 处理: PMID {pmid} - {title[:60]}")
            
            # 下载PDF
            result = self.download_from_pubmed_url(pubmed_url, pmid, title, doi=doi)
            
            if result:
                self.stats['success'] += 1
            else:
                self.stats['no_pdf'] += 1
                self.failed_downloads.append({
                    'PMID': pmid,
                    'Title': title,
                    'URL': pubmed_url
                })
            
            # 请求间隔
            if idx < end_idx - 1:  # 最后一条不需要等待
                time.sleep(self.delay)
        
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
        logger.info(f"    - Unpaywall: {self.stats['unpaywall_success']}")
        logger.info(f"    - PMC: {self.stats['pmc_success']}")
        logger.info(f"    - 其他来源: {self.stats['other_success']}")
        logger.info(f"  未找到PDF: {self.stats['no_pdf']}")
        logger.info(f"  跳过: {self.stats['skipped']}")
        logger.info(f"  失败: {self.stats['failed']}")
        logger.info("="*60)


def pdfdownloader(csv_path: str, output_dir: str = "pdfs", limit: Optional[int] = None, 
                  delay: float = 1.0, start_from: int = 0, unpaywall_email: str = "your_email@example.com",
                  enable_scihub: bool = False):
    """
    PDF下载器主函数
    
    参数:
        csv_path: CSV文件路径
        output_dir: PDF保存目录
        limit: 限制下载数量（None表示全部）
        delay: 请求间隔（秒）
        start_from: 从第几条开始（用于断点续传）
        unpaywall_email: Unpaywall API需要的邮箱地址
        enable_scihub: 是否启用 SciHub 作为最后备选来源（默认关闭）
    
    示例:
        # 下载前10篇文献的PDF
        pdfdownloader(
            csv_path="metadata.csv",
            output_dir="pdfs",
            limit=10,
            unpaywall_email="your_email@example.com"
        )
    """
    downloader = PdfDownloader(csv_path, output_dir, delay, unpaywall_email, enable_scihub)
    downloader.download_batch(limit=limit, start_from=start_from)


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='PubMed PDF下载器')
    parser.add_argument('csv_path', help='CSV文件路径')
    parser.add_argument('-o', '--output', default='pdfs', help='PDF保存目录 (默认: pdfs)')
    parser.add_argument('-l', '--limit', type=int, default=None, help='限制下载数量')
    parser.add_argument('-d', '--delay', type=float, default=1.0, help='请求间隔（秒）(默认: 1.0)')
    parser.add_argument('-s', '--start', type=int, default=0, help='从第几条开始 (默认: 0)')
    parser.add_argument('-e', '--email', default='your_email@example.com', 
                        help='Unpaywall API邮箱地址 (默认: your_email@example.com)')
    parser.add_argument('--enable-scihub', action='store_true',
                        help='启用 SciHub 作为最后备选来源（默认关闭）')
    
    args = parser.parse_args()
    
    pdfdownloader(
        csv_path=args.csv_path,
        output_dir=args.output,
        limit=args.limit,
        delay=args.delay,
        start_from=args.start,
        unpaywall_email=args.email,
        enable_scihub=args.enable_scihub
    )

