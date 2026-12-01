#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NCBI eFetch XML 全文获取器
通过 NCBI 官方 eFetch 接口获取 PMC 文章 XML，提取 body 正文部分，
保存为结构化 JSON 和纯文本格式。

策略优先级:
  1. NCBI elink  PMID → PMCID
  2. eFetch      PMCID → 全文 XML (JATS 格式)
  3. 解析 XML   提取 body 各章节
  4. 备选        通过 DOI/PMID 直接 eFetch PubMed XML (摘要级)
"""

import os
import re
import time
import json
import logging
import requests
import pandas as pd
from pathlib import Path
from typing import Optional, Dict, List, Tuple
from xml.etree import ElementTree as ET

# ── 日志配置 ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('xml_fetch.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ── NCBI E-utilities 基础 URL ─────────────────────────────────────────────────
EUTILS_BASE = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"


class NcbiXmlFetcher:
    """
    通过 NCBI eFetch 获取 PMC 文章 XML 并提取正文。

    参数
    ----
    csv_path       : 包含文献信息的 CSV 文件路径
    output_dir     : 结果保存目录（子目录 json/ 和 txt/ 会自动创建）
    delay          : 两次 API 请求之间的等待秒数（NCBI 建议 ≥ 0.34 s）
    api_key        : NCBI API Key（可选，有 Key 可提高速率上限到 10 req/s）
    email          : 联系邮箱（NCBI 要求，用于滥用追踪）
    """

    def __init__(
        self,
        csv_path: str,
        output_dir: str = "xml_output",
        delay: float = 0.5,
        api_key: str = "",
        email: str = "your_email@example.com",
    ):
        self.csv_path = csv_path
        self.output_dir = Path(output_dir)
        self.delay = delay
        self.api_key = api_key
        self.email = email

        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": f"NcbiXmlFetcher/1.0 ({email})",
            "Accept": "application/xml, text/xml, */*",
        })

        # 创建输出子目录
        (self.output_dir / "json").mkdir(parents=True, exist_ok=True)
        (self.output_dir / "txt").mkdir(parents=True, exist_ok=True)
        (self.output_dir / "xml").mkdir(parents=True, exist_ok=True)

        self.stats = {
            "total": 0,
            "pmc_full_text": 0,
            "no_pmcid": 0,
            "empty_body": 0,
            "failed": 0,
            "skipped": 0,
        }
        # 无 PMCID 的文章汇总（PMID 查完后三种策略均未找到 PMCID）
        self.no_pmcid_records: List[Dict] = []
        # 有 PMCID 但 XML body 为空的文章汇总
        self.empty_body_records: List[Dict] = []
        # 其他技术性失败（网络/XML 解析错误等）
        self.failed_records: List[Dict] = []

    # ── 内部工具 ──────────────────────────────────────────────────────────────

    def _build_params(self, extra: Dict) -> Dict:
        """添加公共参数（email、api_key）"""
        params = {"email": self.email}
        if self.api_key:
            params["api_key"] = self.api_key
        params.update(extra)
        return params

    def _get(self, url: str, params: Dict, timeout: int = 20) -> Optional[requests.Response]:
        """带重试的 GET 请求"""
        for attempt in range(3):
            try:
                resp = self.session.get(url, params=params, timeout=timeout)
                resp.raise_for_status()
                return resp
            except requests.HTTPError as e:
                if resp.status_code == 429:
                    wait = 2 ** (attempt + 2)
                    logger.warning(f"请求频率超限，等待 {wait}s 后重试...")
                    time.sleep(wait)
                else:
                    logger.debug(f"HTTP 错误 [{attempt+1}/3]: {e}")
                    if attempt == 2:
                        return None
            except requests.RequestException as e:
                logger.debug(f"请求失败 [{attempt+1}/3]: {e}")
                if attempt == 2:
                    return None
                time.sleep(2 ** attempt)
        return None

    # ── Step 1: PMID → PMCID（多策略） ──────────────────────────────────────

    def _resolve_pmcid(self, pmid: str, pmcid_hint: Optional[str] = None) -> Optional[str]:
        """
        多策略 PMCID 查找，按优先级依次尝试：

        0. CSV 中已有 PMCID（直接返回，无需 API 调用）
        1. elink:    pubmed → pmc
        2. esearch:  db=pmc&term={pmid}[pmid]
        3. esummary: db=pubmed → articleids[type=pmc]

        返回格式统一为 "PMC1234567"，若全部失败返回 None。
        """
        # 策略 0: 使用 CSV 中已有的 PMCID
        if pmcid_hint:
            cleaned = str(pmcid_hint).strip()
            if cleaned.upper().startswith("PMC") and cleaned[3:].isdigit():
                logger.debug(f"  [PMID {pmid}] 使用 CSV 中的 PMCID: {cleaned}")
                return cleaned
            if cleaned.isdigit():
                return f"PMC{cleaned}"

        # 策略 1: elink (pubmed → pmc)
        pmcid = self._elink_pmcid(pmid)
        if pmcid:
            logger.info(f"  [PMID {pmid}] elink 找到 PMCID: {pmcid}")
            return pmcid
        time.sleep(self.delay)

        # 策略 2: esearch (db=pmc, term={pmid}[pmid])
        pmcid = self._esearch_pmc_by_pmid(pmid)
        if pmcid:
            logger.info(f"  [PMID {pmid}] esearch 找到 PMCID: {pmcid}")
            return pmcid
        time.sleep(self.delay)

        # 策略 3: esummary (db=pubmed → articleids)
        pmcid = self._esummary_pmcid(pmid)
        if pmcid:
            logger.info(f"  [PMID {pmid}] esummary 找到 PMCID: {pmcid}")
        else:
            logger.info(f"  [PMID {pmid}] 三种策略均未找到 PMCID，将使用 PubMed 摘要")
        return pmcid

    def _elink_pmcid(self, pmid: str) -> Optional[str]:
        """策略 1 — elink: pubmed → pmc"""
        url = f"{EUTILS_BASE}/elink.fcgi"
        params = self._build_params({
            "dbfrom": "pubmed",
            "db": "pmc",
            "id": pmid,
            "retmode": "json",
        })
        resp = self._get(url, params)
        if not resp:
            return None
        try:
            data = resp.json()
            linksets = data.get("linksets", [])
            if not linksets:
                return None
            for linksetdb in linksets[0].get("linksetdbs", []):
                if linksetdb.get("dbto") == "pmc":
                    ids = linksetdb.get("ids", [])
                    if ids:
                        return f"PMC{ids[0]}"
        except Exception as e:
            logger.debug(f"elink 解析失败: {e}")
        return None

    def _esearch_pmc_by_pmid(self, pmid: str) -> Optional[str]:
        """策略 2 — esearch: 在 PMC 库中以 [pmid] 字段检索"""
        url = f"{EUTILS_BASE}/esearch.fcgi"
        params = self._build_params({
            "db": "pmc",
            "term": f"{pmid}[pmid]",
            "retmode": "json",
            "retmax": 1,
        })
        resp = self._get(url, params)
        if not resp:
            return None
        try:
            data = resp.json()
            ids = data.get("esearchresult", {}).get("idlist", [])
            if ids:
                return f"PMC{ids[0]}"
        except Exception as e:
            logger.debug(f"esearch PMC 解析失败: {e}")
        return None

    def _esummary_pmcid(self, pmid: str) -> Optional[str]:
        """策略 3 — esummary: PubMed 摘要记录中的 articleids 字段"""
        url = f"{EUTILS_BASE}/esummary.fcgi"
        params = self._build_params({
            "db": "pubmed",
            "id": pmid,
            "retmode": "json",
        })
        resp = self._get(url, params)
        if not resp:
            return None
        try:
            data = resp.json()
            result = data.get("result", {})
            record = result.get(str(pmid), {})
            for article_id in record.get("articleids", []):
                if article_id.get("idtype") == "pmc":
                    pmc_val = str(article_id.get("value", "")).strip()
                    if pmc_val:
                        if not pmc_val.upper().startswith("PMC"):
                            pmc_val = f"PMC{pmc_val}"
                        return pmc_val
        except Exception as e:
            logger.debug(f"esummary 解析失败: {e}")
        return None

    # 保留旧名称供兼容调用
    def pmid_to_pmcid(self, pmid: str) -> Optional[str]:
        """兼容旧接口，等价于 _elink_pmcid。"""
        return self._elink_pmcid(pmid)

    # ── Step 2: eFetch 获取 PMC XML ───────────────────────────────────────────

    def fetch_pmc_xml(self, pmcid: str) -> Optional[str]:
        """
        使用 eFetch 获取 PMC 文章完整 XML (JATS 格式)。
        pmcid 格式: "PMC1234567" 或纯数字 "1234567"
        """
        numeric_id = re.sub(r"[^0-9]", "", pmcid)
        url = f"{EUTILS_BASE}/efetch.fcgi"
        params = self._build_params({
            "db": "pmc",
            "id": numeric_id,
            "rettype": "xml",
            "retmode": "xml",
        })
        resp = self._get(url, params, timeout=30)
        if resp and resp.text.strip().startswith("<"):
            return resp.text
        return None

    def fetch_pubmed_xml(self, pmid: str) -> Optional[str]:
        """
        使用 eFetch 获取 PubMed 摘要级 XML（作为备选，当 PMC 无全文时）。
        """
        url = f"{EUTILS_BASE}/efetch.fcgi"
        params = self._build_params({
            "db": "pubmed",
            "id": pmid,
            "rettype": "xml",
            "retmode": "xml",
        })
        resp = self._get(url, params, timeout=20)
        if resp and resp.text.strip().startswith("<"):
            return resp.text
        return None

    # ── Step 3: 解析 PMC XML → body ──────────────────────────────────────────

    @staticmethod
    def _elem_text(elem: ET.Element) -> str:
        """递归提取元素下所有文本，跳过上标/下标标记但保留内容。"""
        parts = []
        if elem.text:
            parts.append(elem.text.strip())
        for child in elem:
            parts.append(NcbiXmlFetcher._elem_text(child))
            if child.tail:
                parts.append(child.tail.strip())
        return " ".join(p for p in parts if p)

    def _parse_section(self, sec_elem: ET.Element, depth: int = 1) -> Dict:
        """
        递归解析 <sec> 元素，返回结构化字典：
        {
            "title": "...",
            "paragraphs": ["...", "..."],
            "subsections": [...]
        }
        """
        section: Dict = {"title": "", "paragraphs": [], "subsections": []}

        for child in sec_elem:
            tag = child.tag.split("}")[-1] if "}" in child.tag else child.tag

            if tag == "title":
                section["title"] = self._elem_text(child)

            elif tag == "p":
                text = self._elem_text(child).strip()
                if text:
                    section["paragraphs"].append(text)

            elif tag == "sec":
                subsec = self._parse_section(child, depth + 1)
                if subsec["title"] or subsec["paragraphs"] or subsec["subsections"]:
                    section["subsections"].append(subsec)

            elif tag in ("fig", "table-wrap"):
                # 提取图/表标题
                caption_elem = child.find(".//{*}caption")
                if caption_elem is not None:
                    caption_text = self._elem_text(caption_elem).strip()
                    if caption_text:
                        section["paragraphs"].append(f"[{tag.upper()}] {caption_text}")

            elif tag == "list":
                items = []
                for item in child.findall(".//{*}p"):
                    t = self._elem_text(item).strip()
                    if t:
                        items.append(t)
                if items:
                    section["paragraphs"].append("• " + "\n• ".join(items))

        return section

    def parse_pmc_body(self, xml_text: str) -> Dict:
        """
        解析 PMC JATS XML，提取:
        - 元数据 (title, authors, journal, year, doi, pmid, pmcid)
        - abstract
        - body (各 section)

        返回结构化字典。
        """
        result: Dict = {
            "metadata": {},
            "abstract": "",
            "body": [],
            "body_text": "",    # 拼接后的纯文本 body
        }

        try:
            root = ET.fromstring(xml_text.encode("utf-8"))
        except ET.ParseError as e:
            logger.error(f"XML 解析失败: {e}")
            return result

        # ── 元数据 ────────────────────────────────────────────────────────────
        meta = result["metadata"]

        # 标题
        title_elem = root.find(".//{*}article-title")
        if title_elem is not None:
            meta["title"] = self._elem_text(title_elem)

        # 作者列表
        authors = []
        for contrib in root.findall(".//{*}contrib[@contrib-type='author']"):
            surname = contrib.find(".//{*}surname")
            given = contrib.find(".//{*}given-names")
            name_parts = []
            if given is not None and given.text:
                name_parts.append(given.text.strip())
            if surname is not None and surname.text:
                name_parts.append(surname.text.strip())
            if name_parts:
                authors.append(" ".join(name_parts))
        meta["authors"] = authors

        # 期刊
        journal_elem = root.find(".//{*}journal-title")
        if journal_elem is not None:
            meta["journal"] = self._elem_text(journal_elem)

        # 年份
        year_elem = root.find(".//{*}pub-date/{*}year")
        if year_elem is not None:
            meta["year"] = year_elem.text

        # DOI
        for article_id in root.findall(".//{*}article-id"):
            id_type = article_id.get("pub-id-type", "")
            if id_type == "doi":
                meta["doi"] = article_id.text
            elif id_type == "pmid":
                meta["pmid"] = article_id.text
            elif id_type == "pmc":
                meta["pmcid"] = f"PMC{article_id.text}"

        # ── 摘要 ──────────────────────────────────────────────────────────────
        abstract_parts = []
        for abs_elem in root.findall(".//{*}abstract"):
            abs_type = abs_elem.get("abstract-type", "main")
            if abs_type in ("main", ""):
                for p in abs_elem.findall(".//{*}p"):
                    t = self._elem_text(p).strip()
                    if t:
                        abstract_parts.append(t)
                # 结构化摘要（带 sec）
                for sec in abs_elem.findall(".//{*}sec"):
                    sec_title_elem = sec.find("{*}title")
                    if sec_title_elem is not None:
                        abstract_parts.append(
                            f"[{self._elem_text(sec_title_elem).upper()}]"
                        )
                    for p in sec.findall("{*}p"):
                        t = self._elem_text(p).strip()
                        if t:
                            abstract_parts.append(t)
                break  # 只取第一个 abstract
        result["abstract"] = "\n\n".join(abstract_parts)

        # ── Body ──────────────────────────────────────────────────────────────
        body_elem = root.find(".//{*}body")
        if body_elem is None:
            logger.debug("未找到 <body> 元素（可能是摘要级 XML）")
            return result

        sections = []
        for sec in body_elem.findall("{*}sec"):
            parsed = self._parse_section(sec)
            if parsed["title"] or parsed["paragraphs"] or parsed["subsections"]:
                sections.append(parsed)

        # 若 body 下没有直接的 sec（有些文章直接有 p），则打包为一个匿名 section
        if not sections:
            paragraphs = []
            for p in body_elem.findall("{*}p"):
                t = self._elem_text(p).strip()
                if t:
                    paragraphs.append(t)
            if paragraphs:
                sections.append({"title": "Body", "paragraphs": paragraphs, "subsections": []})

        result["body"] = sections

        # 生成纯文本拼接版本
        text_lines: List[str] = []
        self._sections_to_text(sections, text_lines, indent=0)
        result["body_text"] = "\n\n".join(text_lines)

        return result

    def _sections_to_text(self, sections: List[Dict], lines: List[str], indent: int):
        """递归将 section 列表转换为纯文本行。"""
        prefix = "#" * (indent + 1) + " " if indent < 3 else "  " * indent
        for sec in sections:
            if sec["title"]:
                lines.append(f"{prefix}{sec['title']}")
            for para in sec["paragraphs"]:
                lines.append(para)
            if sec["subsections"]:
                self._sections_to_text(sec["subsections"], lines, indent + 1)

    # ── Step 3b: 解析 PubMed 摘要 XML（备选） ────────────────────────────────

    def parse_pubmed_abstract(self, xml_text: str) -> Dict:
        """解析 PubMed XML，仅提取元数据与摘要。"""
        result: Dict = {
            "metadata": {},
            "abstract": "",
            "body": [],
            "body_text": "",
        }
        try:
            root = ET.fromstring(xml_text.encode("utf-8"))
        except ET.ParseError as e:
            logger.error(f"PubMed XML 解析失败: {e}")
            return result

        meta = result["metadata"]

        title_elem = root.find(".//{*}ArticleTitle")
        if title_elem is not None:
            meta["title"] = self._elem_text(title_elem)

        authors = []
        for author in root.findall(".//{*}Author"):
            last = author.find("{*}LastName")
            first = author.find("{*}ForeName")
            parts = []
            if first is not None and first.text:
                parts.append(first.text.strip())
            if last is not None and last.text:
                parts.append(last.text.strip())
            if parts:
                authors.append(" ".join(parts))
        meta["authors"] = authors

        journal_elem = root.find(".//{*}Journal/{*}Title")
        if journal_elem is not None:
            meta["journal"] = journal_elem.text

        year_elem = root.find(".//{*}PubDate/{*}Year")
        if year_elem is not None:
            meta["year"] = year_elem.text

        pmid_elem = root.find(".//{*}PMID")
        if pmid_elem is not None:
            meta["pmid"] = pmid_elem.text

        for aid in root.findall(".//{*}ArticleId"):
            if aid.get("IdType") == "doi":
                meta["doi"] = aid.text

        abstract_parts = []
        for abs_text in root.findall(".//{*}AbstractText"):
            label = abs_text.get("Label", "")
            text = (abs_text.text or "").strip()
            if label:
                abstract_parts.append(f"[{label}] {text}")
            elif text:
                abstract_parts.append(text)
        result["abstract"] = "\n\n".join(abstract_parts)

        return result

    # ── 保存结果 ──────────────────────────────────────────────────────────────

    def save_results(self, pmid: str, data: Dict, xml_text: str, source: str):
        """
        保存三种格式:
        - xml/<pmid>.xml  原始 XML
        - json/<pmid>.json 结构化 JSON
        - txt/<pmid>.txt  纯文本正文
        """
        # 原始 XML
        xml_path = self.output_dir / "xml" / f"{pmid}.xml"
        xml_path.write_text(xml_text, encoding="utf-8")

        # 增加来源标记
        data["_source"] = source
        data["_pmid"] = pmid

        # JSON
        json_path = self.output_dir / "json" / f"{pmid}.json"
        json_path.write_text(
            json.dumps(data, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )

        # 纯文本（摘要 + body）
        txt_lines = []
        meta = data.get("metadata", {})
        if meta.get("title"):
            txt_lines.append(f"TITLE: {meta['title']}")
        if meta.get("authors"):
            txt_lines.append(f"AUTHORS: {'; '.join(meta['authors'])}")
        if meta.get("journal"):
            txt_lines.append(f"JOURNAL: {meta['journal']}")
        if meta.get("year"):
            txt_lines.append(f"YEAR: {meta['year']}")
        if meta.get("doi"):
            txt_lines.append(f"DOI: {meta['doi']}")
        if meta.get("pmid"):
            txt_lines.append(f"PMID: {meta['pmid']}")
        if meta.get("pmcid"):
            txt_lines.append(f"PMCID: {meta['pmcid']}")
        txt_lines.append(f"SOURCE: {source}")
        txt_lines.append("")

        abstract = data.get("abstract", "")
        if abstract:
            txt_lines.append("## ABSTRACT")
            txt_lines.append(abstract)
            txt_lines.append("")

        body_text = data.get("body_text", "")
        if body_text:
            txt_lines.append("## BODY")
            txt_lines.append(body_text)

        txt_path = self.output_dir / "txt" / f"{pmid}.txt"
        txt_path.write_text("\n".join(txt_lines), encoding="utf-8")

        logger.info(f"  → 已保存: json/{pmid}.json  txt/{pmid}.txt  xml/{pmid}.xml")

    # ── 单篇文章处理流程 ──────────────────────────────────────────────────────

    def process_article(
        self,
        pmid: str,
        doi: Optional[str] = None,
        pmcid_hint: Optional[str] = None,
    ) -> str:
        """
        处理单篇文章，返回以下状态码之一：

        "success"    — 找到 PMCID 且 body 非空，已保存全文
        "no_pmcid"   — 三种策略均未找到 PMCID，直接终止
        "empty_body" — 找到 PMCID 但 XML body 为空，直接终止
        "error"      — 网络/XML 解析等技术性失败

        注意：无 PMCID 或 body 为空时不再回退获取摘要元数据，
              由调用方将其汇总到专用 CSV。

        参数
        ----
        pmid        : PubMed ID
        doi         : DOI（可选，仅用于日志）
        pmcid_hint  : CSV 中已有的 PMCID（可节省 API 调用）
        """
        logger.info(f"  [PMID {pmid}] 查询 PMCID（多策略）...")

        # ── Step 1: 查找 PMCID ────────────────────────────────────────────────
        pmcid = self._resolve_pmcid(pmid, pmcid_hint=pmcid_hint)
        time.sleep(self.delay)

        if not pmcid:
            logger.warning(f"  ⚪ [PMID {pmid}] 未找到 PMCID，记录到 no_pmcid 列表")
            self.stats["no_pmcid"] += 1
            return "no_pmcid"

        # ── Step 2: eFetch PMC XML ────────────────────────────────────────────
        logger.info(f"  [PMID {pmid}] 找到 PMCID: {pmcid}，正在获取 XML...")
        xml_text = self.fetch_pmc_xml(pmcid)
        time.sleep(self.delay)

        if not xml_text:
            logger.warning(f"  ⚠️  [PMID {pmid}] eFetch 返回空响应")
            self.stats["failed"] += 1
            return "error"

        # ── Step 3: 解析 body ─────────────────────────────────────────────────
        data = self.parse_pmc_body(xml_text)
        has_body = bool(data.get("body_text", "").strip())

        if not has_body:
            logger.warning(f"  🟡 [PMID {pmid}] PMCID={pmcid}，XML body 为空，记录到 empty_body 列表")
            self.stats["empty_body"] += 1
            # 将解析到的元数据一并返回，供调用方写入 CSV
            return "empty_body"

        # ── Step 4: 保存成功结果 ──────────────────────────────────────────────
        self.save_results(pmid, data, xml_text, source="pmc_fulltext")
        logger.info(f"  ✅ [PMID {pmid}] 全文保存成功（{len(data['body_text'])} 字符）")
        self.stats["pmc_full_text"] += 1
        return "success"

    # ── 批量处理入口 ──────────────────────────────────────────────────────────

    def load_csv(self) -> pd.DataFrame:
        try:
            df = pd.read_csv(self.csv_path, encoding="utf-8")
            logger.info(f"加载 CSV: {len(df)} 条记录")
            return df
        except Exception as e:
            logger.error(f"加载 CSV 失败: {e}")
            raise

    def fetch_batch(self, limit: Optional[int] = None, start_from: int = 0):
        """
        批量从 NCBI 获取文章 XML 并提取正文。

        参数
        ----
        limit       : 最多处理多少篇（None 表示全部）
        start_from  : 从第几行开始（0 索引，支持断点续传）
        """
        df = self.load_csv()

        # 自动识别列名（兼容多种写法）
        pmid_col = next(
            (c for c in df.columns if c.upper() in ("PMID", "PUBMED_ID", "PUBMEDID")),
            None
        )
        doi_col = next(
            (c for c in df.columns if c.upper() in ("DOI",)),
            None
        )
        # PMCID 列：若 CSV 中已存在则直接复用，跳过 API 查询
        pmcid_col = next(
            (c for c in df.columns
             if c.upper() in ("PMCID", "PMC_ID", "PMC ID", "PMCIDENTIFIER")),
            None
        )
        if pmcid_col:
            logger.info(f"检测到 PMCID 列: '{pmcid_col}'，将优先使用 CSV 中已有的 PMCID")
        else:
            logger.info("CSV 中无 PMCID 列，将通过 NCBI API 动态查询 PMCID")

        if not pmid_col:
            # 尝试从 URL 列提取 PMID
            url_col = next(
                (c for c in df.columns if "url" in c.lower()),
                None
            )
            if url_col:
                logger.info(f"未找到 PMID 列，将从 URL 列 '{url_col}' 提取 PMID")
                df["_pmid_extracted"] = df[url_col].apply(
                    lambda u: re.search(r"/(\d+)/?$", str(u)).group(1)
                    if re.search(r"/(\d+)/?$", str(u)) else None
                )
                pmid_col = "_pmid_extracted"
            else:
                logger.error("CSV 中未找到 PMID 列，也未找到可解析的 URL 列，终止。")
                return

        total = len(df)
        end_idx = min(start_from + limit, total) if limit else total
        subset = df.iloc[start_from:end_idx]
        self.stats["total"] = len(subset)

        logger.info(
            f"开始批量获取: 共 {len(subset)} 篇"
            f"（第 {start_from+1}–{end_idx} 行）"
        )

        for i, (idx, row) in enumerate(subset.iterrows(), 1):
            pmid = str(row[pmid_col]).strip()

            # ── DOI ──────────────────────────────────────────────────────────
            doi = None
            if doi_col and pd.notna(row.get(doi_col)):
                raw_doi = str(row[doi_col]).strip()
                doi = re.sub(r"^https?://(dx\.)?doi\.org/", "", raw_doi)
                if doi.lower() in ("nan", "n/a", ""):
                    doi = None

            # ── PMCID（来自 CSV，可为空） ─────────────────────────────────────
            pmcid_hint = None
            if pmcid_col and pd.notna(row.get(pmcid_col)):
                raw_pmcid = str(row[pmcid_col]).strip()
                if raw_pmcid.lower() not in ("nan", "n/a", "none", ""):
                    pmcid_hint = raw_pmcid

            if not pmid or pmid.lower() in ("nan", "none", ""):
                logger.warning(f"[{i}/{len(subset)}] 跳过：PMID 为空（行 {idx+1}）")
                self.stats["skipped"] += 1
                continue

            # 如果文件已存在，跳过
            if (self.output_dir / "json" / f"{pmid}.json").exists():
                logger.info(f"[{i}/{len(subset)}] 已存在，跳过: PMID {pmid}")
                self.stats["skipped"] += 1
                continue

            logger.info(f"\n[{i}/{len(subset)}] 处理 PMID {pmid}"
                        + (f"  (CSV PMCID: {pmcid_hint})" if pmcid_hint else ""))

            status = self.process_article(pmid, doi, pmcid_hint=pmcid_hint)

            # ── 收集原始行的基础字段，写入汇总 CSV ───────────────────────────
            base_rec: Dict = {"PMID": pmid, "DOI": doi}
            for col in ("Title", "Authors", "Journal", "PubDate"):
                if col in row.index:
                    base_rec[col] = row[col]

            if status == "no_pmcid":
                self.no_pmcid_records.append(base_rec)
            elif status == "empty_body":
                self.empty_body_records.append(base_rec)
            elif status == "error":
                self.failed_records.append(base_rec)

        self._print_stats()

        # ── 保存三张汇总 CSV ─────────────────────────────────────────────────
        if self.no_pmcid_records:
            path = self.output_dir / "no_pmcid.csv"
            pd.DataFrame(self.no_pmcid_records).to_csv(
                path, index=False, encoding="utf-8-sig"
            )
            logger.info(f"无 PMCID 记录（{len(self.no_pmcid_records)} 篇）已保存: {path}")

        if self.empty_body_records:
            path = self.output_dir / "empty_body.csv"
            pd.DataFrame(self.empty_body_records).to_csv(
                path, index=False, encoding="utf-8-sig"
            )
            logger.info(f"body 为空记录（{len(self.empty_body_records)} 篇）已保存: {path}")

        if self.failed_records:
            path = self.output_dir / "fetch_errors.csv"
            pd.DataFrame(self.failed_records).to_csv(
                path, index=False, encoding="utf-8-sig"
            )
            logger.info(f"技术性错误记录（{len(self.failed_records)} 篇）已保存: {path}")

    def _print_stats(self):
        logger.info("\n" + "=" * 60)
        logger.info("获取统计:")
        logger.info(f"  总计处理   : {self.stats['total']}")
        logger.info(f"  ✅ 全文成功 : {self.stats['pmc_full_text']}")
        logger.info(f"  ⚪ 无 PMCID : {self.stats['no_pmcid']}  → no_pmcid.csv")
        logger.info(f"  🟡 body 为空: {self.stats['empty_body']}  → empty_body.csv")
        logger.info(f"  ❌ 技术失败 : {self.stats['failed']}  → fetch_errors.csv")
        logger.info(f"  ⏭  跳过     : {self.stats['skipped']}")
        logger.info("=" * 60)


# ── 便捷入口函数 ──────────────────────────────────────────────────────────────

def fetch_xml_bodies(
    csv_path: str,
    output_dir: str = "xml_output",
    limit: Optional[int] = None,
    delay: float = 0.5,
    start_from: int = 0,
    api_key: str = "",
    email: str = "your_email@example.com",
):
    """
    从 CSV 批量获取 NCBI XML 全文并提取 body。

    示例
    ----
    fetch_xml_bodies(
        csv_path="metadata.csv",
        output_dir="xml_output",
        limit=20,
        email="researcher@university.edu",
        api_key="your_ncbi_api_key",   # 可选
    )
    """
    fetcher = NcbiXmlFetcher(
        csv_path=csv_path,
        output_dir=output_dir,
        delay=delay,
        api_key=api_key,
        email=email,
    )
    fetcher.fetch_batch(limit=limit, start_from=start_from)


# ── CLI 入口 ──────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="NCBI eFetch XML 全文获取器",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("csv_path", help="CSV 文件路径（需含 PMID 或 URL 列）")
    parser.add_argument("-o", "--output", default="xml_output", help="输出目录")
    parser.add_argument("-l", "--limit", type=int, default=None, help="最多处理篇数")
    parser.add_argument("-d", "--delay", type=float, default=0.5, help="请求间隔（秒）")
    parser.add_argument("-s", "--start", type=int, default=0, help="从第几行开始（0 索引）")
    parser.add_argument("-k", "--api-key", default="", dest="api_key", help="NCBI API Key")
    parser.add_argument(
        "-e", "--email", default="your_email@example.com",
        help="联系邮箱（NCBI 要求）"
    )

    args = parser.parse_args()

    fetch_xml_bodies(
        csv_path=args.csv_path,
        output_dir=args.output,
        limit=args.limit,
        delay=args.delay,
        start_from=args.start,
        api_key=args.api_key,
        email=args.email,
    )
