"""PubMed XML 解析。"""

from __future__ import annotations

import logging
import xml.etree.ElementTree as ET
from typing import Dict, List

logger = logging.getLogger(__name__)


def _element_full_text(elem: ET.Element | None) -> str:
    if elem is None:
        return ""
    return "".join(elem.itertext()).strip()


def extract_pub_date(pubmed_article: ET.Element) -> str:
    """提取尽可能完整的发布日期。"""
    date_fields = pubmed_article.findall(".//Article/ArticleDate")
    if date_fields:
        date = date_fields[0]
        year = (date.findtext("Year") or "").strip()
        month = (date.findtext("Month") or "").strip()
        day = (date.findtext("Day") or "").strip()
        return "-".join(part for part in [year, month, day] if part)

    pub_date = pubmed_article.find(".//PubDate")
    if pub_date is not None:
        year = pub_date.findtext("Year")
        month = pub_date.findtext("Month")
        day = pub_date.findtext("Day")
        medline = pub_date.findtext("MedlineDate")
        if year:
            parts = [year.strip()]
            if month:
                parts.append(month.strip())
            if day:
                parts.append(day.strip())
            return "-".join(parts)
        if medline:
            return medline.strip()
    return "N/A"


def parse_pubmed_xml(xml_content: str | bytes) -> List[Dict[str, str]]:
    """解析 PubMed XML，提取标准元数据字段。"""
    articles: List[Dict[str, str]] = []
    if isinstance(xml_content, bytes):
        xml_content = xml_content.decode("utf-8", errors="replace")

    try:
        root = ET.fromstring(xml_content)
    except ET.ParseError as exc:
        logger.error("XML 解析错误: %s", exc)
        return articles

    for pubmed_article in root.findall(".//PubmedArticle"):
        article: Dict[str, str] = {}

        pmid_elem = pubmed_article.find(".//MedlineCitation/PMID")
        pmid = (pmid_elem.text or "").strip() if pmid_elem is not None else "N/A"
        article["PMID"] = pmid
        article["URL"] = (
            f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/" if pmid != "N/A" else "N/A"
        )

        title_elem = pubmed_article.find(".//ArticleTitle")
        article["Title"] = _element_full_text(title_elem) or "N/A"

        authors: List[str] = []
        affiliations: List[str] = []
        for author in pubmed_article.findall(".//Author"):
            name_parts = []
            fore_name = _element_full_text(author.find("ForeName"))
            last_name = _element_full_text(author.find("LastName"))
            if fore_name:
                name_parts.append(fore_name)
            if last_name:
                name_parts.append(last_name)
            if name_parts:
                authors.append(" ".join(name_parts))

            for aff in author.findall("AffiliationInfo/Affiliation"):
                text = _element_full_text(aff)
                if text and text not in affiliations:
                    affiliations.append(text)

        article["Authors"] = "; ".join(authors) if authors else "N/A"
        article["Affiliations"] = "; ".join(affiliations) if affiliations else "N/A"

        journal_elem = pubmed_article.find(".//Journal/Title")
        article["Journal"] = _element_full_text(journal_elem) or "N/A"
        article["PubDate"] = extract_pub_date(pubmed_article)

        abstract_texts: List[str] = []
        for abstract in pubmed_article.findall(".//AbstractText"):
            text = _element_full_text(abstract)
            if text:
                label = abstract.get("Label")
                abstract_texts.append(f"{label}: {text}" if label else text)
        article["Abstract"] = " ".join(abstract_texts) if abstract_texts else "N/A"

        doi = None
        for article_id in pubmed_article.findall(".//ArticleIdList/ArticleId"):
            if article_id.get("IdType") == "doi" and article_id.text:
                doi = article_id.text.strip()
                break
        article["DOI"] = doi if doi else "N/A"

        articles.append(article)

    return articles
