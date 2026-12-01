#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MinerU 解析后处理：使用 LangChain 调用 DeepSeek（OpenAI 兼容）对解析文本做批处理。

特性：
- 批量遍历 MinerU 输出目录（默认找 **/*.xml）
- 自动跳过已处理（基于输出 jsonl 中已存在的 doc_id）
- 并发调用（线程池，适合网络 IO）
- 智能 XML 分块：优先按标题层级切分，控制单块 token 数
- 对每一分块分别调用 LLM，最后合并提取结果
- 统计总耗时、单篇耗时

使用：
  export DEEPSEEK_API_KEY="xxxx"
  python langchain_deepseek_postprocess.py -i parsed_output/ -o llm_results.jsonl
"""

import argparse
import json
import os
import random
import re
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple


DEFAULT_PROMPT ="""你是一个专业的计算流行病学家、病毒学专家与知识图谱架构师。当前任务是从论文文本中抽取“真实生物个体层面的跨物种溢出事件（Cross-species Spillover Events）”及其相关实体。
请阅读输入的论文结构化文本。所有实体键值（如 virus, host, location, disease 等）必须统一规范化为标准英文或拉丁学名；只有 evidence 字段必须 100% 保留原文语言和原始表述。若文中未提及某项，请直接在 JSON 中删除该字段的键值对，绝对不要填写任何形式的占位符。

请先做极简分析（1-3 句即可），然后立即输出一个严格的 JSON 对象。绝对不要输出 Markdown 代码块标记（如 ```json），不要在 JSON 后追加任何解释。

【第一部分：提取范围与研判逻辑】
1. 核心目标：顶层字段表示当前片段的实体全集摘要；`events` 数组提取独立的跨物种溢出事件。事件至少需围绕 `virus`, `host`, `location`, `year` 组织。
2. 跨物种界定：仅提取真实的跨物种跳跃或溢出。坚决排除已知宿主群体的“常规种内流行病（Endemic/Intra-species transmission）”（例如：单纯的牛群感染牛病毒、猪群感染猪病毒），除非有直接证据表明其属于跨物种暴露。
3. 排除体外噪音：排除基于细胞株或体外系统的 in vitro 感染实验（例如 BHK-21, Vero, HEK293, MDCK, C6/36, cell line, cultured cells 等）。只提取真实动物、人类或自然宿主个体层面的感染、暴露或检测事件。
4. 排除阴性结果：必须仔细识别上下文中的否定词（如 no, not, absence of, failed to 等）。如果原文明确指出“未检测到病毒”、“没有观察到跨物种传播”，这属于阴性研究结果，绝对禁止将其提取为事件！
5. 证据孤立原则：仅保留当前片段有直接证据支持的事件。不要脑补，不要把不同地点/年份/宿主的事件强行捏合成一条。

【第二部分：格式规范与防幻觉红线】
6. 占位符绝对禁令（致命红线）：绝对禁止输出任何表示“未知”、“未提及”或“不适用”的占位符（包括但不限于 "Not specified", "Not Reported", "N/A", "None", "Unknown", "Unclear" 等）。只要原文没有明确提供该字段的信息，必须彻底删除该键值对（Key-Value）！
7. 地点高分辨率要求：`location` 必须提取到尽可能详细的最细粒度（包含省/州、城市、村庄或具体的地理特征描述，如 "two islands in the subtropical zone, Japan"）。绝不能仅泛泛输出国家名，除非原文真的只写了国家。
8. 数据类型强制锁定：所有输出的值必须是字符串（String）或字符串组成的数组/对象。尤其是 `year` 字段，即使是单个年份，也必须加上双引号输出为字符串（如 "2004"），绝对不能输出为整数（Integer）或浮点数。
9. 参考文献屏蔽：严禁从 References / Bibliography / Literature cited / 参考文献列表中提取事件。若文本片段看似论文标题、书目信息或引用列表，请直接忽略。

【JSON 结构】
{
  "virus": "病毒英文全称或缩写",
  "pathogenic_protein": "与致病机制、宿主受体结合、毒力或突变相关的关键病毒蛋白",
  "host_protein": "宿主受体、宿主结合蛋白或宿主分子靶点，如 ACE2, DPP4, transferrin receptor",
  "host": "宿主物种英文名（优选拉丁学名）",
  "associate_disease": "相关疾病英文名",
  "symptoms": "宿主症状英文原文；仅当文中明确无症状时填写 Asymptomatic",
  "location": "尽可能详细的具体地理位置（省/市/特征描述）",
  "year": "具体年份或时间范围（必须是字符串）",
  "spillover_route": "跨物种溢出的主要途径，如 direct contact, vector-borne transmission, food-borne exposure, aerosol, fecal-oral, intermediate host 等",
  "treatment_and_vaccine": "治疗、干预或疫苗",
  "methods": "研究/检测方法英文",
  "evidence": "支撑顶层摘要的关键原文。若包含 LaTeX 反斜杠（如 \\alpha），必须写成 JSON 合法形式（如 \\\\alpha）",
  "events": [
    {
      "virus": "事件中的病毒",
      "host": "事件中的宿主",
      "host_protein": "事件中的宿主受体/宿主蛋白",
      "location": "事件地点",
      "year": "事件年份/时间",
      "spillover_route": "事件中的主要溢出途径",
      "associate_disease": "事件相关疾病",
      "symptoms": "事件相关症状",
      "pathogenic_protein": "事件相关病毒蛋白",
      "treatment_and_vaccine": "事件相关干预",
      "methods": "事件相关方法",
      "evidence": "支撑该事件的关键原文"
    }
  ]
}
请确保最终输出直接以 `{` 开始、以 `}` 结束，不包含任何外部 Markdown 格式。缺失信息直接省略对应键。"""
# ─────────────────── 文件 / 文档工具 ───────────────────

DEFAULT_INPUT_PATTERNS = ("**/*.xml", "**/*.md")

API_TIMING_LOCK = threading.Lock()
API_CALL_COUNT = 0
API_CALL_TOTAL_SEC = 0.0


def iter_input_files(root: Path, pattern: str) -> List[Path]:
    """
    收集输入文件，支持：
    - 单个 glob：`**/*.xml`
    - 多个 glob（逗号分隔）：`**/*.xml,**/*.md`
    - 空字符串：使用默认模式，同时读取 XML 和 Markdown
    """
    raw = (pattern or "").strip()
    patterns = [p.strip() for p in raw.split(",") if p.strip()] or list(DEFAULT_INPUT_PATTERNS)

    seen: Set[Path] = set()
    files: List[Path] = []
    for one_pattern in patterns:
        for p in root.glob(one_pattern):
            if p.is_file() and p not in seen:
                seen.add(p)
                files.append(p)
    return sorted(files)


def load_existing_doc_ids(*jsonl_paths: Path) -> Set[str]:
    """从一个或多个 JSONL 文件中收集已处理的 doc_id，用于断点续跑去重。"""
    ids: Set[str] = set()
    for jsonl_path in jsonl_paths:
        if not jsonl_path or not Path(jsonl_path).exists():
            continue
        with open(jsonl_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    doc_id = obj.get("doc_id")
                    if doc_id:
                        ids.add(str(doc_id))
                except Exception:
                    continue
    return ids


def make_doc_id(md_path: Path, root: Path) -> str:
    return str(md_path.relative_to(root)).replace("\\", "/")


def _truncate_text(text: str, max_chars: int) -> str:
    text = text.strip()
    if max_chars and len(text) > max_chars:
        head = text[: max_chars // 2]
        tail = text[-max_chars // 2 :]
        return head + "\n\n[...TRUNCATED...]\n\n" + tail
    return text


REFERENCE_HEADER_RE = re.compile(
    r"(?im)^(?:\s{0,3}#{1,6}\s*)?"
    r"(?:references?|bibliography|bibliographie|literature\s+cited|works\s+cited|cited\s+literature|参考文献)"
    r"\s*[:：]?\s*$"
)


def truncate_references_section(text: str) -> str:
    """
    在本地物理截断参考文献部分，避免把无用 citation 列表送进切分器和模型。

    该函数匹配 Markdown 标题或普通行标题形式的 References / Bibliography 等头部，
    命中后直接丢弃其后的全部内容。
    """
    if not text:
        return text
    match = REFERENCE_HEADER_RE.search(text)
    if not match:
        return text
    return text[: match.start()].rstrip()


def _xml_find_text(root: ET.Element, tag: str) -> str:
    node = root.find(tag)
    if node is None:
        return ""
    return " ".join(part.strip() for part in node.itertext() if part and part.strip()).strip()


def inspect_xml_article(xml_path: Path) -> Dict[str, Any]:
    """
    读取 PubMed OA 风格 XML，并返回轻量结构化元数据。

    这里单独暴露 body_text_length，方便在正文过短时直接跳过抽取并单独分流。
    """
    raw = xml_path.read_text(encoding="utf-8", errors="ignore")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        fallback_text = raw.strip()
        return {
            "title": "",
            "abstract": "",
            "body_text": fallback_text,
            "body_text_length": len(fallback_text),
            "xml_parse_error": True,
        }

    title = _xml_find_text(root, "title")
    abstract = _xml_find_text(root, "abstract")
    body_text = _normalize_body_text(_xml_find_text(root, "body_text"))
    return {
        "title": title,
        "abstract": abstract,
        "body_text": body_text,
        "body_text_length": len(body_text),
        "xml_parse_error": False,
    }


def _normalize_body_text(body_text: str) -> str:
    text = (body_text or "").replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    normalized: List[str] = []

    def is_probable_heading(line: str) -> bool:
        stripped = line.strip()
        if not stripped or len(stripped) > 120:
            return False
        if re.search(r"[.!?;:]$", stripped):
            return False
        tokens = re.findall(r"[A-Za-z0-9][A-Za-z0-9'’/+-]*", stripped)
        if not tokens or len(tokens) > 12:
            return False
        common_words = {"and", "or", "of", "in", "on", "to", "for", "the", "a", "an", "with", "by", "from"}
        meaningful = [tok for tok in tokens if tok.lower() not in common_words]
        if not meaningful:
            return False
        return all(tok[0].isupper() or tok.isupper() or tok.isdigit() for tok in meaningful)

    for idx, line in enumerate(lines):
        stripped = line.strip()
        if not stripped:
            normalized.append("")
            continue

        prev_blank = idx == 0 or not lines[idx - 1].strip()
        next_blank = idx == len(lines) - 1 or not lines[idx + 1].strip()
        if prev_blank and next_blank and is_probable_heading(stripped):
            normalized.append(f"### {stripped}")
        else:
            normalized.append(stripped)

    text = "\n".join(normalized)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _build_xml_document_text(xml_path: Path) -> str:
    article = inspect_xml_article(xml_path)
    if article.get("xml_parse_error"):
        # 极端情况下退回原始文本，至少不阻塞整个批处理。
        return str(article.get("body_text", "")).strip()

    title = str(article.get("title", "")).strip()
    abstract = str(article.get("abstract", "")).strip()
    body_text = str(article.get("body_text", "")).strip()

    parts: List[str] = []
    if title:
        parts.append(f"# {title}")
    parts.append(
        "> Source note: This document comes from PubMed OA XML. "
        "The `body_text` field may be partial or incomplete. "
        "Use title and abstract as global context, and only extract entities/evidence directly supported by the text."
    )
    if abstract:
        parts.append(f"## Abstract\n{abstract}")
    if body_text:
        parts.append(f"## Body\n{body_text}")

    return "\n\n".join(part.strip() for part in parts if part and part.strip()).strip()


def inspect_markdown_article(md_path: Path) -> Dict[str, Any]:
    """
    读取 MinerU / Markdown 文本，并仅保留 title / abstract / body 三部分。
    """
    raw = md_path.read_text(encoding="utf-8", errors="ignore")
    cleaned = strip_irrelevant_sections(truncate_references_section(raw)).strip()

    lines = cleaned.splitlines()

    title_candidates: List[Tuple[int, str]] = []
    for idx, line in enumerate(lines[:20]):
        stripped = line.strip()
        if not stripped.startswith("#"):
            continue
        candidate = re.sub(r"^#{1,6}\s*", "", stripped).strip()
        if len(candidate) < 15:
            continue
        if len(re.findall(r"[A-Za-z]", candidate)) < 8:
            continue
        title_candidates.append((idx, candidate))

    abstract = ""

    if title_candidates:
        title_idx, title = max(title_candidates, key=lambda x: len(x[1]))
        body = "\n".join(lines[title_idx + 1 :]).strip()
    else:
        title, abstract = extract_title_abstract_context(cleaned)
        body = cleaned
        if title:
            lines = body.splitlines()
            if lines:
                first = lines[0].strip()
                normalized_title = title.strip()
                if first == f"# {normalized_title}" or first == normalized_title:
                    body = "\n".join(lines[1:]).strip()

    if abstract:
        body = re.sub(
            r"(?ims)^#{1,6}\s*abstract\s*$\n.*?(?=^#{1,6}\s+|\Z)",
            "",
            body,
            count=1,
        ).strip()
    else:
        # 兼容早期 MinerU/文摘风格：首段直接以 Summary./Abstract. 开头
        first_para_match = re.search(
            r"(?is)(?:^|\n\s*\n)\s*(summary|abstract)\.\s*(.+?)(?=\n\s*\n|\Z)",
            body,
        )
        if first_para_match:
            abstract = f"{first_para_match.group(1).capitalize()}. {first_para_match.group(2).strip()}"
            body = body[first_para_match.end() :].strip()

    body = body.strip()
    return {
        "title": title.strip(),
        "abstract": abstract.strip(),
        "body_text": body,
        "body_text_length": len(body),
    }


def _build_markdown_document_text(md_path: Path) -> str:
    article = inspect_markdown_article(md_path)
    title = str(article.get("title", "")).strip()
    abstract = str(article.get("abstract", "")).strip()
    body_text = str(article.get("body_text", "")).strip()

    parts: List[str] = []
    if title:
        parts.append(f"# {title}")
    if abstract:
        parts.append(f"## Abstract\n{abstract}")
    if body_text:
        parts.append(f"## Body\n{body_text}")
    return "\n\n".join(part.strip() for part in parts if part and part.strip()).strip()


def read_text(md_path: Path, max_chars: int) -> str:
    if md_path.suffix.lower() == ".xml":
        text = _build_xml_document_text(md_path)
    else:
        text = _build_markdown_document_text(md_path)
    text = truncate_references_section(text).strip()
    return _truncate_text(text, max_chars)


# ─────────────────── 无关章节过滤 ───────────────────

# 需要跳过的章节标题关键词（大小写不敏感）
# 匹配方式：标题文本 strip 后如果以这些关键词开头/等于，则整段丢弃
SKIP_SECTION_KEYWORDS = [
    "reference",
    "references",
    "bibliography",
    "acknowledgment",
    "acknowledgments",
    "acknowledgement",
    "acknowledgements",
    "funding",
    "competing interests",
    "conflict of interest",
    "conflicts of interest",
    "author contributions",
    "data availability",
    "supplementary",
    "supporting information",
    "you may also like",
]

_SKIP_RE = re.compile(
    r"^(?:" + "|".join(re.escape(kw) for kw in SKIP_SECTION_KEYWORDS) + r")\b",
    re.IGNORECASE,
)


def strip_irrelevant_sections(text: str) -> str:
    """
    按 Markdown 标题（# ~ ####）定位并删除 References / Acknowledgments 等无关章节。

    算法：
    1. 逐行扫描，遇到标题行（^#{1,4} ）时判断标题文本是否命中 SKIP 列表。
    2. 若命中，跳过该标题及其下所有内容，直到遇到同级或更高级标题为止。
    3. 未命中的行原样保留。
    """
    lines = text.split("\n")
    result: List[str] = []
    skip_level: Optional[int] = None  # 当前正在跳过的标题级别（1~4）

    for line in lines:
        heading_match = re.match(r"^(#{1,4})\s+(.*)", line)
        if heading_match:
            level = len(heading_match.group(1))
            title_text = heading_match.group(2).strip().rstrip("#").strip()

            if skip_level is not None:
                # 正在跳过：遇到同级或更高级标题 → 结束跳过
                if level <= skip_level:
                    skip_level = None
                else:
                    continue  # 子标题，继续跳过

            # 判断当前标题是否需要跳过
            if skip_level is None and _SKIP_RE.match(title_text):
                skip_level = level
                continue

        elif skip_level is not None:
            continue  # 正在跳过的正文行

        result.append(line)

    return "\n".join(result)


# ─────────────────── Markdown 智能分块器 ───────────────────

def split_markdown_smart(
    text: str,
    chunk_size: int = 15000,
    chunk_overlap: int = 1000,
) -> List[str]:
    """
    智能 Markdown 分块器（三阶段）：

    阶段 0 – 过滤无关章节：
        去除 References、Acknowledgments 等对实体提取无价值的尾部章节，
        节省 token 并避免干扰模型输出。

    第一阶段 – 语义切分：
        使用 MarkdownHeaderTextSplitter 按标题层级（# ~ ####）切分，
        每个分块对应一个逻辑章节，保留标题上下文。

    第二阶段 – 大小控制：
        对超过 chunk_size 的块使用 RecursiveCharacterTextSplitter 做二次切分，
        确保每块不超过指定字符数（近似控制 token 数）。

    Token 近似关系（供参考）：
        - 中文：~1.5–2 字符/token
        - 英文：~3–4 字符/token
        - chunk_size=15000 字符可利用新模型的大上下文窗口，减少事件被切断

    如果 langchain-text-splitters 不可用，回退到内建标题切分 + 字符分块。
    """
    if not text or not text.strip():
        return [text] if text else []

    # ── 阶段 0：物理截断 References，再去除 Acknowledgments 等无关章节 ──
    text = strip_irrelevant_sections(truncate_references_section(text))
    if not text.strip():
        return []

    try:
        from langchain_text_splitters import (
            MarkdownHeaderTextSplitter,
            RecursiveCharacterTextSplitter,
        )
    except ImportError:
        print("[WARN] langchain-text-splitters 不可用，回退到内建标题切分 + 字符分块。")
        print("       安装: pip install langchain-text-splitters")
        header_texts = _split_by_markdown_headings(text)
        if not header_texts:
            return _fallback_chunk(text, chunk_size, chunk_overlap)

        final_chunks: List[str] = []
        for block in header_texts:
            if len(block) > chunk_size:
                final_chunks.extend(_fallback_chunk(block, chunk_size, chunk_overlap))
            else:
                final_chunks.append(block)
        return [c.strip() for c in final_chunks if c.strip()]

    # ── 第一阶段：按 Markdown 标题做语义切分 ──
    headers_to_split_on = [
        ("#", "h1"),
        ("##", "h2"),
        ("###", "h3"),
        ("####", "h4"),
    ]
    md_splitter = MarkdownHeaderTextSplitter(
        headers_to_split_on=headers_to_split_on,
        strip_headers=False,
    )

    try:
        header_docs = md_splitter.split_text(text)
    except Exception:
        header_docs = None

    if not header_docs:
        header_texts = _split_by_markdown_headings(text) or [text]
    else:
        header_texts = []
        for doc in header_docs:
            content = doc.page_content
            breadcrumb_parts = []
            for lvl in ["h1", "h2", "h3", "h4"]:
                if lvl in doc.metadata:
                    breadcrumb_parts.append(doc.metadata[lvl])
            if breadcrumb_parts and not content.lstrip().startswith("#"):
                breadcrumb = " > ".join(breadcrumb_parts)
                content = f"[章节: {breadcrumb}]\n\n{content}"
            header_texts.append(content)

    # ── 第二阶段：对过长块做二次切分（控制 token 数量） ──
    char_splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        separators=["\n\n", "\n", "。", "；", ". ", "; ", " ", ""],
        length_function=len,
    )

    final_chunks: List[str] = []
    for block in header_texts:
        if len(block) > chunk_size:
            sub_chunks = char_splitter.split_text(block)
            final_chunks.extend(sub_chunks)
        else:
            final_chunks.append(block)

    final_chunks = [c.strip() for c in final_chunks if c.strip()]
    return final_chunks if final_chunks else [text]


def _fallback_chunk(text: str, chunk_size: int, chunk_overlap: int) -> List[str]:
    """简单的回退字符分块（不依赖 langchain_text_splitters）。"""
    if chunk_size <= 0:
        return [text]
    chunks: List[str] = []
    start = 0
    n = len(text)
    while start < n:
        end = min(n, start + chunk_size)
        chunks.append(text[start:end])
        if end == n:
            break
        start = max(0, end - chunk_overlap)
    return [c for c in chunks if c.strip()]


def _split_by_markdown_headings(text: str) -> List[str]:
    """
    轻量级标题切分器。

    不依赖 langchain-text-splitters，适合处理本脚本为 XML 构造出的伪 Markdown 文本。
    """
    lines = text.split("\n")
    blocks: List[str] = []
    current: List[str] = []

    for line in lines:
        if re.match(r"^#{1,4}\s+", line) and current:
            blocks.append("\n".join(current).strip())
            current = [line]
        else:
            current.append(line)

    if current:
        blocks.append("\n".join(current).strip())

    return [block for block in blocks if block.strip()]


_ASYMPTOMATIC_MARKERS = {
    "asymptomatic",
    "no symptoms",
    "no symptom",
    "no clinical signs",
    "no clinical sign",
    "without symptoms",
    "without clinical signs",
    "not symptomatic",
}


def split_semantic_items(value: str) -> List[str]:
    """将模型返回的多值字符串切分为若干语义项。"""
    normalized = str(value or "").replace("||", ";").replace("\n", ";")
    parts = [p.strip(" ;,") for p in re.split(r"\s*;\s*", normalized) if p.strip(" ;,")]
    return parts or ([str(value).strip()] if str(value).strip() else [])


def is_asymptomatic_value(value: str) -> bool:
    normalized = re.sub(r"\s+", " ", str(value or "").strip().lower())
    return normalized in _ASYMPTOMATIC_MARKERS


def normalize_for_dedup(value: str) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip())


def merge_symptom_values(collected: List[str]) -> str:
    symptom_items: List[str] = []
    asymptomatic_items: List[str] = []
    seen: Set[str] = set()

    for raw in collected:
        for item in split_semantic_items(raw):
            if not item or item.lower() == "not reported":
                continue
            dedup_key = normalize_for_dedup(item).lower()
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            if is_asymptomatic_value(item):
                asymptomatic_items.append(item)
            else:
                symptom_items.append(item)

    if symptom_items:
        return "; ".join(symptom_items)
    if asymptomatic_items:
        return asymptomatic_items[0]
    return "Not Reported"


PLACEHOLDER_VALUES = {"not reported", "n/a", "none", "unknown", ""}


def prune_placeholder_fields(value: Any) -> Any:
    """
    递归删除占位符字段，允许 JSON 键缺失；同时把数字/布尔值转为字符串，避免数据库类型解析错误。
    """
    if isinstance(value, dict):
        cleaned: Dict[str, Any] = {}
        for key, item in value.items():
            pruned = prune_placeholder_fields(item)
            if pruned is None:
                continue
            cleaned[key] = pruned
        return cleaned

    if isinstance(value, list):
        cleaned_items = []
        for item in value:
            pruned = prune_placeholder_fields(item)
            if pruned is None:
                continue
            if isinstance(pruned, dict) and not pruned:
                continue
            cleaned_items.append(pruned)
        return cleaned_items

    if isinstance(value, str):
        if value.strip().lower() in PLACEHOLDER_VALUES:
            return None
        return value

    if isinstance(value, (int, float, bool)):
        return str(value)

    return value


def extract_title_abstract_context(text: str) -> Tuple[str, str]:
    """从全文抽取标题和摘要，作为每个分块共享的全局上下文。"""
    clean_text = text.strip()

    title = ""
    for line in clean_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            title = re.sub(r"^#{1,6}\s*", "", stripped).strip().rstrip("#").strip()
            break
        title = stripped
        break

    abstract = ""
    abstract_match = re.search(
        r"(?ims)^#{1,6}\s*abstract\s*$\n(.*?)(?=^#{1,6}\s+|\Z)",
        clean_text,
    )
    if abstract_match:
        abstract = abstract_match.group(1).strip()

    return title, abstract


def build_global_context(text: str, max_abstract_chars: int = 3000) -> str:
    title, abstract = extract_title_abstract_context(text)
    sections: List[str] = []
    if title:
        sections.append(f"Title: {title}")
    if abstract:
        trimmed_abstract = abstract[:max_abstract_chars].strip()
        if len(abstract) > max_abstract_chars:
            trimmed_abstract += "\n[...ABSTRACT TRUNCATED...]"
        sections.append(f"Abstract:\n{trimmed_abstract}")
    return "\n\n".join(sections).strip()


# ─────────────────── 分块结果合并 ───────────────────

def extract_events(chunk_result: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    极简事件提取：只透传 LLM 返回的 events 数组中的 dict 项。
    不补齐字段，不注入 Not Reported，不构造 fallback 事件。
    """
    raw_events = chunk_result.get("events")
    if not isinstance(raw_events, list):
        return []
    return [item for item in raw_events if isinstance(item, dict)]


def event_identity(event: Dict[str, Any]) -> Tuple[str, str, str]:
    """使用 病毒 + 宿主 + 地点 作为事件唯一身份证。"""
    return (
        normalize_for_dedup(str(event.get("virus", "")).strip()).lower(),
        normalize_for_dedup(str(event.get("host", "")).strip()).lower(),
        normalize_for_dedup(str(event.get("location", "")).strip()).lower(),
    )


def merge_event_records(base: Dict[str, Any], incoming: Dict[str, Any]) -> Dict[str, Any]:
    """
    合并同身份证事件：
    - evidence: 去重后用 ` || ` 拼接
    - 其他字段: 若 base 缺失则补 incoming；若双方都有且不同，则用 `; ` 拼接去重
    """
    merged = dict(base)
    all_keys = set(base.keys()) | set(incoming.keys())

    for key in sorted(all_keys):
        base_val = merged.get(key)
        incoming_val = incoming.get(key)

        base_text = str(base_val).strip() if base_val is not None else ""
        incoming_text = str(incoming_val).strip() if incoming_val is not None else ""

        if key == "evidence":
            parts: List[str] = []
            seen: Set[str] = set()
            for raw in [base_text, incoming_text]:
                if not raw:
                    continue
                for part in [p.strip() for p in raw.split("||") if p.strip()]:
                    dedup_key = normalize_for_dedup(part).lower()
                    if dedup_key not in seen:
                        seen.add(dedup_key)
                        parts.append(part)
            if parts:
                merged[key] = " || ".join(parts)
            continue

        if not base_text and incoming_text:
            merged[key] = incoming_val
            continue
        if base_text and incoming_text and normalize_for_dedup(base_text).lower() != normalize_for_dedup(incoming_text).lower():
            parts = []
            seen: Set[str] = set()
            for value in [base_text, incoming_text]:
                dedup_key = normalize_for_dedup(value).lower()
                if dedup_key not in seen:
                    seen.add(dedup_key)
                    parts.append(value)
            merged[key] = "; ".join(parts)

    return merged


def merge_events_by_identity(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    merged_by_id: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    ordered_ids: List[Tuple[str, str, str]] = []

    for event in events:
        identity = event_identity(event)
        if identity not in merged_by_id:
            merged_by_id[identity] = dict(event)
            ordered_ids.append(identity)
        else:
            merged_by_id[identity] = merge_event_records(merged_by_id[identity], event)

    return [merged_by_id[identity] for identity in ordered_ids]


def merge_chunk_results(chunk_results: List[Dict]) -> Dict:
    """
    合并多个分块的 LLM 抽取结果为一个统一 JSON。

    策略：
    - 对每个目标字段，收集所有非 "Not Reported" 的值
    - 去重后用分号合并（保持首次出现顺序）
    - evidence 字段拼接全部引文（用 " || " 分隔），保留完整上下文不去重
    - 自动处理值为字符串或列表的情况
    """
    if not chunk_results:
        return {}
    if len(chunk_results) == 1:
        single = dict(chunk_results[0])
        single["events"] = merge_events_by_identity(extract_events(single))
        return prune_placeholder_fields(single)

    # evidence 使用拼接策略（保留完整引文上下文），其余字段去重合并
    DEDUP_FIELDS = [
        "virus",
        "pathogenic_protein",
        "host_protein",
        "host",
        "associate_disease",
        "symptoms",
        "location",
        "year",
        "spillover_route",
        "treatment_and_vaccine",
        "methods",
    ]
    CONCAT_FIELDS = ["evidence"]
    ALL_TARGET_FIELDS = DEDUP_FIELDS + CONCAT_FIELDS + ["events"]
    merged: Dict[str, Any] = {}

    def _collect_values(chunk_results: List[Dict], field: str) -> List[str]:
        collected: List[str] = []
        for r in chunk_results:
            val = r.get(field)
            if val is None:
                continue
            if isinstance(val, list):
                for item in val:
                    s = str(item).strip()
                    if s and s.lower() != "not reported":
                        collected.append(s)
            else:
                s = str(val).strip()
                if s and s.lower() != "not reported":
                    collected.append(s)
        return collected

    for field in DEDUP_FIELDS:
        collected = _collect_values(chunk_results, field)
        if field == "symptoms":
            symptom_value = merge_symptom_values(collected)
            if symptom_value.lower() != "not reported":
                merged[field] = symptom_value
        elif collected:
            seen: Set[str] = set()
            unique: List[str] = []
            for v in collected:
                dedup_key = normalize_for_dedup(v).lower()
                if dedup_key not in seen:
                    seen.add(dedup_key)
                    unique.append(v)
            merged[field] = "; ".join(unique) if len(unique) > 1 else unique[0]

    # evidence：拼接全部引文（用 " || " 分隔），保留完整上下文不去重
    for field in CONCAT_FIELDS:
        collected = _collect_values(chunk_results, field)
        if collected:
            merged[field] = " || ".join(collected)

    merged_events: List[Dict[str, Any]] = []
    for chunk_result in chunk_results:
        for event in extract_events(chunk_result):
            merged_events.append(event)
    merged["events"] = merge_events_by_identity(merged_events)

    # 保留可能存在的其他自定义字段
    all_keys: Set[str] = set()
    for r in chunk_results:
        all_keys.update(r.keys())
    extra_keys = all_keys - set(ALL_TARGET_FIELDS)
    for k in sorted(extra_keys):
        vals: List[str] = []
        for r in chunk_results:
            v = r.get(k)
            if v is not None:
                s = str(v).strip()
                if s and s.lower() != "not reported":
                    vals.append(s)
        if vals:
            seen_extra: Set[str] = set()
            unique_extra: List[str] = []
            for v in vals:
                if v not in seen_extra:
                    seen_extra.add(v)
                    unique_extra.append(v)
            merged[k] = "; ".join(unique_extra) if len(unique_extra) > 1 else unique_extra[0]

    return prune_placeholder_fields(merged)


# ─────────────────── LLM 调用 ───────────────────

def build_llm(
    model: str,
    base_url: str,
    api_key: str,
    temperature: float,
    request_timeout: Optional[float] = None,
    max_retries: Optional[int] = None,
    max_tokens: Optional[int] = None,
):
    from langchain_openai import ChatOpenAI  # type: ignore

    base_kwargs = dict(
        model=model,
        base_url=base_url,
        api_key=api_key,
        temperature=temperature,
    )

    variants: List[Dict] = []
    if max_tokens is not None:
        variants.append({**base_kwargs, "max_tokens": int(max_tokens)})
        variants.append({**base_kwargs, "model_kwargs": {"max_tokens": int(max_tokens)}})
    if request_timeout is not None and max_retries is not None:
        variants.append({**base_kwargs, "timeout": request_timeout, "max_retries": max_retries})
        variants.append({**base_kwargs, "request_timeout": request_timeout, "max_retries": max_retries})
    elif request_timeout is not None:
        variants.append({**base_kwargs, "timeout": request_timeout})
        variants.append({**base_kwargs, "request_timeout": request_timeout})
    elif max_retries is not None:
        variants.append({**base_kwargs, "max_retries": max_retries})

    last_err: Optional[Exception] = None
    for kw in variants + [base_kwargs]:
        try:
            return ChatOpenAI(**kw)
        except TypeError as e:
            last_err = e
            continue

    raise RuntimeError(f"初始化 LLM 失败（请检查 langchain-openai 版本/参数兼容性）: {last_err}")


def extract_first_json_object(text: str) -> str:
    """从模型输出中提取第一个 JSON 对象字符串。"""
    s = (text or "").strip()

    if s.startswith("```"):
        s = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", s)
        s = re.sub(r"\s*```$", "", s)
        s = s.strip()

    if s.startswith("{") and s.endswith("}"):
        return s

    left = s.find("{")
    right = s.rfind("}")
    if left != -1 and right != -1 and right > left:
        return s[left : right + 1].strip()

    return s


def fix_json_backslashes(s: str) -> str:
    """
    修复 JSON 字符串中的反斜杠转义，重点兼容 MinerU / LaTeX 片段。

    旧版正则只能修复 `\\alpha`、`\\mathsf` 这类明显非法的 `\\X`。
    但对 `\\textdegree`、`\\times`、`\\nu` 这类以 `t/n/u/...` 开头的 LaTeX 命令会漏掉，
    因为 `\\t`、`\\n`、`\\u` 在 JSON 里表面上是“合法转义前缀”。

    这里改为只在 JSON 字符串内部逐字符扫描：
    - 保留真正合法的 JSON 转义：`\\\"` `\\\\` `\\/` `\\b` `\\f` `\\n` `\\r` `\\t` `\\uXXXX`
    - 遇到疑似 LaTeX/排版命令（如 `\\textdegree`、`\\times`、`\\nu`）时，补成 `\\\\...`
    - 遇到非法或残缺转义时，也补成字面量反斜杠
    """
    if not s:
        return s

    out: List[str] = []
    i = 0
    in_string = False

    while i < len(s):
        ch = s[i]

        if not in_string:
            out.append(ch)
            if ch == '"':
                in_string = True
            i += 1
            continue

        # 进入 JSON 字符串内部
        if ch == '"':
            out.append(ch)
            in_string = False
            i += 1
            continue

        if ch != "\\":
            out.append(ch)
            i += 1
            continue

        # 字符串里的反斜杠
        if i + 1 >= len(s):
            out.append("\\\\")
            i += 1
            continue

        nxt = s[i + 1]

        # 永远保留的 JSON 基础转义
        if nxt in {'"', "\\", "/"}:
            out.append("\\")
            out.append(nxt)
            i += 2
            continue

        # \uXXXX 只有在后面真的是4位十六进制时才视为合法 unicode 转义
        if nxt == "u":
            hex_part = s[i + 2 : i + 6]
            if len(hex_part) == 4 and re.fullmatch(r"[0-9a-fA-F]{4}", hex_part):
                out.append("\\u")
                out.append(hex_part)
                i += 6
            else:
                out.append("\\\\")
                i += 1
            continue

        # \t \n \r \b \f 如果后面还跟着字母，通常是 LaTeX 命令而非真实 JSON 控制字符
        if nxt in {"b", "f", "n", "r", "t"}:
            if i + 2 < len(s) and s[i + 2].isalpha():
                out.append("\\\\")
                i += 1
            else:
                out.append("\\")
                out.append(nxt)
                i += 2
            continue

        # 其他一律视为非法转义，补成字面量反斜杠
        out.append("\\\\")
        i += 1

    return "".join(out)


def call_llm_json(llm, prompt: str, text: str, max_retries: int = 2) -> Dict:
    """调用 LLM 并解析 JSON 响应，带简单重试。"""
    global API_CALL_COUNT, API_CALL_TOTAL_SEC
    last_err: Optional[Exception] = None
    for attempt in range(max_retries + 1):
        try:
            msg = f"{prompt}\n\n=== 输入文本开始 ===\n{text}\n=== 输入文本结束 ==="
            api_t0 = time.perf_counter()
            resp = llm.invoke(msg)
            api_elapsed = time.perf_counter() - api_t0
            with API_TIMING_LOCK:
                API_CALL_COUNT += 1
                API_CALL_TOTAL_SEC += api_elapsed
                avg_sec = API_CALL_TOTAL_SEC / API_CALL_COUNT
                print(
                    f"[API_TIMING] request_sec={api_elapsed:.2f}s avg_sec={avg_sec:.2f}s "
                    f"n={API_CALL_COUNT} attempt={attempt + 1}",
                    flush=True,
                )
            content = getattr(resp, "content", None) or str(resp)
            content = extract_first_json_object(content)
            content = fix_json_backslashes(content)
            return json.loads(content)
        except Exception as e:
            if "content" in locals():
                preview = str(content).replace("\n", "\\n")[:400]
                last_err = RuntimeError(f"{e}; content_preview={preview}")
            else:
                last_err = e
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"LLM 调用失败: {last_err}")


# ─────────────────── 单篇处理 ───────────────────

def build_cached_chunk_prompt(prompt: str) -> str:
    return (
        prompt
        + "\n\n补充约束："
        + "\n- 请结合标题和摘要理解当前文本，但若与当前片段直接证据冲突，以当前片段为准。"
        + "\n- 每次仅输出一个严格 JSON 对象。"
        + "\n- 不要把分块编号、切片顺序等元信息写入任何实体字段。"
        + "\n- `events` 中每条事件都应尽量围绕 virus, host, location, year 组织。"
        + "\n- 只有在论文明确说明宿主无症状时，才能填写 Asymptomatic。"
        + "\n- 若某字段在文本中未提及，请直接省略该键，不要填写 Not Reported 或任何占位符。"
        + "\n- 所有输出值必须是字符串；尤其 year 必须写成 \"2004\"，不能写成 2004。"
        + "\n- 非英文文本中的实体必须规范化为英文或拉丁学名；只有 evidence 保留原文语言。"
        + "\n- 排除 BHK-21、Vero、HEK293、MDCK、C6/36 等细胞株或体外感染实验；只保留真实生物个体跨物种感染事件。"
        + "\n- 严禁从参考文献列表、论文标题列表或 citation 条目中抽取事件。"
    )


def build_chunk_payload(global_context: str, chunk: str) -> str:
    payload_parts: List[str] = []
    if global_context:
        payload_parts.append(
            "=== Global Context ===\n"
            f"{global_context}"
        )
    payload_parts.append(
        "=== Current Chunk ===\n"
        f"{chunk}"
    )
    return "\n\n".join(payload_parts)

@dataclass
class Job:
    md_path: Path
    doc_id: str


def process_one(
    job: Job,
    root: Path,
    llm,
    prompt: str,
    max_chars: int,
    chunk_size: int,
    chunk_overlap: int,
    min_xml_body_chars: int,
) -> Dict:
    """
    处理单个输入文件（.xml / .md）：
    1. 读取文本 → 2. 智能分块 → 3. 逐块调用 LLM → 4. 合并结果
    """
    t0 = time.perf_counter()

    xml_meta: Dict[str, Any] = {}
    if job.md_path.suffix.lower() == ".xml":
        xml_meta = inspect_xml_article(job.md_path)
        body_text_length = int(xml_meta.get("body_text_length", 0) or 0)
        if min_xml_body_chars > 0 and body_text_length < min_xml_body_chars:
            elapsed = time.perf_counter() - t0
            result_obj: Dict[str, Any] = {
                "doc_id": job.doc_id,
                "md_path": str(job.md_path),
                "input_format": "xml",
                "source_root": str(root),
                "status": "skipped_short_body",
                "skip_reason": f"body_text shorter than {min_xml_body_chars} chars",
                "body_text_length": body_text_length,
                "title": str(xml_meta.get("title", "")).strip(),
                "abstract_length": len(str(xml_meta.get("abstract", "")).strip()),
                "elapsed_sec": round(elapsed, 3),
                "num_chunks": 0,
                "llm": None,
            }
            return result_obj

    text = read_text(job.md_path, max_chars=max_chars)
    global_context = build_global_context(text)

    # ── 分块 ──
    if chunk_size > 0:
        chunks = split_markdown_smart(text, chunk_size=chunk_size, chunk_overlap=chunk_overlap)
    else:
        chunks = [text]

    # ── 逐块调用 LLM ──
    chunk_results: List[Dict] = []
    chunk_errors: List[str] = []
    cached_chunk_prompt = build_cached_chunk_prompt(prompt)

    for idx, chunk in enumerate(chunks):
        try:
            payload = build_chunk_payload(global_context, chunk)
            result = call_llm_json(llm, prompt=cached_chunk_prompt, text=payload)
            if not isinstance(result, dict):
                raise RuntimeError("LLM did not return a JSON object")
            if "events" in result and not isinstance(result.get("events"), list):
                result["events"] = []
            result = prune_placeholder_fields(result)
            chunk_results.append(result)
        except Exception as e:
            chunk_errors.append(f"chunk_{idx}/{len(chunks)}: {str(e)}")

    # ── 合并结果 ──
    if chunk_results:
        merged_data = merge_chunk_results(chunk_results)
    else:
        merged_data = {"error": "所有分块 LLM 调用均失败", "details": chunk_errors}

    elapsed = time.perf_counter() - t0

    result_obj: Dict[str, Any] = {
        "doc_id": job.doc_id,
        "md_path": str(job.md_path),
        "input_format": job.md_path.suffix.lower().lstrip(".") or "unknown",
        "source_root": str(root),
        "status": "processed",
        "elapsed_sec": round(elapsed, 3),
        "num_chunks": len(chunks),
        "llm": merged_data,
    }
    if xml_meta:
        result_obj["body_text_length"] = int(xml_meta.get("body_text_length", 0) or 0)
    if chunk_errors:
        result_obj["chunk_errors"] = chunk_errors

    return result_obj


# ─────────────────── 主函数 ───────────────────

def main():
    ap = argparse.ArgumentParser(description="LangChain + DeepSeek 批处理（支持 PubMed OA XML / Markdown 智能分块）")
    ap.add_argument("-i", "--input-dir", required=True, help="输入目录（可包含 PubMed OA XML 或 MinerU Markdown）")
    ap.add_argument("-o", "--output", required=True, help="输出 jsonl 文件路径（逐行一个结果）")
    ap.add_argument("--short-body-output", default="", help="XML 正文过短样本的单独输出文件；默认自动生成 *.short_body.jsonl")
    ap.add_argument("--env-file", default="", help="可选：从 .env 文件加载环境变量（例如 DEEPSEEK_API_KEY）")
    ap.add_argument(
        "--pattern",
        default="**/*.xml,**/*.md",
        help="匹配输入文件的 glob。支持逗号分隔多个模式，默认同时读取 **/*.xml 和 **/*.md",
    )
    ap.add_argument("--max-files", type=int, default=0, help="最多随机抽样处理多少个文件（0 表示不限制）")
    ap.add_argument("--random-seed", type=int, default=0, help="max-files 随机抽样种子（0 表示使用系统随机；默认 0）")
    ap.add_argument("--skip-existing", action="store_true", help="跳过 output 中已有 doc_id 的文件")
    ap.add_argument(
        "--extra-skip-files",
        default="",
        help="逗号分隔的额外 JSONL 文件路径，其 doc_id 同样纳入跳过范围（用于多批次断点续跑）",
    )
    ap.add_argument("--workers", type=int, default=4, help="并发线程数（默认: 4）")
    ap.add_argument("--model", default="deepseek-v4-flash", help="DeepSeek 模型名（默认: deepseek-v4-flash）")
    ap.add_argument("--base-url", default="https://api.deepseek.com", help="DeepSeek OpenAI 兼容 base_url")
    ap.add_argument("--temperature", type=float, default=0.1, help="采样温度（默认: 0.1，越低越稳定）")
    ap.add_argument("--max-retries", type=int, default=1, help="LLM 调用失败重试次数（默认: 1）")
    ap.add_argument("--max-tokens", type=int, default=4096, help="单次 LLM 最大输出 token 数，避免 JSON 被截断")
    ap.add_argument("--request-timeout", type=float, default=180.0, help="单次请求超时秒数（默认: 180）")
    ap.add_argument("--prompt-file", default="", help="自定义 prompt 文件路径（覆盖默认 prompt）")
    ap.add_argument("--max-chars", type=int, default=0, help="单篇最大字符数（0 表示不截断；默认 0，依赖分块机制控制长度）")
    ap.add_argument(
        "--chunk-size", type=int, default=15000,
        help="分块最大字符数（默认 15000，利用新模型大上下文窗口）。"
             "优先按结构化标题切分（XML 会先转换为伪 Markdown），超长块再做二次字符切分。0 表示不分块/整篇送入 LLM"
    )
    ap.add_argument("--chunk-overlap", type=int, default=1000, help="分块重叠字符数（默认 1000，仅对二次切分生效）")
    ap.add_argument("--min-xml-body-chars", type=int, default=200, help="XML 的 body_text 少于该字符数时跳过抽取，并单独输出（默认: 200）")

    args = ap.parse_args()

    root = Path(args.input_dir)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    short_body_out = Path(args.short_body_output) if args.short_body_output else out.with_name(f"{out.stem}.short_body.jsonl")
    short_body_out.parent.mkdir(parents=True, exist_ok=True)

    # 可选：从 .env 加载密钥
    env_file = (args.env_file or "").strip()
    if env_file:
        try:
            from dotenv import load_dotenv  # type: ignore

            load_dotenv(env_file)
        except Exception:
            pass

    api_key = os.getenv("DEEPSEEK_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("缺少环境变量 DEEPSEEK_API_KEY（用于调用 DeepSeek API）")

    prompt = DEFAULT_PROMPT
    if args.prompt_file:
        prompt = Path(args.prompt_file).read_text(encoding="utf-8")

    input_files = iter_input_files(root, args.pattern)
    if args.max_files and args.max_files > 0:
        if args.random_seed:
            random.seed(int(args.random_seed))
        sample_size = min(int(args.max_files), len(input_files))
        input_files = random.sample(input_files, sample_size)

    existing_ids: Set[str] = set()
    if args.skip_existing:
        extra_paths = [Path(p.strip()) for p in args.extra_skip_files.split(",") if p.strip()]
        existing_ids = load_existing_doc_ids(out, *extra_paths)
        if extra_paths:
            print(f"[INFO] --extra-skip-files: 扫描 {len(extra_paths)} 个额外文件，共跳过 {len(existing_ids)} 个 doc_id")

    jobs: List[Job] = []
    for p in input_files:
        doc_id = make_doc_id(p, root)
        if doc_id in existing_ids:
            continue
        jobs.append(Job(md_path=p, doc_id=doc_id))

    print(f"[INFO] 找到输入文件: {len(input_files)}; 待处理: {len(jobs)}; 输出: {out}")
    print(f"[INFO] 分块策略: chunk_size={args.chunk_size}, chunk_overlap={args.chunk_overlap}")
    print(f"[INFO] LLM 输出限制: max_tokens={args.max_tokens}")
    print(f"[INFO] XML 短正文阈值: min_xml_body_chars={args.min_xml_body_chars}; 短正文输出: {short_body_out}")

    temperature = max(0.0, min(2.0, float(args.temperature)))

    llm = build_llm(
        model=args.model,
        base_url=args.base_url,
        api_key=api_key,
        temperature=temperature,
        request_timeout=float(args.request_timeout),
        max_retries=int(args.max_retries),
        max_tokens=int(args.max_tokens) if args.max_tokens > 0 else None,
    )

    t0 = time.perf_counter()
    done = 0
    failed = 0
    skipped_short_body = 0
    total_chunks = 0

    with open(out, "a", encoding="utf-8") as f, open(short_body_out, "a", encoding="utf-8") as short_f:
        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
            futs = [
                ex.submit(
                    process_one,
                    job,
                    root,
                    llm,
                    prompt,
                    args.max_chars,
                    args.chunk_size,
                    args.chunk_overlap,
                    args.min_xml_body_chars,
                )
                for job in jobs
            ]
            for fut in as_completed(futs):
                try:
                    obj = fut.result()
                    if obj.get("status") == "skipped_short_body":
                        short_f.write(json.dumps(obj, ensure_ascii=False) + "\n")
                        short_f.flush()
                        skipped_short_body += 1
                    else:
                        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
                        f.flush()
                        done += 1
                        total_chunks += obj.get("num_chunks", 1)
                    if (done + skipped_short_body) % 10 == 0:
                        print(
                            f"  [进度] 已处理 {done + skipped_short_body}/{len(jobs)}, "
                            f"成功抽取 {done}, 短正文跳过 {skipped_short_body}, 累计分块 {total_chunks}"
                        )
                except Exception as e:
                    failed += 1
                    err = {"error": str(e)}
                    f.write(json.dumps(err, ensure_ascii=False) + "\n")
                    f.flush()

    elapsed = time.perf_counter() - t0
    print(
        f"[完成] 成功: {done}, 短正文跳过: {skipped_short_body}, "
        f"失败: {failed}, 总分块数: {total_chunks}, 总耗时: {elapsed:.2f}s"
    )
    if done > 0:
        print(f"       平均每篇: {elapsed / done:.2f}s, 平均每分块: {elapsed / max(1, total_chunks):.2f}s")


if __name__ == "__main__":
    main()
