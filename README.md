# 文献处理流水线

从 PubMed 关键词拿到文献元数据，再下载全文，最后用大模型抽出结构化记录。默认检索式和抽取提示词面向野生动物病毒的监测、检测与感染；换题目时改检索式和 prompt 即可。

四步是串行的，后一步吃前一步的文件：

```text
关键词
  → metadata.csv          request/
  → pdfs/ 或 xml_output/  download/
  → parsed_output/        mineru/          （只有 PDF 需要这一步）
  → llm_results.jsonl     entity_extract/
```

## 环境

- Python 3.10 及以上
- 一个 NCBI 账号邮箱。PubMed 检索必须提供，否则 `pubmed_fetcher` 会直接退出
- 可选：[NCBI API Key](https://www.ncbi.nlm.nih.gov/account/settings/)，把请求上限从每秒 3 次提高到 10 次
- 抽取步骤需要 DeepSeek API key
- PDF 解析需要本机能够运行 `mineru` 命令

密钥只从环境变量或命令行读入，不要写进代码。

```bash
cd pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

```bash
export NCBI_EMAIL="you@example.com"
export NCBI_API_KEY=""          # 可留空
export DEEPSEEK_API_KEY=""      # 只在第 4 步需要
export TDM_API_TOKEN=""         # 只在出版商 TDM 下载时需要
```

## 先跑通一小批

下面的命令都在 `pipeline/` 根目录执行。元数据这一步要进入 `request/`，因为 `pubmed_fetcher` 是这个目录下的包，没有安装到系统里。

### 1. 检索并导出元数据

默认预设 `--preset wildlife_virus` 要求标题或摘要里同时出现三类词：

| 组 | 主题词 |
|---|---|
| 宿主 | wildlife、wild animal、feral animal、sylvatic、bat、rodent、primate、marsupial、carnivore、mustelid、lagomorph、ungulate |
| 病毒 | virus、viral、virome |
| 研究类型 | surveillance、infection、detection、prevalence、pathogen discovery、diversity |

先看命中数，再限制篇数下载：

```bash
cd request
python -m pubmed_fetcher \
  --preset wildlife_virus \
  --date-from 2023 --date-to 2024 \
  --count-only

python -m pubmed_fetcher \
  --preset wildlife_virus \
  --date-from 2023 --date-to 2024 \
  --max-records 20 \
  -o ../metadata.csv
cd ..
```

`metadata.csv` 的列是 `PMID`、`Title`、`Authors`、`Affiliations`、`Journal`、`PubDate`、`DOI`、`Abstract`、`URL`。检索式写在 `request/pubmed_fetcher/queries.py` 的 `WILDLIFE_VIRUS_SEARCH_QUERY`。

### 2. 下载全文

三条途径选一条。输入都是上一步的 CSV。细节和参数见 [download/README.md](download/README.md)。

```bash
cd download

# 开放获取 PDF。邮箱必须用 -e 传入，这个脚本不读环境变量
python pdfdownloader_open_access.py ../metadata.csv -o ../pdfs -l 20 -e "$NCBI_EMAIL"

# 或者：机构有 Wiley / Elsevier TDM 权限时，按 DOI 下载
python pdfdownloader_publisher_tdm.py ../metadata.csv -o ../pdfs -l 20 --mode doi

# 或者：从 PMC 拉全文 XML，同时写出 json/ 和 txt/
python ncbi_xml_fetcher.py ../metadata.csv -o ../xml_output -l 20 -e "$NCBI_EMAIL"
cd ..
```

### 3. 把 PDF 解析成 Markdown

走开放获取或 TDM、得到的是 PDF 时才需要。`ncbi_xml_fetcher.py` 已经写出文本，跳过这一步。

```bash
cd mineru
python mineru_batch_parser.py -p ../pdfs -o ../parsed_output -w 4
cd ..
```

已解析的文件会跳过。要重跑时加 `--no-skip`。

### 4. 抽取结构化记录

默认提示词抽取野生动物病毒的监测、检测与感染记录，不把跨物种溢出当作任务。每条记录围绕 `virus`、`host`、`location`、`year`。`study_context` 用 surveillance、prevalence survey、pathogen discovery、case investigation、virome sequencing 这类研究情境。

输入目录里要有 Markdown（MinerU 的输出），或带顶层 `<title>`、`<abstract>`、`<body_text>` 的 XML。

```bash
cd entity_extract
python langchain_deepseek_postprocess.py \
  -i ../parsed_output \
  -o ../llm_results.jsonl \
  --max-files 5 \
  --skip-existing
cd ..
```

`llm_results.jsonl` 每行一篇文献。模型抽出的字段在 `llm` 里。中断后用同一个输出文件加上 `--skip-existing` 可以接着跑。正文过短的 XML 会写到旁边的 `llm_results.short_body.jsonl`。

## 改关键词

有两种改法。

临时检索，不改文件：

```bash
cd request
python -m pubmed_fetcher \
  --query '(pangolin*[Title/Abstract]) AND (virus[Title/Abstract])' \
  --date-from 2020 --date-to 2026 \
  --max-records 100 \
  -o ../metadata.csv
```

长期使用的检索式，编辑 `request/pubmed_fetcher/queries.py` 里对应的那一组。新词加引号（单词可不加），用 `OR` 连接，并带上 `[Title/Abstract]`。例如往宿主组加穿山甲，往研究类型组加血清学：

```text
pangolin*[Title/Abstract] OR
"serological survey"[Title/Abstract] OR
```

改完后用 `--preset wildlife_virus` 运行。`--query` 不会读取这个文件。

PubMed 一次检索最多返回前 10000 条。命中更多时，用 `--date-from` 和 `--date-to` 按年份切开，分别导出再合并。

## 换一个研究主题

检索和抽取是分开的。

| 要改的行为 | 改哪里 |
|---|---|
| 搜哪些文献 | `--query`，或 `queries.py` 里的预设 |
| 模型抽什么 | `--prompt-file your_prompt.txt` |
| 分块结果如何合并 | `entity_extract/langchain_deepseek_postprocess.py` 里的 `DEDUP_FIELDS` |
| 怎样判断两条事件是同一条 | 同文件的 `event_identity()`，现在用病毒、宿主、地点 |

默认 prompt 抽取的是野生动物病毒的检测与感染记录，字段包括 `virus`、`host`、`location`、`year`、`study_context`、`evidence`，以及 `events` 数组。只换 prompt、不改合并字段时，新字段不会按这些规则合并。

## 各步的输入和输出

| 步骤 | 命令 | 读取 | 写出 |
|---|---|---|---|
| 元数据 | `python -m pubmed_fetcher` | 检索式 | CSV |
| 开放获取 | `pdfdownloader_open_access.py` | CSV 的 `URL`，最好还有 `PMID`、`DOI` | `pdfs/` |
| 出版商 TDM | `pdfdownloader_publisher_tdm.py` | CSV 的 `DOI`（`--mode doi`） | `pdfs/` |
| PMC XML | `ncbi_xml_fetcher.py` | CSV 的 `PMID` 或 `URL` | `xml/<pmid>.xml`、`json/`、`txt/` |
| PDF 解析 | `mineru_batch_parser.py` | PDF 目录 | Markdown |
| 抽取 | `langchain_deepseek_postprocess.py` | `**/*.md` 或约定格式的 XML | JSONL |

`ncbi_xml_fetcher.py` 保存的是 PMC 原始 XML。抽取脚本默认只读取 `.md` 和 `.xml`，而且 XML 必须在根节点下就有 `title`、`abstract`、`body_text`。把 `xml_output/xml` 直接交给它时，正文长度会被当成 0，文章进入 `*.short_body.jsonl` 而不会被抽取。要从 PMC 全文做抽取，先把 `txt/` 里的正文转成 Markdown。

## 常用参数

元数据：

| 参数 | 作用 |
|---|---|
| `--count-only` | 只打印命中数 |
| `--max-records` | 最多下载多少篇，默认是全部命中（仍受 10000 条上限约束） |
| `--batch-size` | 每批向 PubMed 取多少篇，默认 500 |
| `--date-from` / `--date-to` | 发表年份 |
| `--email` / `--api-key` | 覆盖 `NCBI_EMAIL`、`NCBI_API_KEY` |

抽取：

| 参数 | 作用 |
|---|---|
| `--prompt-file` | 用自己的提示词替换默认的病毒监测与感染记录提示词 |
| `--max-files` | 只抽这么多篇，适合试跑 |
| `--skip-existing` | 按输出文件里已有的 `doc_id` 跳过 |
| `--workers` | 并发请求数，默认 4 |
| `--model` | 默认 `deepseek-v4-flash` |
| `--env-file` | 从指定 `.env` 读取 `DEEPSEEK_API_KEY` |

## 目录

```text
pipeline/
├── request/pubmed_fetcher/     检索式、ESearch/EFetch、CSV
├── download/                   开放获取 PDF、TDM、PMC XML
├── mineru/                     调用本机 mineru，把 PDF 转成 Markdown
├── entity_extract/             DeepSeek 抽取
├── requirements.txt
└── .env.example
```
