# 全文下载

三个脚本都读取 `request/` 导出的元数据 CSV，彼此独立。在 `pipeline/download/` 下运行。完整流水线见 [../README.md](../README.md)。

| 脚本 | 什么时候用 | 必需输入 | 凭证 |
|---|---|---|---|
| `pdfdownloader_open_access.py` | 开放获取 PDF：Unpaywall、PMC、出版商页面直链 | `URL`；有 `PMID`、`DOI` 时更稳 | `-e` 传入邮箱。脚本不读取 `UNPAYWALL_EMAIL` |
| `pdfdownloader_publisher_tdm.py` | 机构购买了 Wiley / Elsevier 的 TDM 权限 | `--mode doi` 时必须有 `DOI` | 环境变量 `TDM_API_TOKEN`，或 `--tdm-api-token` |
| `ncbi_xml_fetcher.py` | 只要 PMC 全文，不经过 PDF 解析 | `PMID`，或能从中解析出 PMID 的 `URL` | `-e` 传入邮箱，`-k` 传入 NCBI API key。脚本不读取环境变量 |

`pubmed_fetcher` 导出的 CSV 同时含有这三列，三个脚本都能接。

## 开放获取

```bash
python pdfdownloader_open_access.py ../metadata.csv -o ../pdfs -l 20 -e "you@example.com"
```

| 参数 | 默认 | 作用 |
|---|---|---|
| `-o` | `pdfs` | 输出目录 |
| `-l` | 全部 | 最多处理多少行 |
| `-d` | `1.0` | 请求间隔（秒） |
| `-s` | `0` | 从第几行开始，用于续跑 |
| `-e` | 占位邮箱 | Unpaywall 要求的联系邮箱，正式运行时要换成真实邮箱 |

## 出版商 TDM

只覆盖这些 DOI 前缀：Wiley 的 `10.1002/`、`10.1111/`、`10.1046/`，Elsevier 的 `10.1016/`。其他出版商会被跳过。

```bash
export TDM_API_TOKEN="your_institutional_tdm_token"
python pdfdownloader_publisher_tdm.py ../metadata.csv -o ../pdfs --mode doi -l 20
```

默认 `--mode doi`，并开启断点续传。每处理一条会额外等待 3 到 5 秒。只要某一家出版商时加 `--publisher wiley` 或 `--publisher elsevier`。

## PMC XML

```bash
python ncbi_xml_fetcher.py ../metadata.csv -o ../xml_output -l 20 \
  -e "you@example.com" -k "$NCBI_API_KEY"
```

每篇写出三份文件：

```text
xml_output/xml/<pmid>.xml     PMC 原始 XML
xml_output/json/<pmid>.json   结构化字段
xml_output/txt/<pmid>.txt     纯文本正文
```

没有 PMC 全文、正文为空、请求失败的 PMID 会分别记到 `no_pmcid.csv`、`empty_body.csv`、`fetch_errors.csv`。

这批原始 XML 不能直接交给 `entity_extract/`。抽取脚本要求 XML 的根节点下就有 `title`、`abstract`、`body_text`；PMC 原文没有这个结构，会被当成正文过短而跳过。要做抽取时，先把 `txt/` 里的正文转成 Markdown。
