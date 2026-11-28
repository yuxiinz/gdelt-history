# GDELT 港口风险预警：数据层

把 GDELT 2.0 的新闻事件数据下载、转成 Parquet，按 raw / canonical 两层存进 HDFS，作为风险评分和回测的输入。当前在本机用 2 天样本跑通；历史批量数据计划放到 NYU Dataproc。

## 1. 数据说明

样本为 2026-11-19 至 2026-11-20，共 2 天。数字由 `analyze_sample.py` 计算，可重复运行。

### 来源

| 表 | 内容 | 用途 |
| --- | --- | --- |
| Events | 每行一个事件：CAMEO 类别、Goldstein 分值、地点、入库时间 `DATEADDED` | 筛选相关事件、严重程度、地理关联 |
| Mentions | 每行一次报道：事件 ID、文章 URL、报道时间 `MentionTimeDate` | 统计窗口内报道数 |

每张表分两路：英文新闻（english）和机器翻译成英文的非英文新闻（translated）。GDELT 每 15 分钟发布一批文件。

### 数据量

| 指标 | 英文 | 翻译 |
| --- | --- | --- |
| Events 行数（两天） | 250,026 | 152,126 |
| Mentions 行数（两天） | 677,390 | 289,498 |
| 15 分钟批次 | 192 / 192 | 192 / 192 |
| 每批事件数（中位数） | 1,273 | 815 |

两天合计：raw zip 63.6 MB，canonical Parquet 27.7 MB。Events 无重复 ID。

### 主要特征

| 指标 | 英文 | 翻译 |
| --- | --- | --- |
| 中断相关类别占比（CAMEO 根类别 14、15、17、18、19、20） | 11.7% | 12.1% |
| Goldstein ≤ −5 占比 | 14.4% | 15.2% |
| 地点精确到城市（ActionGeo_Type 3、4） | 60.3% | 53.9% |
| 地点只到国家（ActionGeo_Type 1） | 22.2% | 40.1% |
| 事件在发生当天或次日入库 | 98.6% | 99.6% |
| Mentions 中（事件 ID，URL）重复的多余行 | 2.0% | 2.6% |
| Mentions Confidence 中位数 | 40 | 100 |

翻译流覆盖 61 种源语言，以西班牙语、俄语、希腊语、意大利语、阿拉伯语为主。国家代码为 FIPS 10-4（如 CH = 中国，RS = 俄罗斯，UP = 乌克兰）。

监测点 50 km 内的城市级事件（两天，坐标为近似值，仅示意量级）：

| 地点 | 全部事件 | 相关类别 |
| --- | --- | --- |
| Los Angeles / Long Beach | 1,833 | 205 |
| Shanghai | 497 | 30 |
| Singapore | 234 | 39 |
| Rotterdam | 68 | 12 |
| Busan | 68 | 5 |
| Strait of Hormuz | 40 | 14 |
| Bab-el-Mandeb | 30 | 3 |
| Port Said (Suez) | 27 | 2 |

### 对风险计算的含义

1. **只保留城市级定位**：国家级事件的坐标在国家中心点，会被误关联到港口。
2. **城市不等于港口**：洛杉矶 50 km 内多为城市新闻，需配合事件类别和 GKG 主题筛选。
3. **海峡和中小港口很稀疏**：两天仅 2–14 条相关事件，基线 σ 会接近 0，需设 σ 下限和 S 最小值。
4. **报道数用 Mentions 计算并去重**：Events 的 NumMentions 只是首次入库时的快照；按（事件 ID，URL）去重。
5. **保留翻译流**：事件数多约 60%，地理覆盖明显不同。
6. **入库时间可作为"可用时间"**：回放时用 `DATEADDED` / `MentionTimeDate`。

### 其他年份可能不同

- GDELT 2.0 的 15 分钟文件从 2015-02-18 开始，翻译流的起始时间需另行确认。
- 新闻源数量和新闻量逐年变化，每天的行数和大小不同。
- 部分时期有缺失批次，用 `coverage_report.csv` 逐天检查。
- 城市级定位比例和翻译语言构成可能变化。
- IMF PortWatch 流量数据从 2019 年开始，回测区间实际为 2019 年至今。

各年份真实大小：运行 `estimate_by_year.py`，它只读取 GDELT 的文件清单，不下载数据。

## 2. 存储结构

| 层 | HDFS 路径 | 内容 |
| --- | --- | --- |
| raw | `/gdelt-risk/raw/gdelt/{events,mentions}/stream={english,translated}/dt=YYYY-MM-DD/*.zip` | GDELT 原始 15 分钟 zip |
| canonical | `/gdelt-risk/canonical/gdelt_{events,mentions}/stream=.../dt=YYYY-MM-DD/part-0.parquet` | 带类型、只保留所需列的按天 Parquet |

`dt` 为批次发布（入库）的 UTC 日期。Spark 读取时自动识别 `stream`、`dt` 两个分区列。保留的列见 `config/settings.yaml` 的 `converter.output_columns`。

## 3. 本地运行

需要 Python 3.10+ 和 Docker Desktop（Apple Silicon 版）。

```bash
# 安装
python3 -m venv .venv && source .venv/bin/activate
pip install gdeltforge==0.20.0

# 下载并转换（日期首尾都包含）
START=2026-11-19 END=2026-11-20 ./run_backfill.sh run    # 结束时自动运行 check_data.py
./run_backfill.sh estimate                                 # 只估算大小，不下载

# 启动 HDFS（NameNode + DataNode）
cd hdfs && docker compose up -d && cd ..
# 网页：http://localhost:19870

# 导入 HDFS 并核对文件数
./load_to_hdfs.sh                     # 或 ./load_to_hdfs.sh 2026-11-19 2026-11-20

# 数据画像
.venv/bin/python analyze_sample.py
```

下载可中断后重跑，已完成的文件会跳过，并逐个校验 MD5。

查看 HDFS：

```bash
alias hdfs='docker compose -f hdfs/docker-compose.yml exec -T namenode hdfs'
hdfs dfs -ls -R /gdelt-risk/canonical
hdfs fsck /gdelt-risk                 # 最后一行应为 HEALTHY
```

注意：

- `docker compose stop` 保留 HDFS 数据，`docker compose down` 会删除。本地 `data/` 是数据源，可随时重新导入。
- 镜像 `apache/hadoop:3.4.1` 只有 amd64 版本，在 Apple Silicon 上通过 Rosetta 运行。
- Mac 上的端口为 19870、18020、19864，避免与已有的 Hadoop 冲突。

## 4. 下一步：NYU Dataproc

本机磁盘空间不足以存放多年数据，历史批量数据计划放在 NYU Dataproc（课程提供的 Hadoop/Spark 集群）：

- **范围**：先导入 2019 年至今（回测区间），再视需要补 2015–2018 年。
- **只存 canonical 层**：GDELT 官网本身就是永久的原始存档，可凭 URL 和 MD5 重新下载，因此历史 raw 层只保留文件清单，不存 zip。canonical 约 5 GB / 年。
- **流程**：按月循环"下载 → 转换 → 写入 HDFS → 核对 → 删除临时文件"，可断点续跑；全部完成后为 `/gdelt-risk` 创建 HDFS 快照，保证回测数据可复现。
- **先确认**：Dataproc 能否访问 `data.gdeltproject.org`、Python 版本（需 3.10+）、个人 HDFS 配额。若不能访问外网，则改为本机按月下载，经 NYU 的 GCS ingest bucket 用 `distcp` 导入。

## 5. 文件

| 文件 | 作用 |
| --- | --- |
| `config/settings.yaml` | gdeltforge 配置（保留的列、并发数、路径） |
| `run_backfill.sh` | 下载 → 转 Parquet → 按天合并 |
| `check_data.py` | 逐天检查行数、批次数、重复，输出 `data/coverage_report.csv` |
| `stage_for_hdfs.py` | 用硬链接把文件整理成 HDFS 分区结构（`data/_lake`） |
| `load_to_hdfs.sh` | 上传两层数据到 HDFS 并核对文件数 |
| `hdfs/` | 单节点 HDFS 的 docker compose 配置 |
| `analyze_sample.py` | 第 1 节数据说明里的统计 |
| `estimate_by_year.py` | 按年份统计 GDELT 存档大小 |

数据文件（`data/`）不进入 git，见 `.gitignore`。

## 数据来源与引用

数据来自 The GDELT Project（https://www.gdeltproject.org/ ），使用时需注明出处并附链接。
