# 数据格式说明

本文描述当前日构建输出及精简分析副本的实际格式。参考日期为 **2026-09-15**，构建 ID 为 `2b3be4556dea-201f6aa0`。字段定义以 [session_dataset.py](../-m processing.session_dataset) 与文件实际 schema 为准；分析结果应记录使用的构建 ID 和配置。

构建命令、配置与来源见 [daily-dataset.md](daily-dataset.md)；100% 分析所需元数据及尚缺字段见 [analysis-metadata.md](analysis-metadata.md)。

## 1. 目录与文件

```text
data/datasets/YYYY-MM-DD/
├── current -> builds/<build_id>/
└── builds/<build_id>/
    ├── sessions.parquet
    ├── bidirectional_sessions.parquet
    ├── analysis_eligible_sessions.parquet
    ├── path_observations.parquet
    ├── session_paths.parquet
    ├── manifest.json
    └── resolved_config.json
```

Parquet 是列式二进制格式，主构建使用 ZSTD 压缩，支持嵌套 list/struct；JSON 是 UTF-8 文本。`current` 是可切换的目录链接；一次分析应先解析为实际构建目录，避免混读不同版本。

| 文件 | 一行代表什么 | 9 月 15 日行数 |
|---|---|---:|
| `sessions.parquet` | 一个启发式配对的下载+上传 session | 222,956 |
| `bidirectional_sessions.parquet` | 满足 `has_bidirectional_as_paths` 的 session | 96,318 |
| `analysis_eligible_sessions.parquet` | 满足 `analysis_eligible` 的 session | 39,653 |
| `path_observations.parquet` | 一个规范化并精确去重的路径观测 | 925,280 |
| `session_paths.parquet` | 一个路径观测与某 session 内某 NDT 连接的关联 | 586,850 |

前三张表 schema 相同，后两张 session 子集不是互斥分组，不能把行数相加。路径观测表包含未匹配到 session 的观测；它已经经过来源导出/质量筛选，不是所有原始 RevTr/scamper 测量。

## 2. 类型、单位与方向约定

| 表述 | 含义 |
|---|---|
| `string` | UTF-8 字符串；UUID、IP、日期和标识均按字符串保存 |
| `double` | 64 位浮点；速度单位 Mbps，时间差单位秒 |
| `int64` | 64 位有符号整数；ASN 为正整数，未知用 NULL |
| `bool` | 布尔值；来源不适用的字段可能为 NULL |
| `timestamp[us, UTC]` | 微秒精度、带 UTC 时区的时间 |
| `list<T>` / `struct` | 有序列表 / 含命名字段的嵌套对象 |

NDT 的 `connection_direction` 是 **`download` 或 `upload`**；路径的 `direction` 是 **`server_to_client` 或 `client_to_server`**。下载和上传连接都可能各自有关联的正向、反向路径，共四个槽位。路径方向不表示那次测速只有一个方向的网络流量，也不表示单向时延。

`server_to_client` 对应 scamper 正向路径；`client_to_server` 对应 RevTr 重建的反向路径。**RevTr 的 `measurement_src_ip` 仍是服务器/代理服务器，`measurement_dst_ip` 仍是客户端侧测量元数据；不要由这两个字段的 src/dst 名称推断 AS 序列方向。** 反向序列按客户端→服务器的顺序存储。

`day` 是来源分区日期，不是对所有原始时间字段取 UTC 日期后的结果。当前 RevTr 原始时间含假设中的 +4h 偏移，数值可能落在次日。

## 3. Session 表

`session_id` 在单个构建内唯一。它是 `sha256(download_uuid + ':' + upload_uuid)` 的十六进制字符串，不是跨次测速的客户端 ID。当前流程也要求每个连接 UUID 最多属于一个配对 session。

| 字段 | 类型 | 定义 |
|---|---|---|
| `day` | string | `YYYY-MM-DD` 分区日期 |
| `session_id` | string | 配对 session 标识 |
| `download_uuid`, `upload_uuid` | string | NDT 下载、上传连接标识 |
| `download_mbps`, `upload_mbps` | double | 两条连接的原始吞吐量，单位 Mbps；可含无效/缺失值 |
| `client_ip`, `server_ip` | string | 配对 NDT 的客户端、服务器地址；两条连接要求相同端点 |
| `download_start`, `download_end` | timestamp[us, UTC] | 下载开始、结束时间 |
| `upload_start`, `upload_end` | timestamp[us, UTC] | 上传开始、结束时间 |
| `start_gap` | double | 上传开始减下载开始，秒；当前 SQL 按毫秒差计算 |
| `transition_gap` | double | 上传开始减下载结束，秒；当前 SQL 按毫秒差计算 |
| `download_has_revtr`, `upload_has_revtr` | bool | 对应 UUID 是否在当前质量筛选后的 RevTr anchor 集合 |
| `throughput_valid` | bool | 两个速度均为有限正数 |
| `perf_asymmetry` | double | `(D-U)/(D+U)`；正数表示下载更快 |
| `log_upload_download` | double | `ln(U)-ln(D)`；正数表示上传更快 |
| `abs_log_upload_download` | double | 上述 log 比值的绝对值 |
| `download_forward_paths` | list<struct> | 下载 UUID 对应的 server→client 路径候选 |
| `download_reverse_paths` | list<struct> | 下载 UUID 对应的 client→server 路径候选 |
| `upload_forward_paths` | list<struct> | 上传 UUID 对应的 server→client 路径候选 |
| `upload_reverse_paths` | list<struct> | 上传 UUID 对应的 client→server 路径候选 |
| `has_bidirectional_as_paths` | bool | 至少一条 NDT 连接同时存在两个方向的可线性表示且至少有一个已知 ASN 的路径 |
| `analysis_eligible` | bool | 速度有效，且至少一条 NDT 连接两个方向分别恰有一个通过当前关联检查的候选 |

`D`、`U` 分别为下载、上传 Mbps。速度无效时仍保留 session，性能指标置 NULL。不同指标的正负方向不同，不能混用。

`analysis_eligible` **不要求下载和上传两条连接都具有双向路径**，也不保证所有内嵌候选都通过检查。完整映射、到达终点等条件是否参与过滤，要读取当次配置，不能仅凭文件名假定。

四个内嵌路径列表的元素具有相同 schema；它们不是 ASN 的直接列表，而是路径对象列表。每个对象包含：

```text
path_id, asn_path, ip_path, measured_at, source_table, source_id,
adjusted_measured_at, time_correction_seconds,
measurement_src_ip, measurement_dst_ip, endpoint_scope,
ndt_time_gap_seconds, adjusted_ndt_time_gap_seconds,
raw_time_match, server_ip_match, client_ip_match, time_match,
fully_mapped, is_linear, reaches_endpoint,
head_asn_inferred, head_asn_inference, head_asn_donor_ips,
has_type4, has_type12, has_repeated_asn,
cached_result, cached_uuid, parse_status, uuid_consistent,
association_checks_pass
```

这些字段的类型和定义见下面两节。嵌套对象省略了可从外层得出的 session/UUID/方向字段，也省略首末跳、hop 计数和 `usable_as_path`；需要这些字段时使用 `session_paths.parquet`。列表按 `path_id` 排序，**不是按质量或测量时间排名**。

## 4. 路径观测表 `path_observations.parquet`

`path_id` 是规范化观测内容的 SHA-256 标识；精确相同的观测去重，不同时间、测量 ID 或内容可能仍保留。同一 UUID/方向可以有多条路径。加入字段或更改构建逻辑可能改变 `path_id`，因此不能把它当跨版本不变的源 ID。

| 字段 | 类型 | 定义 |
|---|---|---|
| `path_id` | string | 构建版本内的路径观测标识 |
| `uuid` | string | 对应 NDT 连接 UUID |
| `direction` | string | `server_to_client` / `client_to_server` |
| `source_table` | string | `measurement-lab.ndt_raw.scamper1` / `measurement-lab.revtr_raw.revtr1` |
| `source_id` | string | scamper 元数据 UUID（缺失时用导出 UUID）；RevTr 测量 ID 的字符串表示 |
| `measured_at` | double | 原始 Unix 时间，秒；scamper 保留子秒，RevTr 来源是整数秒 |
| `measurement_src_ip`, `measurement_dst_ip` | string | 原始测量的端点字段，语义见方向约定 |
| `first_hop_ip`, `last_hop_ip` | string | 当前存储 `ip_path` 的首末元素；可能为空或只是部分前缀 |
| `ip_path` | list<string> | 按路径顺序存储的 IP/未知位置；非线性图可能只保存已遍历前缀 |
| `asn_path` | list<int64> | 连续去重后的 AS 序列；未知段保留 NULL，非线性路径置 NULL |
| `hop_count` | int64 | 存储的 IP 序列长度，包含未知位置；不是 AS 数 |
| `mapped_hop_count` | int64 | AS 去重前有有效 ASN 的位置数，包含头 AS 补全结果 |
| `fully_mapped` | bool | 路径线性、非空且所有表示出来的位置均已知 ASN |
| `is_linear` | bool | 能否按当前解析规则得到确定的线性链 |
| `reaches_endpoint` | bool | 当前规则是否确认达到目的端；scamper 检查末端等于 dst，RevTr 检查 REACHES 且末端等于服务器 src |
| `has_type4`, `has_type12` | bool | RevTr 是否包含对应 hop type；正向固定为 false，不表示逐跳验证 |
| `has_repeated_asn` | bool | 连续去重后的已知 ASN 是否仍重复；可能跨未知段，不等于已确认路由环 |
| `cached_result` | bool | scamper 缓存标志；RevTr 为 NULL |
| `cached_uuid` | string | scamper 缓存来源引用；可能为空，RevTr 为 NULL |
| `uuid_consistent` | bool | scamper 元数据 UUID 与导出 UUID 是否相同；RevTr 当前固定为 true |
| `parse_status` | string | 路径解析状态，见下表 |
| `head_asn_inferred` | int64 | 补入正向源服务器位置的 ASN；未补全为 NULL |
| `head_asn_inference` | string | `paired_revtr_exact_server` / `paired_revtr_site_proxy` / NULL |
| `head_asn_donor_ips` | list<string> | 提供该 ASN 的配对 RevTr 服务器 IP；未补全为 NULL |

头 AS 补全只在原头位置未知、同 UUID 的有效 RevTr 服务器末跳候选 ASN 唯一时进行；已有标签不覆盖。借用不同服务器 IP 的 ASN 受 `allow_revtr_site_proxy` 控制，保留推断标记；该标签不是独立验证的精确 IP 映射。头位置补全后会重新合并连续相同 ASN。

### `parse_status`

| 值 | 含义 |
|---|---|
| `complete` | 当前来源规则判断路径完成；仍需看端点和映射标志 |
| `incomplete` | 有线性表示但来源未完成或未到达所需端点 |
| `empty_path` | RevTr 没有 hop |
| `invalid_hop_order` | RevTr hop 编号缺失或非递增 |
| `empty_graph` | scamper 没有节点 |
| `graph_limit` | 图节点数超过配置上限 |
| `unknown_graph_node` | 图节点缺少 IP |
| `ambiguous_graph_root` | 无法确定唯一有效起点 |
| `branched_graph` | 存在多个不同的下一段，未选择猜测路径 |
| `cyclic_graph` | 遍历发现环 |
| `unknown_terminal_hop` | 末端位置未知；当前代码允许保留线性前缀 |

状态全集来自当前代码，不表示每种状态在当天都出现。判断可分析性要结合 `is_linear`、端点、未知段与关联检查。

## 5. 关联表 `session_paths.parquet`

包含路径观测表的全部字段，另加下列字段。连接关系为：

```text
sessions.session_id ──< session_paths.session_id
sessions.download_uuid 或 upload_uuid = session_paths.uuid
session_paths.path_id = path_observations.path_id
```

一条 session 可以关联多条路径，不能直接对长表行数求和当 session 数。连接 UUID 的归属在当前构建中唯一；同一 UUID/方向有多候选是允许的。

| 新增字段 | 类型 | 定义 |
|---|---|---|
| `session_id` | string | 所属 session |
| `connection_direction` | string | 所属 NDT 连接：`download` / `upload` |
| `ndt_time_gap_seconds` | double | `measured_at - epoch(该连接 start_time)` |
| `time_correction_seconds` | double | RevTr 使用配置的校正值；scamper 为 0 |
| `adjusted_measured_at` | double | `measured_at + time_correction_seconds` |
| `adjusted_ndt_time_gap_seconds` | double | 原始时间差加校正量 |
| `raw_time_match` | bool | 原始绝对时间差是否在配置容差内 |
| `time_match` | bool | 校正后绝对时间差是否在配置容差内 |
| `server_ip_match` | bool | 测量 src 是否等于 NDT server IP |
| `client_ip_match` | bool | 测量 dst 等于 NDT client IP，或反向首跳等于 NDT client IP |
| `endpoint_scope` | string | 正向 `ndt_server`，反向 `revtr_site_proxy`；这是来源范围标签，不是精确匹配检查结果 |
| `usable_as_path` | bool | 路径线性且至少含一个已知 ASN |
| `association_checks_pass` | bool | 可用 AS 链、UUID、客户端、校正后时间、服务器/代理策略，以及配置要求的完整映射检查均通过 |

当前 RevTr 时间校正配置为 −14,400 秒，这是显式假设；原始值未改写。时间检查会随配置变化，必须同时保存原始值、校正量和配置。

## 6. 缺失与 AS 序列语义

- session 路径列表为 NULL：该 UUID/方向没有关联观测，不等于存在一条长度为 0 的路由。
- `asn_path` 为 NULL：没有可接受的线性 AS 表示，例如分支图；不能用空列表替代。
- `asn_path` 内部 NULL：未知 AS 段；连续未知位置也会合并，因此一个 NULL 不代表恰好一个未知路由器或 AS。
- 空列表 `[]`：序列没有元素，和上述两种 NULL 情况不同；筛选后的精简列表也可能为空。
- 源 IP 字段可能含 `"*"` 之类的占位值；它不是有效 ASN 标签，不能当正常可映射地址。
- `fully_mapped=true` 不保证所有真实路由器均被观测到，也不保证端点到达或关联检查通过。

例如，AS 注释 `[64500, 64500, NULL, NULL, 64500, 64501]` 存为 `[64500, NULL, 64500, 64501]`。不能先删掉 NULL 再去重，否则会丢失未知段两侧的信息。

比较正反向序列时应先将反向序列反转到统一方向，再按明确的未知段和端点策略计算。不能把任意长度相同的路径当相同路径，也不能对多个候选随意取第一条。

## 7. Manifest、配置与统计文件

`manifest.json` 的顶层字段：

| 字段 | 内容 |
|---|---|
| `day`, `build_id`, `build_signature` | 日期、构建标识和输入/代码/配置签名 |
| `config`, `time_correction` | 完整有效配置、时间公式和假设说明 |
| `inputs`, `input_fingerprints` | 来源、导出信息、原始输入字节数/行数/SHA-256 |
| `counts`, `association_counts`, `path_status_counts` | 总计、关联检查及解析状态计数 |
| `artifacts` | 产物文件名对应的 `rows` 和 `bytes`；不是各产物内容 SHA-256 |
| `limitations` | 当前构建已知局限 |

`resolved_config.json` 是完整配置对象，包含 `pairing`、`revtr`、`association`、`paths`、`bigquery`、`local`。配置模板和字段范围见 [dataset_config.py](../-m processing.dataset_config)。当前没有独立 schema 版本号；跨构建读取时应检查 schema 和构建标识。

统计输出在 `data/summaries/YYYY-MM-DD/`：

| 文件 | 格式/字段 |
|---|---|
| `summary.json` | `day`, `build_id`, `generation`, `config`, `totals`, `funnels`, `notes`, `timing_diagnostics`, `independent_failures`, `path_status_counts`, `verified_against_manifest` |
| `summary.md` | 同日筛选漏斗的人类可读报告；不同分支的损耗不能相加 |
| `as_path_summary.json` | `day`, `dataset_build`, `definitions`, `summary`, `length_distribution` |
| `as_path_lengths.csv` | `cohort,direction,sequence_length,known_as_count,unknown_segments,paths` |

AS 统计的 `cohort` 为 `all_observations` 或 `eligible_passing_paths`。后者是有效 session 中通过关联检查、按 `path_id` 去重的路径观测；不是 session 数，也不是不同 AS 序列的数量。`sequence_length` 包含 NULL 段；`known_as_count` 是已知 ASN 元素数而非不同 ASN 数；二者满足 `sequence_length = known_as_count + unknown_segments`。含未知比例的分母为非空 AS 序列，无法线性表示的观测另计。

## 8. 精简分析副本

这些是容量实测产物，**不是 `build_day.py` 自动发布的主输出**。

### 只保留速度和 AS 链

目录为 `data/size_estimates/YYYY-MM-DD/`，文件名形如 `eligible_sessions_with_id.parquet` 或 `all_sessions_payload_only.parquet`。

- 字段为 `download_mbps`, `upload_mbps`，以及四列 `download_forward_as_paths`, `download_reverse_as_paths`, `upload_forward_as_paths`, `upload_reverse_as_paths`。
- 四个路径字段的类型都是 **`list<list<int64>>`**：外层为候选路径，内层为 AS 序列；未知 ASN 仍为 NULL。
- `with_id` 版本另含 `session_id`；`payload_only` 没有可追溯 ID。
- `eligible_sessions` 只保留通过关联检查的候选；`all_sessions` 保留已有候选。没有时间、端点、候选质量和推断来源，不能独立完成 100% 分析。

### 带当前可用元数据的两表副本

目录为 `data/size_estimates/YYYY-MM-DD/analysis_metadata/{eligible,all_paired}/`。

- `sessions.parquet`：主 session 表去掉三个派生性能指标及四个内嵌路径列表，其余字段保留。
- `paths.parquet`：对应 session 的关联长表，仅去掉 `ip_path`，其余字段与 `session_paths.parquet` 一致；包括未通过检查的关联候选。
- `manifest.json`、`resolved_config.json`：复制原构建的来源说明；其中 artifact 大小仍指原构建，不能当精简包清单。
- 上一级 `sizes.json`：记录精简包字段、行数、字节数和缺失元数据预算。

当前副本尚没有 `client_asn`、客户端地域、服务器站点等独立标签；不要把文档建议字段理解为已实际落盘的字段。

## 9. 读取示例

Python + PyArrow 可以把嵌套字段保留为原生列表/字典：

```python
from pathlib import Path
import pyarrow.parquet as pq

dataset = Path('data/datasets/2026-09-15/current').resolve()
schema = pq.read_schema(dataset / 'analysis_eligible_sessions.parquet')
table = pq.read_table(dataset / 'analysis_eligible_sessions.parquet',
                      columns=['session_id', 'download_mbps', 'upload_mbps'])
print(schema)
print(table.slice(0, 3).to_pylist())
```

DuckDB 中，下面查询返回每条**连接**恰有一个通过检查的正向候选和一个反向候选的路径对。一个 session 最多可能返回下载、上传两行，后续 session 级分析需处理这一重复单位：

```sql
WITH passing AS (
    SELECT a.*
    FROM read_parquet('data/datasets/2026-09-15/current/session_paths.parquet') a
    SEMI JOIN read_parquet(
        'data/datasets/2026-09-15/current/analysis_eligible_sessions.parquet'
    ) s USING (session_id)
    WHERE a.association_checks_pass
), unique_connections AS (
    SELECT session_id, uuid
    FROM passing
    GROUP BY session_id, uuid
    HAVING count(*) FILTER (WHERE direction = 'server_to_client') = 1
       AND count(*) FILTER (WHERE direction = 'client_to_server') = 1
)
SELECT f.session_id, f.uuid, f.connection_direction,
       f.asn_path AS server_to_client_asns,
       r.asn_path AS client_to_server_asns
FROM unique_connections u
JOIN passing f USING (session_id, uuid)
JOIN passing r USING (session_id, uuid)
WHERE f.direction = 'server_to_client'
  AND r.direction = 'client_to_server';
```

原始来源导出分别在 `data/ndt/YYYY-MM-DD.parquet` 和 `data/paths/YYYY-MM-DD/{revtr,scamper}.parquet`。原始 RevTr 的 `hops`、scamper 的 `nodes/links` 是不同的嵌套 schema，不是最终 `asn_path`；原始导出字段见 [export_ndt_day.sql](../sql/export_ndt_day.sql)、[export_revtr_paths_day.sql](../sql/export_revtr_paths_day.sql)、[export_scamper_paths_day.sql](../sql/export_scamper_paths_day.sql)。

## 10. 整月分析数据包 `month-minimal-v1`

入口为 `-m processing.build_month --month 2026-09 --execute`。只有全部 30 个日期成功构建、元数据连接和计数检查通过后，才发布 `data/packages/2026-09-minimal/` 与同名 `.tar`。Parquet 本身使用 ZSTD，tar 不做重复压缩。工作文件在 `data/monthly_work/2026-09/`；工作目录中的部分产物不代表整月完成。执行状态和最终计数以实际 manifest 为准。

2026 年 9 月完整包实测：5,893,682 个 session（有效 1,045,037 个）、15,365,901 条路径候选，归档约 2.30 GiB。当前 scamper 生产查询对每层数组显式使用 `WITH OFFSET ... ORDER BY`，确保链内 steps 的源顺序；旧签名导出不作为本月包的输入。保留的修正前来源记录用于审计，不是当前生产规则。

```text
2026-09-minimal/
├── sessions/day=YYYY-MM-DD/data.parquet
├── paths/day=YYYY-MM-DD/data.parquet
├── audit/day=YYYY-MM-DD/
│   ├── source_coverage.parquet
│   ├── audit_retained.parquet
│   ├── audit_revtr.parquet
│   ├── source_manifest.json
│   └── day.json
├── provenance/*.sql
├── README.md
├── data-format.md
├── analysis-metadata.md
├── manifest.json
└── SHA256SUMS
```

`sessions` 保留第 8 节两表副本的 session 字段，额外增加 **`download_metadata` 和 `upload_metadata` 两列 struct**，按各自 UUID 精确连接。不能默认两条连接的注释始终一致。两列 struct 的内部 schema 相同：

| 字段 | 类型 | 原始来源/含义 |
|---|---|---|
| `client_asn` | int64 | NDT `client.Network.ASNumber` |
| `client_network_missing` | bool | NDT 客户端网络注释 Missing 标志 |
| `client_country`, `client_region` | string | NDT CountryCode、Subdivision1ISOCode；未知保留 NULL |
| `client_geo_missing` | bool | 客户端地域注释 Missing 标志 |
| `server_site`, `server_machine` | string | NDT 站点、具体机器标识 |
| `server_asn` | int64 | NDT 服务器网络 ASN；不是 RevTr 代理 ASN |
| `server_network_missing` | bool | 服务器网络注释 Missing 标志 |
| `server_country`, `server_region` | string | 服务器 CountryCode、Subdivision1ISOCode |
| `server_geo_missing` | bool | 服务器地域注释 Missing 标志 |
| `test_version`, `test_commit` | string | NDT raw.Version、raw.GitShortCommit |

`paths` 与主 `session_paths.parquet` 一致，仅省略整条 `ip_path`；每个 session 的所有关联候选均保留。原始 IP 路径和图仍保存在工作输入/原始归档中，不包含在精简包。

`head_asn_inferred` 来自配对 RevTr 服务器，`download_metadata.server_asn` / `upload_metadata.server_asn` 来自各自 NDT 服务器的源注释；两者可能不同。分析中应显式检查一致性，不能因同站点而默认相等。数据包保留两个来源的值，供排除不一致样本、恢复未知头 AS 或改用 NDT 端点注释的敏感性分析。

覆盖统计的单位为连接或 RevTr 记录，不是 session：

- `source_coverage` 按 `client_asn`, `client_country`, `server_site`, `utc_hour` 分组。字段 `source_connections` 为原始 NDT 分区中 UUID/IP 非空的记录数，`directional_connections` 为 upload/download 方向记录数，`unique_pair_connections` 为全候选池互为唯一配对的连接记录数，`retained_connections` 为进一步满足 RevTr anchor 的连接记录数。原始重复若存在也计入记录分母。
- `audit_retained` 使用相同分组键，包含 `retained_connections`, `eligible_session_connections`, `valid_speed_session_connections`。后两者指属于相应 session 的连接，不保证每条连接本身都有完整双向路径。
- `audit_revtr` 按 `stop_reason`, `is_fallback`, `has_type12`, `has_type4` 分组，包含 `records` 与组内 `uuids`；一个 UUID 可跨组出现，因此组内 distinct UUID 数不可直接相加当全局去重数量。
- `day.json` 保存当日构建 ID、输出行数、有效 session 数及标签缺失计数。

月度云端查询在原始全天候选池上完成唯一性计算，然后才筛选 RevTr anchor，并导出保留连接的完整协变量；本地仍执行原有配对作为复核。分组覆盖分母直接来自原始全天 NDT，而不是缩小后的本地连接文件。由于工作目录的 NDT 文件已经预选，不能用它重新计算原始 NDT 分母或随意扩大配对窗口。

这份数据包补齐源提供的网络/地域/站点注释，**不表示所有注释非空、获得了独立历史 IP→AS 数据库或完成了 100% 研究分析**。源注释的底层数据库版本未提供；source manifest、查询文本、原始输入哈希、−4h 假设和头 AS 推断标志共同定义当前可复现口径。

PyArrow 读取单个分区文件时可用 `pq.ParquetFile(path).read()`；DuckDB 跨天扫描 session 表可用 `read_parquet('sessions/day=*/data.parquet', hive_partitioning=false)`，避免目录分区推断覆盖文件内存储的 `day` 字符串类型。用 Hive 分区推断读取 paths 时可以从目录补出 `day`，但不可把它当精确测量时间。
