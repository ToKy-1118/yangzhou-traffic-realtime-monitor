# 百度交通拥堵数据采集器

当前只做一件事：**把百度交通指数网页接口和百度地图交通态势 API 的数据按周期取下来，原样落盘，并记录采集清单**。不依赖 Kafka、Hive、Flink，先把数据拿稳，再谈数仓分层。

> 完整项目说明见根目录 **`../README.md`**；本文只讲采集器本身。

## 目录

```text
collector/
├── config.json              # 默认配置：城市、道路、频率、配额
├── config.local.json        # 本地敏感配置：AK、Cookie（不要提交到 git）
├── requirements.txt
├── run.py                   # 入口
├── peek.py                 # 查看 .json.gz 原始文件
├── geo_enrich.py            # 重点区域经纬度 → 逆地理编码地址
├── traffic_collector/
│   ├── web_jobs.py          # 交通指数网页接口
│   ├── lbs_jobs.py          # 百度地图交通态势 API
│   ├── scheduler.py         # 周期调度
│   ├── storage.py           # JSON.gz 落盘 + SQLite 清单
│   ├── analyze.py           # 字段/数据量/配额汇总
│   └── http_client.py       # 限速、重试、非 JSON 识别
└── data/
    ├── raw/                 # 原始 JSON.gz（按 source/job/日期/小时/分钟分区）
    ├── collector.db         # 采集清单（SQLite）
    ├── logs/
    └── analysis/            # analyze.py 输出
```

> `data` 目录运行时自动生成，不提交到仓库；AK、SK 只放在本地 `config.local.json`。

## 配置

1. 安装依赖：

```powershell
cd collector
python -m pip install -r requirements.txt
```

2. 填写 AK（和可选的 SK）：先复制 `config.local.example.json` 为 `config.local.json`，再编辑

```json
{
  "lbs": {"ak": "你的AK", "sk": "你的SK"},
  "web": {"cookie": ""}
}
```

> 网页接口目前不带 Cookie 也能取到 JSON，但后续如果加验证，把浏览器里的 Cookie 填到 `web.cookie` 即可。AK、SK 不要写进 `config.json`，也不要发到聊天里。
>
> **AK 的校验方式**：控制台里如果选的是“IP 白名单”，只填 `ak` 即可；如果选的是“SN 校验”，必须同时填 `sk`（控制台应用详情里的 Security Key），否则会返回 `211 APP SN校验失败`。采集器已内置 SN 签名，填 `sk` 后会自动按 `/traffic/v1/road` 的路径和参数顺序计算 `sn`。

3. 查看任务：

```powershell
python run.py --list-jobs
```

## 运行

```powershell
# 所有任务各跑一次；未填 AK 时 traffic_road_watch 会跳过
python run.py --once

# 只跑网页侧任务
python run.py --once --only city_list,district_rank_yz,road_rank_yz,area_list_yz

# 只跑 API 道路任务（需要 AK）
python run.py --once --only traffic_road_watch

# 常驻调度（Ctrl+C 停止）
python run.py

# 只跑 60 分钟后自动退出（适合先试跑、验证调度）
python run.py --duration-min 60

# 只跑核心网页任务 60 分钟（不耗道路 API 配额）
python run.py --duration-min 60 --only city_list,district_rank_yz,road_rank_yz,area_list_yz

# 汇总已采集数据：任务成功率、最新 data_time、字段目录、API 配额
python run.py --analyze
# 同时从全国 101 城中筛出江苏 11 市，输出 data/analysis/jiangsu_cities.json

# 重点区域逆地理编码（地址基本不变，按需/每日一次）
python geo_enrich.py
python geo_enrich.py --force   # 忽略缓存，重新请求 10 个点位
```

`geo_enrich.py` 读取最新 `area_list_yz` 的 `centerPoint`，调用百度全球逆地理编码
`/reverse_geocoding/v3/`，输出 `data/analysis/area_list_yz_geo.json`，
原始响应写 `data/raw/baidu_lbs/area_geocode_yz/`。它不进入 5 分钟实时链路。

## 查看原始数据

`.gz` 是 gzip 压缩，不是乱码；里面是 UTF-8 JSON。不要用记事本直接打开，用下面任意一种方式：

```powershell
# 看最新一个文件（自动解压并打印信封信息 + 预览）
python peek.py

# 看某个任务的最新文件
python peek.py --job traffic_road_watch

# 看完整 JSON（文件大时慎用）
python peek.py --job city_list --full

# 看指定文件
python peek.py --file "data/raw/baidu_lbs/traffic_road_watch/dt=2026-11-26/hour=16/minute=10/xxx.json.gz"
```

也可以直接用 Python 解压：

```powershell
python -c "import gzip,json; f=r'你的文件.gz'; print(json.dumps(json.load(gzip.open(f,'rt',encoding='utf-8')), ensure_ascii=False, indent=2))"
```

## 采集频率（默认）

| 任务 | 接口 | 频率 | 请求/日 | 说明 |
|---|---|---|---|---|
| `city_list` | `/trafficindex/city/list` | 5 min | 288 | 一次返回全国 101 城，江苏 11 城 |
| `district_rank_yz` | `/trafficindex/city/districtrank/` | 5 min | 288 | 扬州 6 区县指数、速度、拥堵里程、边界 |
| `road_rank_yz` | `/trafficindex/city/roadrank/` | 5 min | 288 | 扬州拥堵道路 Top 榜 |
| `area_list_yz` | `/trafficindex/overview/arealist` | 5 min | 288 | 扬州重点区域 Top 10 |
| `traffic_road_watch` | `/traffic/v1/road` | 10 min | 1,728 | 12 条主干道，消耗实时路况配额 2,000/日 |
| `city_details` | `/trafficindex/city/details/` | 15 min | 1,056 | 江苏 11 市月度极值、全国排名 |
| `weather_yz` | `/trafficindex/overview/weather` | 30 min | 48 | 当前天气 |
| `predict_yz` | `/trafficindex/predict/city` | 60 min | 24 | 24 小时 + 未来数日逐小时预测 |
| `curvehistory_js` | `/trafficindex/city/curvehistory/` | 每日 00:20 | 11 | 江苏 11 市近 7 日曲线 |
| `curvehistory_yz_peaks` | `/trafficindex/city/curvehistory/` | 每日 00:25 | 3 | 扬州早高峰/晚高峰/全天曲线 |
| `hisarealist_yz` | `/trafficindex/overview/hisarealist` | 每日 00:35 | 1 | 昨日重点区域日汇总 |
| `area_geocode_yz` | `/reverse_geocoding/v3/` | 按需/每日 | 10 | Top10 区域地址补全，不参与 5 分钟实时链路 |

网页源标称每 5 分钟更新一次；但网页返回的 `data_time` 常比采集时刻慢 4–9 分钟，监控时看 `ingest_time - data_time`，不要只看“5 分钟”就以为端到端只有 5 分钟。

实时路况配额核算：`12 条道路 × 144 个 10 分钟周期 = 1,728 次/日`，占 2,000 次的 86.4%，剩 272 次留给重试和预警加密。若 AK 实际额度有变化，改 `config.json` 的 `quotas.traffic` 和 `yangzhou.watch_roads`。

一小时试跑（默认配置）大致会产生：核心网页 4 个任务 × 12 轮 = 48 个文件；`city_details` 4 轮 × 11 市 = 44 次请求；天气 2 次；预测 1 次；12 条道路 × 6 轮 = 72 次 API；每日任务在这个小时内不会触发。合计约 95 次网页请求 + 72 次 API 请求。

## 原始数据怎么存

- **一个任务一个周期一个文件**，不是一条记录一个文件，避免小文件。
- 路径：`data/raw/{source}/{job}/dt=YYYY-MM-DD/hour=HH/minute=MM/{job}_{cycle}_{ingest}.json.gz`
- 文件内容是信封结构：

```json
{
  "job": "district_rank_yz",
  "source": "baidu_web",
  "cycle_time": "2026-11-26T13:40:00+08:00",
  "data_time": "2026-11-26T13:35:00+08:00",
  "ingest_time": "2026-11-26T13:44:26+08:00",
  "params": {"cityCode": "346"},
  "responses": [{"http_status": 200, "attempts": 1, "payload": {"status": 0, "data": {...}}}]
}
```

- `data_time` 是数据自身的时刻，`ingest_time` 是采集时刻；两者之差就是源端延迟。
- 清单表 `runs` 记录：任务、参数、data_time、ingest_time、HTTP 状态、记录数、请求数、文件路径、耗时、错误。
- 幂等：同一任务同一 `data_time` 已成功采集过就跳过，避免网页没更新时重复写。
- 失败：单条请求失败不影响同任务其它请求；错误写进清单，下一次周期继续。

## 已知情况

- 网页源实测数据时刻比当前时间滞后约 4–9 分钟，5 分钟周期是合理的；不要把端到端 SLO 写成 5 分钟。
- `districtrank` 返回的 `data.borderList` 已包含扬州 6 个区县边界，不需要再单独调行政区划 API。
- 道路排行是 Top 榜（当前 Top10），不是全路网；全路网需要 API，但矩形/多边形单次覆盖对角线不超过 2 公里，2,000 次/日无法覆盖扬州主城区，所以 API 只保 12 条主干道（10 分钟一次）。
- 泰州、宿迁不在百度 101 城名单，江苏省级只能用 11 市。
- 区县、道路没有官方历史接口，历史只能从开始采集后积累；`hisarealist` 只回补重点区域日汇总。

## API 报错排查

| 返回 | 含义 | 处理 |
|---|---|---|
| `211 APP SN校验失败` | AK 是 SERVER 类型且校验方式为 SN，请求未带 `sn` 或 `sn` 不对 | 在 `config.local.json` 填 `lbs.sk`；采集器会自动签名。若已填仍报错，核对 SK 是否与控制台一致、AK 与 SK 是否属于同一个应用 |
| 逆地理编码也报 `211` | `location` 含逗号，SN 的 safe 集合保留逗号导致签名与请求不一致 | `http_client.py` 已把逗号从 safe 集合移除；重新拉取代码后重跑 |
| `210 APP IP校验失败` | AK 校验方式为 IP 白名单，当前出口 IP 不在名单 | 在控制台把当前公网 IP 加入白名单，或在学习环境临时用 `0.0.0.0/0` |
| `302 天配额超限` | 当日调用超过 2,000 次 | 检查是否重复跑；`collector.db` 的 `runs` 表可查今日 API 次数 |
| `401 并发超限` | 超过 3 次/秒 | 把 `config.json` 的 `api_qps` 降到 2.5 以下 |

> 采集器遇到 210/211 会在第一条道路失败后立即停止，不会把 12 条道路全打一遍，避免白耗配额。
