# 江苏省总体拥堵态势与扬州市交通拥堵监测和预警

一个基于百度地图开放平台实时交通数据的端到端实时数据工程项目：从数据采集、Kafka 缓冲、Flink SQL 实时处理，到 MySQL / Redis 存储、FastAPI 服务和 ECharts 可视化大屏，覆盖江苏省 11 个地级市与扬州市 6 个区县，并支持拥堵阈值预警。

**项目定位**：基于实时交通数据的监测与预警系统。

## 1. 背景与意义

交通数据来自多个接口，格式和更新频率都不一样。项目主要解决三件事：



* **数据统一接入**：把江苏省、扬州市和区县的交通数据统一采集下来；

* **实时展示**：数据自动从采集端流到大屏，不靠人工刷新；

* **问题可查**：保留原始数据和采集记录，缺数据时能定位到具体批次。

项目覆盖：



| 范围 | 内容                               |
| -- | -------------------------------- |
| 省级 | 江苏省 11 个地级市实时拥堵指数                |
| 市级 | 扬州城市详情、道路排行、重点区域、天气、预测           |
| 区县 | 扬州 6 个区县实时拥堵指数与历史快照              |
| 预警 | 按区域拥堵指数阈值生成 active /recovered 事件 |

## 2. 实现了什么



* 实时采集江苏省与扬州市交通数据，采集周期约 5 分钟；

* Kafka 作为缓冲层，采集与计算解耦，数据可重放；

* Flink SQL 负责 5 类高频、规则清晰的数据展开与入库；

* Python Consumer 负责 4 类低频或业务判断较多的任务；

* MySQL 保存快照与最新值，Redis 缓存最新结果；

* FastAPI 提供统一查询接口，ECharts 大屏每 60 秒刷新；

* 预警引擎按 60 秒评估区域拥堵指数，写入预警事件表。

Flink 迁移后的最终大屏效果：

![Flink 迁移后的实时交通大屏](docs/dashboard_after_flink_migration.png)

以下数据流转示意图保留，用于说明一条数据如何经过 Flink 到达大屏。

### 2.1 大屏每个面板代表什么

大屏不直接读 SQL 文件，而是每 60 秒调用 FastAPI 接口，把 MySQL 查询结果转成 JSON，再由 ECharts 或 DOM 渲染：



```
采集器 → Kafka → Flink / Python Consumer → MySQL
                                      ↓
                                 FastAPI 查询
                                      ↓
        /api/dashboard、/api/district_latest、/api/alerts
                                      ↓
                              ECharts / DOM 面板
```

三个接口分工：



* `/api/dashboard`：一次返回 `summary`、`cities`、`districts`、`areas`、`road_status`、`weather`、`predict`，供首屏大部分面板使用；

* `/api/district_latest`：只返回 `rt_district_latest` 的 6 个区县最新值，供底部 “区县实时拥堵指数”；

* `/api/alerts`：返回 `alert_event` 的 active /recovered 事件，供 “预警事件” 列表。



| 底层表                    | 代表什么                                       | 对应大屏面板                            | 展示操作                                                                                          |
| ---------------------- | ------------------------------------------ | --------------------------------- | --------------------------------------------------------------------------------------------- |
| `rt_city_snapshot`     | 江苏省 11 个地级市每 5 分钟快照，按周期追加                  | 顶部 “全省平均拥堵指数”“监测城市数”；左侧江苏 11 市柱状图 | `/api/dashboard` 取最新周期，`summary.avg_index` 算平均，`cities` 给 ECharts 横向柱状图                       |
| `rt_district_snapshot` | 扬州 6 个区县每 5 分钟窗口快照，保留历史趋势                  | 顶部 “扬州最堵区县”“缓行及以上区县”；中间地图的区县底色    | `/api/dashboard` 取最新周期，`summary.worst_district`、`congested_districts`、`districts` 分别给 KPI 和地图 |
| `rt_district_latest`   | 6 个区县的无窗口最新值，每个区县一行，消息到就覆盖                 | 左下 “区县实时拥堵指数”                     | 单独调用 `/api/district_latest`，ECharts 横向柱状图；和上面的窗口快照用途不同                                        |
| `rt_area_snapshot`     | 重点区域每 5 分钟快照，含拥堵指数、速度、拥堵里程、经纬度             | 左中 “扬州重点区域拥堵指数 TOP 10”；地图上的红点     | `/api/dashboard.areas`；ECharts 横向柱状图 + 地图散点                                                   |
| `rt_road_status`       | 12 条主干道每 10 分钟状态，含畅通 / 缓行 / 拥堵和方向描述        | 右中 “重点关注道路”                       | `/api/dashboard.road_status`；DOM 列表按 `eval_status` 从严重到轻排序                                    |
| `rt_road_section`      | 道路分段信息，含拥堵距离、速度、方向                         | 道路列表里的 “几段” 和分段说明                 | 按 `road_name` 合并到 `road_status[].sections`，DOM 显示段数                                           |
| `rt_weather_snapshot`  | 扬州天气每 30 分钟快照，含温度、天气描述                     | 右下 “扬州天气”                         | `/api/dashboard.weather` 取最新一条；DOM 天气卡                                                        |
| `rt_predict_snapshot`  | 百度提供的未来 24 小时 / 未来数日预测 JSON，每 60 分钟更新      | 中下 “未来 24 小时拥堵预测”                 | `/api/dashboard` 解析 `payload_json` 里的 `by_hour`；ECharts 折线图，并画 1.5 阈值线                        |
| `alert_event`          | 拥堵预警事件，记录首次触发、最后满足、峰值、阈值和 active/recovered | 右上 “预警事件”                         | 预警引擎每 60 秒评估后写入；`/api/alerts` 查询，DOM 列表把 active 排前面                                           |

补充说明：



* 顶部 “数据时间 / 延迟” 不是单独一张表，而是取 `rt_city_snapshot`、`rt_road_status`、`rt_area_snapshot`、`rt_predict_snapshot` 四张表最大的 `cycle_time`，再和当前时间比较。

* 前端用 `renderKpis`、`renderCities`、`renderMap`、`renderAreas`、`renderDistrict`、`renderPredict` 渲染 KPI、柱状图、地图和折线图；用 `renderRoads`、`renderWeather`、`renderAlerts` 渲染列表和卡片；`setInterval(load, 60000)` 负责每 60 秒重新拉取三个接口。

* `rt_road_snapshot` 是道路排行快照，`rt_city_detail_snapshot` 是城市详情快照；当前主大屏没有单独面板，保留给扩展和城市详情接口。`dqc_error` 只用于数据质量排查，不上屏。

## 3. 技术栈



| 层次   | 技术                                | 作用                        |
| ---- | --------------------------------- | ------------------------- |
| 数据采集 | Python 3、requests                 | 调用百度地图开放平台接口，解析 JSON      |
| 原始存储 | SQLite、gzip                       | 保存采集台账与原始 JSON 包，支持回溯     |
| 数据传输 | Kafka 3.7、confluent-kafka         | 缓冲、解耦、削峰、可重放              |
| 实时计算 | Flink 1.18.1 SQL                  | JSON 展开、字段清洗、窗口聚合、JDBC 写入 |
| 补充计算 | Python Consumer                   | 处理低频、复杂业务和特殊响应结构          |
| 结果存储 | MySQL 8                           | 保存快照表、最新值表、预警事件           |
| 缓存   | Redis 7                           | 缓存最新指数，减少数据库压力            |
| 服务层  | FastAPI、Uvicorn、PyMySQL、redis-py  | 提供 REST API 与静态大屏         |
| 可视化  | ECharts、HTML / JavaScript         | 地图、排行、趋势、预警面板             |
| 运行环境 | Ubuntu 虚拟机、Docker Compose、Windows | 容器化中间件与本地采集器              |

## 4. 总体架构



```
Windows 采集器
  ├── data/raw/*.json.gz          原始 JSON 包，保留不修改
  └── data/collector.db           采集台账 runs
              │
              ▼
        Forwarder                 按 last_id 增量读取，避免重复发送
              │
              ▼
        Kafka: traffic.raw        缓冲、解耦、可重放
              │
      ┌───────┴────────┐
      ▼                ▼
Flink SQL 5 个作业   Python Consumer 4 类任务
高频、规则清晰       低频、复杂业务
      │                │
      └───────┬────────┘
              ▼
        MySQL + Redis
        快照 / 最新值 / 预警
              │
              ▼
           FastAPI
              │
              ▼
        ECharts 大屏
```

一条区县数据从采集到大屏的路径：



![数据流转示意](docs/real_data_flow_simple.png)

## 5. 如何实现

### 5.1 采集：先落原始包，再记台账

采集器调用百度地图接口后，不会直接把数据发给下游，而是先做两件事：



1. 把原始响应包写成 `gzip` 压缩的 JSON 文件；

2. 在 SQLite 的 `runs` 表记录批次信息，包括数据类型、数据时刻、采集时刻、记录数、文件路径和错误信息。

这样即使后续 Flink 或 Consumer 处理失败，也能从原始包重新回放，不依赖重新调接口。

### 5.2 传输：Forwarder 按 `last_id` 增量发送

Forwarder 读取 `runs` 表，只发送上次发送位置之后的新批次，把消息写入 Kafka 的 `traffic.raw` 主题。

这一层的价值是把 “采集” 和 “计算” 拆开：采集器只需要稳定落文件，Flink 和 Consumer 可以独立消费、独立重启。

### 5.3 计算：Flink 与 Python 分工

Flink 负责 5 类结构稳定、频率较高的数据：



* 区县最新值：`rt_district_latest`

* 城市快照：`rt_city_snapshot`

* 道路排行：`rt_road_snapshot`

* 重点区域：`rt_area_snapshot`

* 城市详情：`rt_city_detail_snapshot`

Python Consumer 负责 4 类低频或业务判断较多的数据：



* 区县历史快照：`district_rank_yz`

* 道路实时路况：`traffic_road_watch`

* 扬州天气：`weather_yz`

* 扬州预测：`predict_yz`

这样划分的原因是：Flink SQL 适合做 JSON 展开、字段类型转换和固定规则写入；涉及多接口合并、特殊响应结构或低频调度的任务，用 Python 更直接。

### 5.4 存储与服务：快照 + 最新值

MySQL 中同时保留两类表：



* **快照表**：按采集周期追加，用于趋势和历史回溯；

* **最新值表**：按实体主键覆盖，用于大屏快速读取当前状态。

Redis 只缓存最新结果，不作为事实源。事实数据以 MySQL 为准，避免缓存与数据库不一致时无法追溯。

FastAPI 统一提供大屏接口，并在连接数据库时统一设置 `+08:00` 时区，避免接口时间比实际时间少 8 小时。

### 5.5 预警：按阈值评估，而不是只看当前值

预警引擎每 60 秒读取一次区域拥堵数据，将指数与阈值比较：



* 超过阈值：写入或更新 `active` 事件；

* 回落到阈值以下：将事件标记为 `recovered`。

大屏展示当前 active 事件和最近恢复记录，便于演示 “发现 — 持续 — 恢复” 的完整过程。

## 6. 运行效果

2026-12-08 进行了一轮约 1 小时的实时演示，结果如下：



| 检查项       | 结果                                    |
| --------- | ------------------------------------- |
| 采集器       | 运行约 60 分钟，按计划自动退出                     |
| Forwarder | 运行约 62 分钟，最后 `last_id=489`            |
| Flink 作业  | 5 个作业均进入 RUNNING，演示结束后统一取消            |
| 5 分钟快照    | 城市、区县、区域表在 21:50–22:45 共 12 个周期完整     |
| 区县最新值     | 6 条，最新周期 22:45                        |
| 城市详情      | 22:00、22:15、22:30、22:45 共 4 个周期完整     |
| 天气 / 预测   | 分别按约 30 分钟 / 60 分钟调度更新                |
| 数据质量      | 核心指标无 NULL、无非正数，范围合理                  |
| 预警        | 1 条 active，19 条 recovered；演示期间无新增异常告警 |

演示也暴露了一个真实缺口：`rt_road_status` 缺少 22:40 周期。原因是源接口对其中一条道路返回并发配额限制，该批次 12 条只返回 11 条，Forwarder 的 “整批无错误才发送” 规则把整批跳过了。这不是 Flink 解析失败，而是采集端错误处理策略的副作用，已记录为后续改进点。

## 7. 三个常见问题与不足



| 问题                         | 原因                                   | 解决 / 当前不足                                                                                     |
| -------------------------- | ------------------------------------ | --------------------------------------------------------------------------------------------- |
| 区县数据端到端约 21 分钟             | 源端晚约 10 分钟，再加 5 分钟窗口和 2 分钟 watermark | 新增无窗口的 `rt_district_latest`，把 Flink 额外延迟降到约 1 分钟；历史趋势仍保留窗口表                                   |
| 源接口配额限制导致整批数据缺口            | 一条道路返回并发超限，Forwarder 只发送 “整批无错误” 的数据 | 当前会缺一个周期；后续按单条记录过滤，并增加重试 / 退避                                                                 |
| Flink 与 Python 重复写入，一致性难保证 | 两套消费者职责边界不清，Kafka 为 at-least-once    | 明确 Flink 负责 5 类、Python 只保留 4 类；MySQL 用主键 upsert 去重；仍未做到端到端 exactly-once，Flink 也未开启 checkpoint |

## 8. 项目结构



```
collector/          百度交通数据采集器、SQLite 台账、Forwarder
server/             Python Consumer、FastAPI、ECharts 大屏
sql/                Flink SQL 作业与 MySQL 表结构
docs/               效果截图与数据流转示意
```

SQL 中的 `<MYSQL_PASSWORD>` 是占位符，部署时替换为本机口令，不要提交真实值。

## 9. 运行顺序（概念）

运行前先复制配置模板：`.env.example` → `.env`，`collector/config.local.example.json` → `collector/config.local.json`，再填入本机值。



1. 启动 Ubuntu 虚拟机中的 Kafka、MySQL、Redis、Flink；

2. 提交 Flink SQL 作业，启动 Python Consumer；

3. 启动 FastAPI 服务；

4. 在 Windows 主机启动采集器与 Forwarder；

5. 打开大屏，观察数据刷新与预警状态。

> 本项目为学习与作品展示用途；原始采集数据、真实密钥与生产口令不应提交到仓库。截图来自本地演示环境。