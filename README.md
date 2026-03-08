# Alpha Market Service

Go 实现的期货期权行情数据服务，对标 [tqsdk](https://doc.shinnytech.com/tqsdk/latest/) 行情服务。通过 CTP 接口接收实时行情，将 tick 和 kline 数据持久化到 DuckDB，并通过 WebSocket 向客户端推送 diff 协议格式的实时行情。

## 功能概览

- **CTP 行情采集** — 通过 [go2ctp](https://github.com/pseudocodes/go2ctp) 连接 CTP 前置，接收 DepthMarketData
- **数据持久化** — tick、1 分钟 K 线、15 分钟 K 线落地到 DuckDB
- **WebSocket 服务** — 兼容 tqsdk diff 协议，支持 `subscribe_quote`、`set_chart` 订阅
- **实时 K 线推送** — 每个 tick 更新 open bar 并推送；bar close 时同时推送 closed bar + newborn bar
- **任意周期 K 线** — 基于存储的 tick / 1m / 15m 数据聚合任意 duration 的 K 线
- **两级合约体系** — Tier1 配置合约（tick + kline 全量）；Tier2 动态合约（仅 quote）
- **数据导入工具** — `mdimport` 支持 CSV/Parquet 导入、K 线生成、数据查询

## 项目结构

```
alpha-market-service/
├── cmd/
│   ├── mdgateway/          # 行情网关主程序
│   └── mdimport/           # 数据导入与查询工具
├── config/
│   ├── config.go           # 配置结构体与加载逻辑
│   └── example.toml        # 示例配置
├── pkg/
│   ├── collector/          # CTP 采集模块（Module A）
│   │   ├── collector.go    # 采集器主逻辑
│   │   ├── converter.go    # CTP → Quote/Tick 转换、TickDeriver
│   │   ├── kline_builder.go# 1m/15m K 线实时聚合
│   │   ├── spi_callback.go # CTP SPI 回调
│   │   └── symbol_registry.go # 合约注册与 Tier 管理
│   ├── server/             # WebSocket 服务模块（Module B）
│   │   ├── server.go       # 事件分发、订阅处理、K 线推送
│   │   ├── session.go      # WebSocket 会话管理
│   │   └── diff_engine.go  # JSON diff 引擎
│   ├── storage/            # DuckDB 存储层
│   │   ├── duckdb_store.go # 连接管理、批量写入、checkpoint
│   │   ├── schema.go       # 表结构定义
│   │   ├── query.go        # 查询与 K 线聚合
│   │   ├── importer.go     # 数据导入逻辑
│   │   └── tick_ring_buffer.go # 内存 tick 环形缓冲
│   ├── model/              # 数据模型与事件定义
│   └── logger/             # zap 日志封装
└── scripts/                # Python 客户端 demo
```

## 快速开始

### 前置条件

- Go 1.24+
- CTP 动态库（`.so` / `.dylib`），参见 [go2ctp](https://github.com/pseudocodes/go2ctp)
- Python 3.8+（运行 demo 脚本需要 `pip install websockets>=8.1`）

### 编译

```bash
make build       # 编译 mdgateway
make build-import # 编译 mdimport
make build-all   # 编译全部
```

### 配置

复制示例配置并修改：

```bash
cp config/example.toml config/local.toml
```

关键配置项：

```toml
[collector.ctp]
front_addr = "tcp://180.168.146.187:10212"  # CTP 行情前置地址
broker_id  = "9999"
user_id    = "your_user"
password   = "your_pass"
lib_path   = "../go2ctp/ctp_dyn/lib"        # CTP 动态库路径

[collector]
symbols = ["SHFE.rb2610", "SHFE.au2506"]    # 订阅合约列表

[collector.persistence]
enabled = true                               # 是否持久化到 DuckDB

[collector.duckdb]
path = "./data/market.duckdb"

[server]
listen_addr = ":7799"                        # WebSocket 监听地址
```

### 运行

```bash
# 使用默认配置
make run

# 指定配置文件
./bin/mdgateway -config config/local.toml

# 调整日志级别
./bin/mdgateway -config config/local.toml -log-level debug
```

启动后，`mdgateway` 会：
1. 连接 CTP 前置并登录
2. 订阅配置的合约行情
3. 将 tick/kline 数据写入 DuckDB
4. 在 `:7799` 启动 WebSocket 服务等待客户端连接

## WebSocket 协议

兼容 tqsdk diff 协议。连接建立后服务端主动下发：

```json
{"aid": "rsp_login", "account_id": "", "session_id": "s1"}
```

### subscribe_quote — 订阅实时报价

```json
{"aid": "subscribe_quote", "ins_list": "SHFE.rb2610,SHFE.au2506"}
```

服务端推送 `rtn_data`，仅包含变化的字段（diff）：

```json
{
  "aid": "rtn_data",
  "data": [{"quotes": {"SHFE.rb2610": {"last_price": 3055.0, "volume": 12345}}}]
}
```

### set_chart — 订阅 K 线 / Tick 序列

```json
{"aid": "set_chart", "chart_id": "myChart", "ins_list": "SHFE.rb2610", "duration": 60000000000, "view_width": 200}
```

- `duration`：纳秒。60000000000 = 1 分钟 K 线，0 = tick 序列
- `view_width`：请求的数据条数

服务端推送历史快照 + 实时更新。open bar 在每个 tick 到达时更新推送；bar close 时同时推送 closed bar 和 newborn bar。

取消订阅：

```json
{"aid": "set_chart", "chart_id": "myChart", "ins_list": ""}
```

## 数据导入工具 (mdimport)

详细用法参见 [`cmd/mdimport/README.md`](cmd/mdimport/README.md)。

```bash
# 导入 tick CSV 并生成 K 线
./bin/mdimport -db ./data/market.duckdb import ticks.csv SHFE.rb2610

# 查看已有合约
./bin/mdimport -db ./data/market.duckdb list

# 查看表结构
./bin/mdimport -db ./data/market.duckdb tables

# 查询最近 5 条 tick
./bin/mdimport -db ./data/market.duckdb tail ticks SHFE.rb2610 5

# 执行任意 SQL
./bin/mdimport -db ./data/market.duckdb query "SELECT count(*) FROM ticks WHERE symbol='SHFE.rb2610'"
```

> 注意：当 `mdgateway` 正在运行时，`mdimport` 会自动复制数据库快照以只读方式打开，避免锁冲突。

## Python 客户端 Demo

```bash
cd scripts/

# 订阅实时报价
python demo_subscribe_quote.py --symbols SHFE.rb2610,SHFE.au2506

# 订阅 1 分钟 K 线
python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 60

# 订阅 tick 序列
python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 0

# 协议调试探针
python probe_set_chart.py --symbol SHFE.rb2610 --duration 60 --output probe.jsonl
```

## Makefile 目标

| 命令 | 说明 |
|------|------|
| `make build` | 编译 `bin/mdgateway` |
| `make build-import` | 编译 `bin/mdimport` |
| `make build-all` | 编译全部二进制 |
| `make run` | 编译并运行 mdgateway |
| `make tidy` | 执行 `go mod tidy` |
| `make test` | 运行单元测试 |
| `make clean` | 清理 `bin/` 和 `data/` |

## 技术栈

| 组件 | 技术选型 |
|------|---------|
| CTP 封装 | [go2ctp](https://github.com/pseudocodes/go2ctp) |
| 数据存储 | [DuckDB](https://duckdb.org/) via [duckdb-go](https://github.com/duckdb/duckdb-go) |
| WebSocket | [gorilla/websocket](https://github.com/gorilla/websocket) |
| 配置管理 | [viper](https://github.com/spf13/viper) (TOML / JSON) |
| 日志 | [zap](https://github.com/uber-go/zap) |

## 架构说明


核心架构为 Collector / Server 双模块单进程设计：

- **Collector**（Module A）：连接 CTP，接收行情，派生 TickHigh/TickLow，聚合 1m/15m K 线，写入 DuckDB，通过 Go channel 向 Server 推送实时事件
- **Server**（Module B）：管理 WebSocket 会话，处理订阅请求，维护 per-subscription 的 open bar 状态，通过 diff 引擎计算增量推送

### 整体架构

```mermaid
graph TB
    subgraph External
        CTP["CTP 行情前置"]
        Client["WebSocket 客户端<br/>(tqsdk / Python demo)"]
    end

    subgraph "alpha-market-service (单进程)"
        subgraph "Collector (Module A)"
            SPI["SPI Callback"]
            Conv["Converter<br/>CTP → Quote/Tick"]
            Deriver["TickDeriver<br/>派生 TickHigh/TickLow"]
            KB["KlineBuilder<br/>1m / 15m 聚合"]
            BW["BatchWriter"]
        end

        CH["Go Channel<br/>realtime events"]

        subgraph "Server (Module B)"
            WS["WebSocket Handler"]
            ER["Event Router"]
            DE["Diff Engine"]
            OB["Open Bar Tracker<br/>per-subscription"]
        end

        subgraph "Storage"
            DB[("DuckDB<br/>ticks / klines_1m / klines_15m")]
            RB["Ring Buffer<br/>内存 tick 缓存"]
        end
    end

    CTP -->|DepthMarketData| SPI
    SPI --> Conv
    Conv --> Deriver
    Deriver --> KB
    KB -->|closed bars| BW
    Deriver -->|tick| BW
    BW -->|batch insert| DB
    Deriver -->|tick 环形缓存| RB

    Conv -->|QuoteUpdateEvent| CH
    Deriver -->|TickEvent| CH
    KB -->|Kline1mCloseEvent<br/>Kline15mCloseEvent| CH

    CH --> ER
    ER -->|quote diff| DE
    ER -->|tick → open bar 更新| OB
    DE -->|增量 JSON| WS
    OB -->|kline push| WS
    DB -->|历史查询| WS
    RB -->|recent ticks| WS
    WS <-->|diff 协议| Client
```

### 实时 K 线推送流程

```mermaid
sequenceDiagram
    participant CTP
    participant Collector
    participant Server
    participant Client

    Note over Client,Server: 连接建立
    Server->>Client: rsp_login

    Client->>Server: set_chart (symbol, duration, view_width)
    Server->>Server: 从 DuckDB 加载历史 K 线
    Server->>Client: 历史快照 + charts 元数据

    loop 每个 Tick
        CTP->>Collector: DepthMarketData
        Collector->>Collector: 转换 → Tick → TickDeriver
        Collector->>Server: TickEvent (via channel)

        alt 同一个 bar 时间窗
            Server->>Server: 更新 open bar (OHLCV)
            Server->>Client: 推送更新 (同一 bar ID)
        else 跨入新 bar 时间窗
            Server->>Server: 定格 closed bar
            Server->>Server: 创建 newborn bar<br/>(OHLC=prev close, vol=0)
            Server->>Client: 推送 closed bar + newborn bar
            Server->>Server: 将 tick 合并到 newborn bar
            Server->>Client: 推送更新后的 newborn bar
        end
    end

    Client->>Server: set_chart (chart_id, ins_list="")
    Note over Client,Server: 取消订阅
```

### 两级合约体系

```mermaid
graph LR
    subgraph "Tier 1 — 配置合约"
        T1Q["subscribe_quote ✓"]
        T1K["set_chart (kline) ✓"]
        T1T["set_chart (tick) ✓"]
        T1P["DuckDB 持久化 ✓"]
    end

    subgraph "Tier 2 — 动态合约"
        T2Q["subscribe_quote ✓"]
        T2K["set_chart (kline) ✗"]
        T2T["set_chart (tick) ✗"]
        T2P["DuckDB 持久化 ✗"]
    end

    cfg["config.toml<br/>symbols 列表"] --> T1Q
    dyn["客户端请求<br/>未配置合约"] --> T2Q
```

## 免责声明
本项目明确拒绝对产品做任何明示或暗示的担保。由于软件系统开发本身的复杂性，无法保证本项目完全没有错误。如选择使用本项目表示您同意错误和/或遗漏的存在，在任何情况下本项目对于直接、间接、特殊的、偶然的、或间接产生的、使用或无法使用本项目进行交易和投资造成的盈亏、直接或间接引起的赔偿、损失、债务或是任何交易中止均不承担责任和义务
