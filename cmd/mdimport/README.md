# mdimport — DuckDB 行情数据管理工具

`mdimport` 是 `alpha-market-service` 的命令行数据管理工具，用于向 DuckDB 导入历史 tick 数据、生成 kline、查询和浏览已存储的行情数据。

## 编译

```bash
cd alpha-market-service
make build-import
# 产出: bin/mdimport
```

## 全局参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `-db` | `./data/market.duckdb` | DuckDB 数据库文件路径 |
| `-log-level` | `info` | 日志级别 (debug/info/warn/error) |
| `-no-header` | `false` | CSV 文件无表头时使用 |

## 命令速查

### 数据导入

```bash
# 一键导入: CSV → ticks → 生成 1m/15m kline → 重建 meta
mdimport import ./data/SHFE.rb2510.csv SHFE.rb2510

# 从 Parquet 导入
mdimport import ./data/ticks.parquet CZCE.SR509

# CSV 无表头
mdimport -no-header import ./data/raw.csv DCE.m2509

# 仅导入 tick (不生成 kline)
mdimport csv ./data/ticks.csv SHFE.au2506

# 仅导入 Parquet tick
mdimport parquet ./data/ticks.parquet SHFE.au2506

# 从已有 tick 生成 1 分钟 kline
mdimport gen-k1m SHFE.rb2510

# 从已有 1m kline 生成 15 分钟 kline
mdimport gen-k15m SHFE.rb2510

# 重建某个合约的 meta
mdimport meta SHFE.rb2510

# 重建所有合约的 meta
mdimport meta
```

### 数据查询

```bash
# 列出所有有数据的合约
mdimport list

# 查看合约概览 (各表行数 + 时间范围)
mdimport info
mdimport info SHFE.rb2510

# 查看行数
mdimport count ticks SHFE.rb2510
mdimport count klines_1m SHFE.rb2510
mdimport count klines_15m SHFE.rb2510

# 查看前 10 条 tick
mdimport head ticks SHFE.rb2510

# 查看前 5 条 1m kline
mdimport head klines_1m SHFE.rb2510 5

# 查看最新 20 条 tick
mdimport tail ticks SHFE.rb2510 20

# 查看最新 10 条 15m kline
mdimport tail klines_15m CZCE.SR509

# 查看表结构
mdimport schema

# 自定义 SQL 查询
mdimport query "SELECT * FROM ticks WHERE symbol='SHFE.rb2510' ORDER BY datetime DESC LIMIT 5"

# 聚合查询: 查看每日 tick 数量
mdimport query "SELECT trading_day, COUNT(*) as cnt FROM ticks WHERE symbol='SHFE.rb2510' GROUP BY trading_day ORDER BY trading_day"

# 查看某个交易日的 1m kline
mdimport query "SELECT * FROM klines_1m WHERE symbol='SHFE.rb2510' AND trading_day='20260304'"

# 查看 tick_meta
mdimport query "SELECT * FROM tick_meta"
```

### 数据管理

```bash
# 删除某合约在 ticks 表中的所有数据
mdimport clear ticks SHFE.rb2510

# 删除某合约的 1m kline
mdimport clear klines_1m SHFE.rb2510

# 执行任意写入 SQL
mdimport sql "DELETE FROM ticks WHERE symbol='SHFE.rb2510' AND trading_day='20260301'"
```

## 使用其他数据库文件

```bash
# 指定自定义路径
mdimport -db /path/to/my_data.duckdb list

# 查看另一个数据库的内容
mdimport -db /tmp/backtest.duckdb info
```

## 数据表结构

所有表的主键均为 `(symbol, datetime)`，无 `id` 列。协议层的 `id` 由查询时 `ROW_NUMBER()` 动态生成。

| 表 | 说明 | 主键 |
|----|------|------|
| `ticks` | 原始 tick 数据 (CTP 快照) | `(symbol, datetime)` |
| `klines_1m` | 1 分钟 K 线 (从 tick 预聚合) | `(symbol, datetime)` |
| `klines_15m` | 15 分钟 K 线 (从 1m K 线聚合) | `(symbol, datetime)` |
| `tick_meta` | 合约元数据 (交易日/累计成交量) | `symbol` |

## 典型工作流

```bash
# 1. 导入历史 tick 数据
mdimport -db ./data/market.duckdb import ./raw/SHFE.rb2510.csv SHFE.rb2510

# 2. 验证导入结果
mdimport info SHFE.rb2510

# 3. 抽样检查数据
mdimport head ticks SHFE.rb2510
mdimport tail ticks SHFE.rb2510

# 4. 检查生成的 kline
mdimport head klines_1m SHFE.rb2510
mdimport tail klines_15m SHFE.rb2510

# 5. 启动行情服务 (服务自动读取已有数据)
./bin/mdgateway -config config.toml
```

## CSV 格式要求

导入 `ticks` 表时，CSV 列应与表结构一致（不含 `symbol` 列，`symbol` 由命令行参数指定）：

```
datetime,trading_day,last_price,highest_price,lowest_price,tick_high,tick_low,average,ask_price1,ask_volume1,bid_price1,bid_volume1,...,volume,amount,open_interest
1770965940000000000,20260304,3850.0,3860.0,3835.0,3850.0,3848.0,3845.5,...,50000,192500000.0,185432
```

- `datetime`: 纳秒时间戳 (int64)
- `trading_day`: 交易日字符串，如 `20260304`
- 价格字段: float64
- 量字段: int64
