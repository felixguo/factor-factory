# Factor Factory — 设计文档

**日期**：2026-04-10  
**状态**：待实现

---

## 概述

Factor Factory 是量化系统 compute-layer 的因子管理平台，向上游提供统一的因子查询接口，向下游（decision-layer）输出结构化因子值。

核心设计目标：
- 统一 API，调用方不感知线上/回测差异
- 因子定义持久化在 DB，支持热加载，无需重启服务
- DAG 自动解析因子间依赖，保证执行顺序正确
- 线上模式优先低延迟（预计算缓存），回测模式优先吞吐量（向量化批量）

---

## 对外接口

```python
# serve/api.py
def get_factors(
    symbols: list[str],
    factors: list[str],
    ts: datetime,
    mode: Literal["live", "backtest"] = "live",
    end_ts: datetime | None = None,   # 回测模式必填
) -> pd.DataFrame
```

- **线上模式**：返回 `DataFrame`，`index=symbol`，`columns=factor_name`
- **回测模式**：返回 `DataFrame`，`MultiIndex=(symbol, ts)`，`columns=factor_name`
- 计算失败的因子列填 `NaN`，响应附带 `errors` 字段

---

## 整体架构

```
调用方
  → serve/api.py（判断模式）
       ↓ live              ↓ backtest
  serve/live.py       serve/backtest.py
       ↓                    ↓
       └──── executor/engine.py（共享）────┘
                    ↓
             dag.py（解析依赖）
                    ↓
      按拓扑顺序执行各因子节点
                    ↓
          executor/context.py
          （数据读取 + 中间结果缓存）
```

---

## 模块结构

```
factor-factory/
├── registry/
│   ├── factor_base.py     # 因子基类，所有插件因子继承此类
│   ├── store.py           # DB 读写：因子定义的增删改查
│   ├── loader.py          # 从 DB 加载因子（config 解析 + plugin exec）
│   ├── dag.py             # 构建全局 DAG，增量更新，拓扑排序
│   └── watcher.py         # 热加载 watcher，轮询 DB 变更
│
├── executor/
│   ├── engine.py          # 执行入口
│   ├── context.py         # 执行上下文：数据读取、中间结果 memo 缓存
│   └── strategies/
│       ├── point_in_time.py   # 线上策略：单时间点执行
│       └── vectorized.py      # 回测策略：时间范围批量执行
│
├── serve/
│   ├── api.py             # 统一对外接口
│   ├── live.py            # 线上 facade：缓存读取 + executor fallback
│   └── backtest.py        # 回测 facade：直接调 executor
│
├── scheduler/
│   └── precompute.py      # 定时/信号触发全市场因子预计算
│
├── factors/
│   ├── config/            # YAML 配置因子（本地开发/seed 用）
│   └── plugins/           # Python 插件因子（本地开发/seed 用）
│
├── frontend/                  # React 管理前端
│   ├── src/
│   │   ├── pages/             # 列表、详情、编辑、调度、状态页
│   │   ├── components/        # 共享组件（DAG 图、代码编辑器等）
│   │   └── api/               # 管理 API 调用层
│   └── package.json
│
└── tests/
    ├── unit/
    ├── integration/
    └── fixtures/
```

---

## 因子定义

### DB 表结构

```sql
CREATE TABLE factors (
    name        VARCHAR PRIMARY KEY,
    type        VARCHAR,       -- 'config' | 'plugin'
    definition  TEXT,          -- YAML 内容 或 Python 源码
    depends_on  JSON,          -- ["ma_20", "volatility_20"]
    granularity VARCHAR,       -- 'daily' | 'minute' | 'tick'
    schedule    VARCHAR,       -- cron 表达式，预计算调度用，可为空
    enabled     BOOLEAN DEFAULT TRUE,
    version     INT DEFAULT 1,
    updated_at  TIMESTAMP
);
```

### Config 类型（YAML，参数化公式）

```yaml
factors:
  - name: ma_20
    type: moving_average
    params:
      window: 20
      field: close
    depends_on: []
    data_sources:
      - name: ohlcv
        source: clickhouse
        query: |
          SELECT symbol, ts, close
          FROM market_data
          WHERE symbol IN {{ symbols }}
            AND ts >= {{ start_ts }}
            AND ts <= {{ ts }}
          ORDER BY symbol, ts

  - name: vol_adjusted_momentum
    type: ratio
    params:
      numerator: price_momentum
      denominator: volatility_20
    depends_on: [price_momentum, volatility_20]
    # 纯因子组合，不需要查原始数据，无 data_sources
```

`data_sources` 是可选字段，纯依赖其他因子的复合因子不需要声明。模板变量使用 `{{ }}` 语法，执行时由 Context 注入 `symbols`、`ts`、`start_ts` 等标准参数。

### Plugin 类型（Python，自定义逻辑）

```python
from registry.factor_base import FactorBase
import pandas as pd

class NewsSentimentFactor(FactorBase):
    name = "news_sentiment"
    depends_on = ["ma_20"]
    granularity = "minute"

    # 内联查询模板，与 YAML config 因子保持一致的声明方式
    data_sources = {
        "news": {
            "source": "elasticsearch",
            "query": {
                "index": "notifications-*",
                "filter": {
                    "symbols": "{{ symbols }}",
                    "time_range": ["{{ start_ts }}", "{{ ts }}"]
                }
            }
        }
    }

    def compute(self, symbols: list[str], ts: datetime, ctx) -> pd.Series:
        # ctx 自动按模板查询，调用方只需指定 data_source 名称
        raw_news = ctx.get_data("news", symbols, ts)
        ma = ctx.get_factor("ma_20", symbols, ts)
        # 自定义逻辑
        return pd.Series(result, index=symbols)

    # 可选 override，实现向量化回测优化
    def compute_range(self, symbols, ts_range, ctx) -> pd.DataFrame:
        ...
```

基类提供默认的 `compute_range` 实现（对 `compute` 逐时间点循环），复杂因子可 override 做向量化优化。

本地 `factors/config/` 和 `factors/plugins/` 目录作为开发调试入口，启动时可 seed 进 DB，运行时统一以 DB 为准。

---

## 热加载

`registry/watcher.py` 定期轮询 DB，检测 `updated_at > last_check` 的记录：

1. 对变更的 `config` 因子重新解析 YAML
2. 对变更的 `plugin` 因子在沙盒中试执行（用 `tests/fixtures/mock_factors/` 中的 fixture 数据），失败则拒绝加载，保持旧版本运行
3. 重建受影响的 DAG 子图
4. 新 DAG 就绪后原子切换，进行中的请求用旧版本完成

---

## DAG Executor

### 执行上下文（Context）

每次请求创建一个 Context 实例，生命周期与请求相同：

```python
ctx.get_data(source_name, symbols, ts)    # 按因子声明的模板查询原始数据
ctx.get_factor(factor_name, symbols, ts)  # 读已算好的上游因子（memo 缓存）
```

`ctx.get_data()` 的执行过程：
1. 从当前因子定义的 `data_sources` 中找到 `source_name` 对应的模板
2. 将 `symbols`、`ts`、`start_ts` 等标准变量渲染进模板
3. 按 `source` 字段路由到对应的数据源适配器（ClickHouse / Elasticsearch / 其他）
4. 执行查询，结果 memo 缓存（同一请求内相同参数不重复查询）

### 执行流程

```
engine.run(symbols, factors, ts, mode)
  → dag.resolve(factors)           # 展开所有依赖，拓扑排序
  → for each node in sorted order:
      if node in ctx.memo: skip
      strategy.execute(node, symbols, ts, ctx)
      ctx.memo[node] = result
  → 收集 requested factors 的结果
  → 返回 DataFrame
```

### 错误隔离

- 单个因子节点抛出异常 → 标记为 `failed`，结果列填 `NaN`
- 依赖该节点的所有下游节点自动跳过（也标记 `failed`）
- 无依赖关系的其他节点继续正常执行
- 响应中附带 `errors: {factor_name: error_message}` 字段

---

## Serve 层

### 线上 Facade（`serve/live.py`）

缓存 key：`{factor_name}:{symbol}:{ts.floor(factor.granularity)}`

```
接收请求
  → 查缓存
  → 全命中：直接返回
  → 部分 miss：对 miss 因子调 executor（point_in_time 策略），结果写缓存
  → 合并返回
```

缓存实现先用内存 dict + TTL，接口设计为可替换（后续接入 Redis 等）。

### 回测 Facade（`serve/backtest.py`）

直接调 executor（vectorized 策略），不走缓存，不写缓存。

### 预计算调度（`scheduler/precompute.py`）

调度规则存于 `factors` 表的 `schedule` 字段（cron 表达式）。热加载时一并更新。

触发后：拉取全市场股票列表 → 调 executor 批量计算当日截面 → 写入缓存。

也支持外部信号触发（如 data-fetcher 写完数据后通知）。

---

## 测试策略

```
tests/
├── unit/
│   ├── test_dag.py              # 依赖解析、循环依赖检测、拓扑排序
│   ├── test_loader.py           # YAML 解析、plugin exec、热加载
│   └── test_executor.py         # point_in_time / vectorized 两条路径
├── integration/
│   ├── test_live_facade.py      # 缓存命中/miss 流程
│   └── test_backtest_facade.py  # 时间范围批量执行
└── fixtures/
    └── mock_factors/            # 测试用简单因子，不依赖真实数据源
```

`Context` 的 `get_data` / `get_factor` 接口支持注入 mock，单元测试不依赖真实 ClickHouse 连接。

---

## 管理前端

### 技术栈

- **框架**：React + TypeScript
- **样式**：Tailwind CSS + shadcn/ui（小清新风格，高可定制）
- **代码编辑器**：Monaco Editor（在线编辑 Python / YAML）
- **DAG 可视化**：React Flow
- **构建工具**：Vite

前端独立目录 `frontend/`，通过 HTTP 调用后端 管理 API（与 `serve/api.py` 并列的 `serve/admin_api.py`）。

### 页面结构

**因子列表页**（默认首页）
- 表格展示所有因子：名称、类型（config/plugin）、粒度、状态（enabled/disabled）、版本、最后更新时间
- 支持按类型、粒度、状态筛选，按名称搜索
- 每行操作：查看详情、启用/禁用、跳转编辑

**因子详情页**
- 基本信息：名称、描述、类型、粒度、依赖列表
- 实现展示：只读代码块（Python 源码或 YAML），语法高亮
- 依赖关系图：用 React Flow 渲染该因子的 DAG 子图，节点可点击跳转
- 执行历史：最近 N 次预计算的时间、状态、耗时

**因子编辑页**（新增 / 编辑）
- 基本信息表单：名称、描述、类型、粒度、调度 cron
- 代码编辑器：Monaco Editor，config 类型加载 YAML schema 校验，plugin 类型提供 `FactorBase` 类型提示
- 依赖声明：多选已有因子
- 保存时后端执行沙盒验证，失败返回错误信息内联展示

**调度管理页**
- 列出所有配置了 `schedule` 的因子及其 cron 表达式
- 支持手动触发单个因子的预计算
- 展示每个因子的下次执行时间

**运行状态页**
- 当前缓存命中率（实时）
- 各因子最新一次执行状态（成功 / 失败 / 未执行）
- 失败因子的错误信息展示

### 后端管理 API（`serve/admin_api.py`）

```
GET    /api/factors              # 因子列表（支持过滤参数）
GET    /api/factors/:name        # 因子详情 + 依赖图数据
POST   /api/factors              # 新增因子
PUT    /api/factors/:name        # 更新因子定义
PATCH  /api/factors/:name/status # 启用/禁用
GET    /api/factors/:name/history# 执行历史
POST   /api/factors/:name/trigger# 手动触发预计算
GET    /api/status               # 系统运行状态
```

---

## 与系统其他层的关系

| 层 | 关系 |
|---|---|
| `access-layer/data-fetcher` | Factor Factory 的原始数据来源（ClickHouse） |
| `access-layer/Insider` | Alternative factor 的数据来源（Elasticsearch） |
| `decision-layer` | Factor Factory 的下游消费方，调用 `get_factors()` |
| `process-layer` | 不直接交互 |
