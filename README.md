# AITradingSimulator

基于 Flask + SQLite + OpenAI 兼容模型接口的多彩种 AI 预测平台，当前支持加拿大28（PC28）与竞彩足球。

## 核心能力

- 双组、杀组：由组合预测派生实际下注集合，提供命中统计、近 20/50/100 期表现及多注收益模拟。双组下注两个组合，杀组排除一个、下注其余三个；金额按每组合计算，倍投按整组盈亏推进。
- 信号导出默认保留原类型；`/api/export/predictors/<id>/signals?view=execution&include_group_plays=1` 可增加结构化双组、杀组，`/performance` 同时输出两类指标。内部键 `double_group`、`kill_group` 保留，旧“组合分组统计”“排除统计”名称统一修正。
- 高赔 ABC 的大小单双/组合模拟已与投注端退本规则对齐；中奖遇 13/14、对子、顺子、豹子退本。组合的两档共用赔率仅代表赔率相同，普通组合仍是四选一。

- 多用户登录与数据隔离
- 每个账号可创建多个预测方案
- 每个方案独立配置 `API Key`、`API URL`、模型名称、提示词、预测目标、温度、数据注入模式
- 支持 `pc28` 与 `jingcai_football` 两类彩种
- 自动轮询 `pc28.help` 官方接口同步开奖数据
- 自动轮询新浪竞彩足球接口同步待赛赛事、已赛赛果与比赛详情
- 支持方案连通性测试、提示词体检、提示词优化与立即预测
- 支持开奖/赛果回写、命中结算、统计看板与公开预测页

## 技术栈

- 后端：Python 3.9 / Flask
- 数据库：SQLite
- 前端：原生 JavaScript / ECharts
- AI 接口：OpenAI 兼容格式（DeepSeek、Gemini OpenAI-compatible、OpenAI 等）
- 数据源：
  - PC28：默认 `https://pc28.help`，当官方最近开奖接口不可用时自动回退 `https://jnd-28.vip/api/recent` 与 `https://feiji28.com/api/keno/latest`
    - 总览页对官方源的超时由 `PC28_DASHBOARD_OFFICIAL_TIMEOUT` 控制（默认 4 秒，官方接口尾延迟可达 2~3 秒）；核心接口连续失败 `PC28_DASHBOARD_OFFICIAL_FAILURE_THRESHOLD` 次才熔断 `PC28_DASHBOARD_OFFICIAL_COOLDOWN_SECONDS` 秒，`yl/yk/preview` 等辅助接口失败不触发熔断
  - 竞彩足球：新浪移动 JSON 接口为主，体彩 `webapi.sporttery.cn` 作为辅助探测/校验源

## 快速开始

### 服务器运行（推荐，scripts/run_app.sh）

```bash
bash scripts/run_app.sh start     # 后台启动（screen 会话 pc28，窗口 predictor）
bash scripts/run_app.sh status    # 状态：进程/保留期配置/最近日志
bash scripts/run_app.sh restart   # 重启
bash scripts/run_app.sh stop      # 停止
bash scripts/run_app.sh foreground   # 前台运行（调试用）
```

脚本自动创建 `.venv`、校验依赖，并**强制使用 `.venv/bin/python`**。

> ⚠️ 不要直接用系统 `python app.py` 启动：系统解释器缺少 dotenv/flask 等依赖
> 会启动失败；`/proc/<pid>/exe` 显示系统解释器只是 venv 软链的假象。
> 生产实例运行在 screen 会话 `pc28`（窗口 predictor），日志写 `pc28_predictor.log`。

数据保留期（`.env`，重启生效，详见 `.env.example`）：

- `PC28_DRAW_RETENTION_DAYS`：开奖**每期明细**保留天数（生产为 365；
  超期只归档"每日条数汇总"，每期奇偶/和值将不可恢复，请按需调大）
- `PC28_PREDICTION_RETENTION_MONTHS`：预测明细按北京时间保留的自然月数，默认 `3`，
  即当前月＋前两个月。11 月保留 9 月 1 日起的明细，12 月切换为 10 月 1 日起。
  上月底生成、对应期开奖在保留月份内的预测也保留；待结算预测继续受保护。
- `PC28_PREDICTION_RETENTION_DAYS`：仅当月数设为 `0` 时启用的旧按天数模式，默认 `60`。
  修改保留期不会恢复已经清理的逐期预测。具体边界和验收见
  [自然月保留说明](docs/calendar_month_retention.md)。

### 本地运行（手动 venv）

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python app.py
```

启动后访问：

- 首页：`http://localhost:35008`
- 加拿大28公开页：`http://localhost:35008/pc28`
- 竞彩足球公开页：`http://localhost:35008/jingcai-football`
- 登录页：`http://localhost:35008/login`
- 控制台：`http://localhost:35008/dashboard`

### Docker

```bash
docker-compose up -d --build
```

## Codex 项目级 Skill

仓库内置了一个竞彩足球数据维护 skill，路径为 `.agents/skills/jingcai-football-data/`。

- 适用场景：维护新浪/体彩竞彩数据源、字段映射、抓取策略、详情补充与预测数据流。
- 主要内容：`SKILL.md`、`references/` 数据源参考、可选的 `agents/openai.yaml` 元数据。
- 附带脚本：`.agents/skills/jingcai-football-data/scripts/probe_jingcai_source.py`
- 目的：让从 GitHub 拉取本项目的开发者，可以直接在仓库里复用这份领域知识，而不是依赖某台机器上的全局 skill 目录。

## 设计文档

- [用户自定义算法与 AI 方案设计](docs/user_algorithm_design.md)：设计 AI 聊天生成用户自定义预测算法、DSL 校验执行、回测和预测方案接入。
- [用户算法使用说明](docs/user_algorithm_usage.md)：说明如何设计算法、理解回测、识别数据质量问题和避免收益承诺误判。

### 探测脚本示例

探测新浪历史赛事列表：

```bash
.venv/bin/python .agents/skills/jingcai-football-data/scripts/probe_jingcai_source.py --provider sina --date 2026-04-04 --is-prized 1
```

探测新浪列表并附带详情接口：

```bash
.venv/bin/python .agents/skills/jingcai-football-data/scripts/probe_jingcai_source.py --provider sina --date 2026-04-04 --is-prized 1 --include-details --detail-cat footballMatchDetail --detail-cat footballMatchOddsEuro
```

探测体彩接口当前返回形态：

```bash
.venv/bin/python .agents/skills/jingcai-football-data/scripts/probe_jingcai_source.py --provider sporttery
```

## 配置项

主要配置位于 `config.py`，也可通过环境变量覆盖：

```bash
HOST=0.0.0.0
PORT=35008
DATABASE_PATH=pc28_predictor.db
AUTO_PREDICTION=True
PREDICTION_POLL_INTERVAL=20
AI_GATEWAY_CONNECT_TIMEOUT=10
AI_GATEWAY_READ_TIMEOUT=35
AI_GATEWAY_TRANSPORT_ATTEMPTS=2
AI_GATEWAY_PREFERRED_BASE_URL_TTL_SECONDS=21600
PC28_PREDICTION_CUTOFF_BUFFER_SECONDS=20
PC28_PREDICTION_MIN_REQUEST_WINDOW_SECONDS=8
PC28_API_BASE_URL=https://pc28.help
PC28_REQUEST_TIMEOUT=10
PC28_DASHBOARD_OFFICIAL_TIMEOUT=4
PC28_DASHBOARD_OFFICIAL_COOLDOWN_SECONDS=60
PC28_DASHBOARD_OFFICIAL_FAILURE_THRESHOLD=2
PC28_SYNC_HISTORY=120
PC28_JND_RECENT_URL=https://jnd-28.vip/api/recent
PC28_FEIJI_RECENT_URL=https://feiji28.com/api/keno/latest
PC28_RECENT_SOURCE_ORDER=official,jnd,feiji
PC28_PREDICTION_RETENTION_MONTHS=3
PC28_PREDICTION_RETENTION_DAYS=60
PC28_DRAW_RETENTION_DAYS=365
PC28_ARCHIVE_MAINTENANCE_INTERVAL=21600
JINGCAI_REQUEST_TIMEOUT=15
JINGCAI_DETAIL_CACHE_SECONDS=21600
JINGCAI_IDLE_INTERVAL=1800
JINGCAI_PREMATCH_INTERVAL=600
JINGCAI_NEAR_MATCH_INTERVAL=120
JINGCAI_SETTLEMENT_INTERVAL=300
JINGCAI_HISTORY_BACKFILL_ENABLED=True
JINGCAI_HISTORY_BACKFILL_INTERVAL_SECONDS=86400
JINGCAI_HISTORY_BACKFILL_LOOKBACK_DAYS=7
JINGCAI_HISTORY_BACKFILL_INCLUDE_DETAILS=True
```

PC28 历史数据默认采用“当月及前两个自然月保留预测明细，超期按方案+日期汇总后清理”的策略：

- `predictions` 只清理 `settled` / `failed` / `expired` 的老记录，`pending` 不会被误删
- `lottery_draws` 只清理未被老 `pending` 记录引用的开奖明细
- 汇总统计会保留长期命中率、总预测数和历史最长连中/连错
- 外部预测共享已采用的模型原文。首次启动新版会在单一事务内迁移旧快照，建议在维护窗口备份数据库并预留重建快照表的磁盘空间。
- 自动预测开启时，独立线程每天北京时间 19:00 检查 SQLite 空闲页。服务在 19:00–19:30 期间启动可补检，多进程共享当天检查记录。可回收空间同时达到 64 MiB 和全库 10% 时执行 `VACUUM`；窗口结束时通过 SQLite 进度回调请求中断，错过窗口顺延至次日。手动查看空间可用 `python scripts/maintenance/compact_db.py /path/to/pc28_predictor.db`，加 `--apply` 可按相同空间门槛手动整理。

Linux DO OAuth 仍然可用：

```bash
LINUXDO_CLIENT_ID=
LINUXDO_CLIENT_SECRET=
LINUXDO_REDIRECT_URI=
```

## 主要接口

### 认证

- `POST /api/auth/register`
- `POST /api/auth/login`
- `POST /api/auth/logout`
- `GET /api/auth/me`

### 数据概览

- `GET /api/pc28/overview`：当前期号、倒计时、最近开奖、遗漏与今日统计
- `GET /api/lotteries/<lottery_type>/overview`：按彩种获取概览；当前支持 `pc28` 与 `jingcai_football`
- `GET /api/health`：服务健康检查

### 预测方案

- `GET /api/predictors`
- `POST /api/predictors`
- `GET /api/predictors/<id>`
- `PUT /api/predictors/<id>`
- `DELETE /api/predictors/<id>`
- `POST /api/predictors/test`
- `POST /api/predictors/prompt-check`
- `POST /api/predictors/prompt-optimize`
- `POST /api/predictors/prompt-template`
- `GET /api/predictors/<id>/dashboard`
- `GET /api/predictors/<id>/stats`
- `GET /api/predictors/<id>/simulation`
- `POST /api/predictors/<id>/predict-now`

### 用户算法

- `GET /api/user-algorithms`
- `POST /api/user-algorithms`
- `POST /api/user-algorithms/validate`
- `POST /api/user-algorithms/dry-run`
- `POST /api/user-algorithms/backtest`
- `GET /api/user-algorithms/templates`
- `POST /api/user-algorithms/<id>/ai-adjust`
- `POST /api/user-algorithms/<id>/adjust`
- `POST /api/user-algorithms/<id>/backtest`
- `GET /api/user-algorithms/<id>/versions`
- `GET /api/user-algorithms/<id>/execution-logs`
- `GET /api/user-algorithms/<id>/version-comparison`
- `POST /api/user-algorithms/<id>/activate-version`

### 竞彩足球运营

- `POST /api/jingcai-football/history-backfill`：管理员补齐历史赛果与赔率详情
- `GET /api/jingcai-football/data-health`：管理员查看本地竞彩足球历史数据覆盖率

### 公开接口

- `GET /api/public/predictors`
- `GET /api/public/predictors/<id>`
- `GET /api/public/predictors/<id>/simulation`

### 信号导出接口

- `GET /api/export/predictors/<id>/signals?view=execution`
- `GET /api/export/predictors/<id>/signals?view=analysis`
- `GET /api/export/predictors/<id>/performance`
- `GET /api/export/consensus/pc28/signals`
- `GET /api/export/consensus/pc28/best-pair-signals`

信号接口（不含 `/performance`）返回弱 `ETag`。调用方可将它原样放入下一次
`If-None-Match` 请求头，信号内容不变时返回无响应体的 `304`。每次请求仍校验权限、
外部来源有效性与当前预测；共识响应中的请求生成时间不参与版本比较。

共识导出先检查当期字段是否全池到齐，再计算目标字段所需统计。历史缓存按数据库、
方案池、字段、窗口及已结算数据版本隔离，有容量上限，并合并相同统计的并发计算。
SQLite 触发器使结算、修正、删除立即失效；滚动窗口最早样本过期时也重新计算。
待结算预测每次重新读取，同一期晚到的 AI/外部预测无需等待缓存超时。

启动时 `Database.init_db()` 自动创建数字期号索引、历史查询联合索引和历史版本表/触发器。
部署时先更新并重启 AITradingSimulator，再更新调用方；旧调用方仍能正常读取 `200` JSON。
该优化不改变预测间隔、历史窗口、信号 ID 或出信号阈值。

## 预测流程

1. 后台线程按彩种轮询各自数据源
2. 将开奖/赛事/详情同步到本地数据库
3. 为启用中的方案生成下一期 PC28 预测或当前批次竞彩足球预测
4. 在开奖或赛果落地后回写实际结果并完成结算
5. 更新统计、看板与公开展示数据

## 说明

- 当前版本支持 **加拿大28 / PC28** 与 **竞彩足球**
- 平台负责拉取数据、组织提示词、调用模型、保存原始响应并结算结果
- “数学概率”“小六壬”“赔率 + 基本面”等方法论由方案提示词与彩种配置决定
- 竞彩足球当前默认数据源为新浪移动 JSON；体彩接口更适合作为校验或环境探测
- 所有预测仅供娱乐与研究参考，不构成收益承诺
