# 门店订单合库台（Flask + SQLite）

门店停用独立 SQLite 订单库后，用本应用把各门店的分库（仅含**订单**、**明细**两张表）合入中心库，
客服仍可凭 **门店编码 + 原单号** 查到历史订单；合库与网页开单共用一条串行任务队列，
合库期间开单自动排队，任务页显示**实际等待时长**。

## 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| Flask 合库页，上传只含订单/明细两张表的分库 | `app/routes.py` 上传页；`app/services.py::inspect_branch` 只读打开分库，严格校验表数量、必需列、重复单号 |
| 只给与中心订单重号的旧单换号，明细随原单迁入 | `services._apply_merge_transaction`：不重号保留原号；重号换为 `原单号-门店编码`（撞号追加 `-2`）；明细按 `order_no` 跟随 |
| 有明细找不到原单时，订单/明细/单号对照均不生效 | 孤儿明细校验 + 单个 `BEGIN IMMEDIATE` 事务；失败整体 `ROLLBACK`，批次标记 `failed`（`OrphanDetailError`） |
| 合库期间仍可网页开中心订单，开单可排队，页面显示实际等待时长 | `app/queue.py` 持久化任务队列 + 单 worker FIFO 串行；`jobs` 表记录 `enqueued/started/finished` 毫秒时间；`templates/job.html` + `static/app.js` 实时计时并展示最终等待 |
| 以入库先后判定重号 | 合库时以中心库已存在 `order_no` 集合为准；在先的中心单/更早批次保留单号，后来的旧单换号 |
| 同一门店重传同一文件返回首次单号对照 | `merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256 命中即 302 回首次批次（`?reused=1`），并处理并发竞态 |
| Docker Compose 可启动 + 演示样例 | `Dockerfile`、`docker-compose.yml`、`samples/branch_*.db`（含成功、重号、孤儿失败三类样例） |
| 门店停收后拒收新文件，已登记未完批次继续合库，全部成功才可退役 | `app/intake.py` 状态机；`POST /stores/<code>/stop` 在 `BEGIN IMMEDIATE` 内登记快照；`app/routes.py` 上传路径先查哈希幂等再校验门店收件状态 |
| 上传与停收交错以“批次登记成功 / 停收生效”先后为准 | 批次登记与停收状态变更共用中心库 `BEGIN IMMEDIATE`：先提交者决定后来者被接受或拒绝；停收快照成员=生效时 queued/processing 的批次，二者继续合库 |
| 停收后重传本店已受理的同一文件回到原批次页 | 停在“哈希幂等”判断之前，`UNIQUE(store_code, file_sha256)` 命中即 302 到首次批次（`reused=1`），不登记新批次 |
| 停收批次失败 → 列出失败批次并恢复收件，供补交后再次发起 | `intake._finalize_stop`：成员全部完成后若有失败落 `restored` 且门店回到 `open`；`store_detail` 展示失败批次；补交后更晚成功的批次会覆盖较早失败，再次停收可直接退役 |
| 带原数据卷重启继续处理原停收与未完批次 | 停收状态全部落库；`JobQueue._recover_pending` 把 running 任务与停在 processing 的批次重新入队；启动时 `intake.reconcile_all_stops`，worker 空闲时兜底调和 |
| 其他门店的合库、中心开单、客服查单照常 | 停收只写本店 `store_intake`/`intake_stops`，不改动中心订单/对照；E2E 重启后验证其他门店上传、开单、查单 |
| 自测并发开单、合库失败、重传、停收交错、失败补交、重启 | `tests/`（27 个 pytest）、`scripts/selftest.py`（真实 gunicorn E2E 56 项断言，含带原库重启）、`scripts/smoke_demo.py`（样例 + 停收/补交/退役演示） |

## 目录结构

```
.
├── app/
│   ├── __init__.py        # 应用工厂、队列/种子装配
│   ├── config.py          # 环境变量配置
│   ├── db.py              # SQLite 连接（WAL / busy_timeout）与建表
│   ├── schema.sql         # 中心库表结构
│   ├── queue.py           # 持久化任务队列（单 worker、等待计时、重启恢复）
│   ├── intake.py          # 门店停收/退役状态机、失败补交、启动调和
│   ├── services.py        # 分库校验、原子合库、换号、中心开单、查单
│   ├── samplegen.py       # 演示/压测分库生成器
│   ├── seed.py            # Compose 首次启动的中心演示单
│   ├── routes.py          # 页面与 JSON API
│   ├── templates/         # 中文页面（合库/批次/查单/开单/任务/订单/停收退役）
│   └── static/            # 样式与轮询/明细编辑器脚本
├── samples/               # 随仓库分发的 4 个演示分库 + 说明
├── scripts/
│   ├── make_samples.py    # 重新生成样例 / 压测分库
│   ├── selftest.py        # 端到端自测（自动拉起 gunicorn）
│   └── smoke_demo.py      # 提交样例 + SEED_DEMO 演示路径冒烟
├── tests/                 # pytest 单元/集成测试
├── Dockerfile
├── docker-compose.yml
├── requirements.txt       # 运行依赖（Flask、gunicorn）
├── requirements-dev.txt    # 自测额外依赖（pytest、requests、PyYAML）
├── run.py                 # 本地开发入口（Flask 服务器）
└── wsgi.py                # Gunicorn 入口（容器使用）
```

## 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 中心库与上传原件持久化在宿主机 `./data`（卷挂载 `/app/data`）；
  重启容器（`docker compose restart` / 带原卷 `up -d`）会继续推进原停收与未完批次；
- 首次启动 `SEED_DEMO=1` 会写入两张中心演示单 `SO-1001`、`SO-1002`（入库在先）；
- 容器以 `gunicorn -w 1 -k gthread --threads 8` 运行，后台队列线程在同一进程内串行处理任务
  （**不要把 `WEB_CONCURRENCY` 调到 >1**，队列的 FIFO 串行与等待语义依赖单进程）。

演示步骤见 [`samples/README.md`](samples/README.md)，最短路径：

1. 首页门店编码填 `ST01`，上传 `samples/branch_store_01.db` → 批次页看到 21 单迁入、1 张换号；
2. 客服查单：门店 `ST01` + 原单号 `SO-1001` → 中心单号 `SO-1001-ST01`，明细 3 行；
3. 上传 `samples/branch_bad_orphan.db`（门店 `ST03`）→ 批次失败，提示孤儿明细，查单为空；
4. 再次上传 `branch_store_01.db` → 直接回到首次批次 `#1`，提示“首次记录·重复上传”；
5. 在“中心开单”提交订单，任务页实时跳动等待秒数，完成后显示实际等待（排队+处理）。
6. 打开“门店停收/退役”：对 `ST03` 发起停收 → 因失败批次恢复收件并列出失败批次；
   补传 `samples/branch_store_03_fixed.db` → 成功；再次发起停收 → 显示可退役 → 确认退役；
   退役后再传该文件仍回到原批次页，新文件被拒。
7. 重演上传与停收交错：在大文件合库进行中发起停收（或先停收再上传），页面会按谁先提交给出结果。

停止：`docker compose down`（数据保留在 `./data`；如需重置删除 `./data` 后重新启动）。
带原数据卷重启：`docker compose restart web`，原停收与未完批次会继续处理。

## 方式二：本地运行

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# 可选：生成样例（仓库已附带 samples/*.db，跳过亦可）
python scripts/make_samples.py
# 带演示种子启动（与 Compose 等价）
SEED_DEMO=1 python run.py
# 打开 http://127.0.0.1:5000
```

生产式本地启动（与容器同一入口）：

```bash
CENTRAL_DB=./data/central.db UPLOAD_DIR=./data/uploads SEED_DEMO=1 \
  gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app
```

### 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CENTRAL_DB` | `data/central.db` | 中心 SQLite 库路径 |
| `UPLOAD_DIR` | `data/uploads` | 上传分库保存目录 |
| `MAX_UPLOAD_MB` | `64` | 上传大小上限 |
| `SEED_DEMO` | `0` | 启动时若中心库为空则写入 SO-1001/SO-1002 演示单 |
| `RUN_QUEUE_WORKER` | `1` | 是否启动后台队列线程（测试可关，手动 `queue.drain()`） |
| `ORDER_NO_PREFIX` | `C` | 自动中心单号前缀（`C + yyyymmdd + 6 位序列`） |
| `SECRET_KEY` | 内置开发值 | 生产请覆盖 |

## 分库文件约定

上传的分库必须是 SQLite，且**用户表恰好为两张**（`sqlite_` 内部表不计）：

- 订单表：默认识别 `orders`（兼容 `order`、`订单`）；必须有单号列 `order_no`
  （兼容 `order_number/order_sn/bill_no/单号` 等）；
- 明细表：默认识别 `order_items`（兼容 `order_item/items/order_details/明细`）；
  必须有关联原单号列 `order_no`；
- 可选列自动映射：门店、客户、电话、金额、状态、下单时间、备注，以及明细的行号/SKU/品名/数量/单价/金额。
  金额缺省时按 `数量×单价` 计算。

仓库样例使用标准列名，可作为制作分库的模板。

## 页面与 JSON API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /` | 合库上传页 + 最近批次 + 队列计数 |
| `POST /merge/upload` | multipart 上传（`store_code`、`store_name`、`branch_file`），302 到批次页 |
| `GET /batches/<id>` | 批次状态、统计、单号对照分页/搜索 |
| `GET /batches/<id>/status` | 批次状态 JSON（前端轮询） |
| `GET /lookup?store_code=&original_no=` | 客服查单页（含明细） |
| `GET /api/lookup?store_code=&original_no=` | 查单 JSON，未命中 404 |
| `GET /orders` / `GET /orders/new` / `POST /orders` | 中心订单列表 / 开单表单 / 提交入队 |
| `GET /orders/<id>` | 订单详情（含对照信息与明细） |
| `GET /jobs/<uuid>` / `GET /jobs/<uuid>/status` | 排队任务页 / 状态与等待时长 JSON |
| `GET /api/queue` / `GET /api/health` | 队列计数 / 健康检查（含 worker 存活） |
| `GET /stores` | 门店停收/退役总览（按状态、最近停收筛选） |
| `GET /stores/<store_code>` | 门店详情：停收快照成员、失败补交清单、全部批次 |
| `POST /stores/<store_code>/stop` | 发起停收（拒收新文件；登记时未完成批次继续合库） |
| `POST /stores/<store_code>/retire` | 确认退役（仅“可退役”状态允许） |
| `GET /stores/<store_code>/status` | 门店状态 JSON（停收页轮询） |

## 并发与一致性设计要点

- 中心库启用 **WAL + `busy_timeout=60s`**；所有重写入都经单 worker 串行执行，
  合库是一个 `BEGIN IMMEDIATE` 大事务，开单也是独立短事务。
- 上传请求线程只做保存、哈希、批次/任务行写入（短事务）；合库期间并发开单的任务行可正常提交，
  任务在 FIFO 队列中等待，`queue_wait_ms`（开始−提交）与 `total_wait_ms`（完成−提交）如实记录。
- 任务状态持久化在 `jobs` 表；进程重启时残留 `running` 重置为 `queued`、停在 `processing`
  的合库批次重新入队并完整重跑（合库/开单均事务化，重跑安全）；任务领取带 `status='queued'`
  条件原子更新。重复调度已终态批次时直接返回，不会重复迁入。
- 批次登记与 `merge` 任务行在**同一个** `BEGIN IMMEDIATE` 事务内写入，同时校验门店收件状态；
  停收/退役状态变更也走同一把锁，因此“上传 vs 停收”的先后由事务提交顺序决定，不存在半登记状态。
- 重号判定集合在合库事务开始时快照中心全部 `order_no`，事务内把本批已分配号也加入集合，
  保证批内不撞号；换号生成器对 `原号-门店` 再撞号追加 `-2/-3`。

## 自测

```bash
pip install -r requirements-dev.txt

# 1) 单元/集成测试（27 项：换号、孤儿回滚、重传幂等、并发入队、停收状态机与交错、
#    失败补交、带原库重启恢复等）
python -m pytest tests/

# 2) 端到端自测：自动用 gunicorn 拉起真实服务并在同一数据目录上重启，56 项断言
#    （并发 12 单 + 3 万单合库重叠、失败回滚、重传幂等、停收/上传交错、失败补交、
#     重启续跑、其他门店照常、完整性）
python scripts/selftest.py

# 3) 随仓库样例 + SEED_DEMO 演示路径冒烟（含停收→恢复→补交→退役）
python scripts/smoke_demo.py
```

实测结果与未完成项见 [`DELIVERY.md`](DELIVERY.md)。
