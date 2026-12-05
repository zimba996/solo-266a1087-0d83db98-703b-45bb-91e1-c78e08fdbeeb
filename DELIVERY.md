# 交付说明：门店订单合库台

> 任务：门店停用独立 SQLite 订单库后，用 Flask 做合库页，上传仅含订单/明细两张表的分库；
> 只给与中心重号的旧单换号、明细随原单迁入；孤儿明细整批不生效；合库期间可网页开单且可排队、
> 页面显示实际等待时长；按入库先后判定重号；同店同文件重传返回首次对照；提供 Docker Compose
> 与演示样例。
> 追加：门店交完最后一份分库后可在网页发起停收；上传与停收交错以“批次登记成功 / 停收生效”的
> 先后为准；停收后拒收新文件，已受理同一文件重传仍回原批次页；停收时已登记未完成批次继续合库，
> 全部成功才可退役；有失败则列出失败批次并恢复收件，供补交后再次发起；带原数据卷重启继续处理；
> 其他门店合库、中心开单、客服查单照常。

## 一、实现内容

### 1. 应用与页面（Flask + 原生 SQLite + 少量原生 JS，无外部 CDN 依赖）

- `app/routes.py`：合库上传页 `/`、批次页 `/batches/<id>`（统计 + 对照表分页/搜索 + 轮询 JSON）、
  客服查单页 `/lookup` 与 JSON `/api/lookup`、中心开单页 `/orders/new` 与提交 `POST /orders`、
  任务页 `/jobs/<uuid>`（实时计时）、订单列表/详情、`/api/health`、`/api/queue`、友好 404/413 页。
- `app/templates/`（9 个中文模板）+ `app/static/style.css`、`app/static/app.js`
  （明细行动态增删与合计、任务/批次状态轮询、等待秒数实时跳动与终态实际时长）。

### 2. 合库核心规则（`app/services.py`）

- **严格分库校验** `inspect_branch`：以 `mode=ro` 只读打开上传文件；识别 `orders`/`order_items`
  （兼容 `order/订单`、`items/order_details/明细` 等别名与常见列名）；要求用户表恰好两张
  （多出表拒绝）、必需单号/关联列存在、订单内原单号唯一；
  做**孤儿明细检查**：任一明细的 `order_no` 不在订单原单号集合中即抛 `OrphanDetailError`，
  并列出缺失单号与数量。非 SQLite 文件给友好 schema 错误。
- **原子合库** `run_merge`：校验全部在事务外完成；写入在单个 `BEGIN IMMEDIATE` 事务内完成
  （订单 → 明细 → 单号对照 → 批次统计），任何异常 `ROLLBACK`，订单/明细/对照三类数据均不生效；
  批次自身状态落为 `failed` 并记录 `error_kind` 与中文原因。
- **重号换号**：事务开始时快照中心全部 `order_no`；遍历分库订单（文件顺序）：
  - 原号不与中心（含本批已分配）撞号 → **保留原号**作为中心单号；
  - 撞号 → 换为 `原单号-门店编码`，仍撞则追加 `-2/-3`；
  - 每张迁入单（含未换号）都写一条 `number_mappings(store_code, original_order_no → central_order_no)`，
    这是客服“门店+原单号”查单的依据；明细按 `order_no` 分组随单插入。
- **入库先后**：重号判定只认合库时刻中心库已提交的单号；网页先开的中心单、更早成功批次的单号
  在先保留，后来的旧单换号。网页显式指定已存在单号开单会失败回滚并提示“已存在（更早入库）”，
  留空则按 `C+yyyyMMdd+6 位序列` 自动生成。
- **幂等重传**：`merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256，
  同门店同字节文件直接 302 到**首次批次**并带 `?reused=1`，页面显示“首次记录·重复上传”；
  并发重传撞唯一约束时回查首次批次跳转；重复上传的临时文件会清理。
- 额外稳健性：同一门店同一原单若已被更早的**不同文件**批次迁入，按入库在先跳过并计
  `skipped_existing`，不产生重复对照。

### 3. 排队与实际等待（`app/queue.py`）

- `jobs` 表持久化任务（`create_order` / `merge`），提交即落库；单 worker 线程按 FIFO 串行执行，
  与合库大事务天然互斥，SQLite 写路径无锁竞争报错（WAL + `busy_timeout=60s`）。
- 记录 `enqueued_ms/started_ms/finished_ms` 与 `queue_wait_ms`（排队）、`process_ms`（处理）、
  `total_wait_ms`（提交→完成，即页面展示的“实际等待时长”）；任务页 JS 在终态前按提交时间戳
  每 100ms 刷新计时，终态显示实测秒数与排队/处理分解。
- 任务领取用 `UPDATE ... WHERE status='queued'` 原子占位；进程重启把残留 `running` 重置为
  `queued` 并恢复队列（合库/开单均事务化，重跑安全）。

### 4. 门店停收 / 退役（`app/intake.py` + 门店页面）

- **状态机**：`store_intake.status` 取 `open / stopping / retirable / retired`；每次发起停收生成
  `intake_stops` 档案，快照 `intake_stop_batches` 记录“停收生效时已登记且 queued/processing”的批次。
  停收后本店 `create_batch` 在锁内被拒；退役只在 `retirable` 状态允许。
- **上传与停收交错**：批次登记 + `merge` 任务行 + 门店收件状态校验在同一个 `BEGIN IMMEDIATE`
  事务内完成，发起停收/确认退役也走同一把中心库写锁。若批次登记先提交，停收快照必然看见该批次
  并等待它合库；若停收先提交，上传看到非 `open` 状态即被拒，临时文件清理且不留批次。没有“已登记
  却没有任务”或“停收前登记却被拒”的半状态。
- **重传语义**：上传先算 SHA-256，同店同文件命中 `UNIQUE(store_code, file_sha256)` 即 302 回首次
  批次（`reused=1`）。该路径不登记新批次，因此停收/退役后重传已受理文件仍回原批次页；新字节的文件
  在停收后一律拒绝。
- **判定**：成员批次全部终态后，若存在“尚未被更晚成功批次覆盖”的失败 → 本次停收 `restored`
  且门店回到 `open`（页面列出失败批次，供补交）；否则 → `retirable`，页面出现“确认退役”。
  补交后更晚成功的批次视为覆盖较早失败，再次发起停收可直接可退役。
- **重启**：停收/退役状态全部落库；`JobQueue._recover_pending` 把 `running` 任务与停在
  `processing` 的合库批次重新入队；启动时 `intake.reconcile_all_stops` 推进原 `waiting` 停收，
  worker 空闲时兜底调和（覆盖“批次终态与停收登记恰好交错”的竞态）。带原 `./data` 卷重启即可续跑。
- **页面**：`/stores` 总览、`/stores/<code>` 详情（停收快照、成员批次、失败补交清单、操作按钮、
  等待中自动刷新）、`GET /stores/<code>/status` 轮询 JSON；`/` 与批次页提供入口和状态卡片。

### 5. 部署与样例

- `Dockerfile`（python:3.12-slim，安装 requirements，CMD 即自测所用的
  `gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app`）；
- `docker-compose.yml`（端口 8000、`./data:/app/data` 持久化、`SEED_DEMO=1`、健康检查、
  `restart: unless-stopped`）；
- `samples/` 四个随仓库分发的分库（由 `app/samplegen.py` + `scripts/make_samples.py` 确定性生成）：
  `branch_store_01.db`（ST01，21 单/37 明细，含与种子中心单重号的 `SO-1001`）、
  `branch_store_02.db`（ST02，16 单/37 明细，含 `SO-1002`）、
  `branch_bad_orphan.db`（ST03，3 单 7 明细，含孤儿单号 `ST03-GHOST-9`）；
  `branch_store_03_fixed.db`（ST03 修正孤儿后的补交文件，3 单 5 明细）；
  另有 `samples/README.md` 演示脚本。
- 自测资产：`tests/`（27 个 pytest）、`scripts/selftest.py`（自动拉起 gunicorn 并在同一数据目录重启的 56 项 E2E）、
  `scripts/smoke_demo.py`（提交样例 + 种子演示路径冒烟）、`requirements-dev.txt`。

## 二、改动核对（交付前自查）

- 全部 Python 代码通过 `python -m compileall app scripts tests run.py wsgi.py`；
  新增/改动文件通过 `ruff check app scripts tests run.py wsgi.py`（**All checks passed!**）；
- 路由/模板/静态资源经测试客户端与真实 HTTP 双重渲染验证（9 个页面均 200，未知任务/订单 404 页正常）；
- `docker-compose.yml` 通过 YAML 解析（服务 `web`、端口 `8000:8000`、build `.`）；
  `Dockerfile` 关键指令（基础镜像、依赖层、COPY、gunicorn CMD、EXPOSE）核对无误；
- 样例库结构复核：四个文件用户表均恰为 `orders/order_items`；坏样例孤儿单号 1 个；
  补交样例 `branch_store_03_fixed.db` 无孤儿且可成功合库（测试与冒烟双重覆盖）；
- `.gitignore` 忽略运行时 `data/` 与 `*.db`，但用 `!samples/*.db` 保留演示样例
  （`git check-ignore` 已确认样例库不被忽略）；
- 当前仓库基线提交 `fba427c` 为空提交，所有交付文件均为工作区新增、**尚未 git commit**
  （按约定仅在用户明确要求时提交）；运行时数据目录 `data/` 为空且被忽略，自测数据全部在 `/tmp`。

## 三、实测结果（本环境真实执行）

环境：Linux 容器（Python 3.11.2、SQLite 3.40.1），独立虚拟环境安装
Flask 3.1.3 / Werkzeug 3.1.9 / gunicorn 27.0.1 / pytest 9.2.0 / requests 2.34.2 / PyYAML。
**本沙箱没有 docker 二进制、没有 `/var/run/docker.sock`、无 root/sudo，因此未能实际执行
`docker compose up`**；改为用与 Dockerfile 完全相同的 gunicorn 命令（同参数、同 `wsgi:app`）
启动真实进程做 E2E，等价覆盖容器启动入口。

### 1. 单元/集成测试：`python -m pytest tests/` → **15 passed**

覆盖：无重号保留原号与明细迁移；中心在先 DUP-1/DUP-2 导致旧单换号且中心单不被覆盖；
孤儿明细整批回滚（计数不变、API 404、无残留）；同店同文件重传回到首次批次且对照不变；
同文件不同门店各自成批；额外表/非 SQLite 文件拒绝；哈希幂等辅助；
开单表单→任务→订单详情；自动单号唯一连续；显式重号开单失败且无部分写入；
24 线程并发入队后串行 drain 全部成功；健康/队列 API；参数校验；404 页；
**停收/退役 12 项**：无未完成批次→可退役→确认退役→退役后拒收；无批次门店拒绝发起；
批次登记先于停收则被快照并等待、处理成功后转可退役；上传/停收并发两种合法结果（被拒不留批次 /
登记成功必被快照）；停收后新文件被拒且批次数不变；停收/退役后重传已受理文件回原批次；
成员失败→恢复收件且列出失败批次，补交成功后再次停收可退役；较早失败被更晚成功覆盖不阻塞；
启动调和幂等；停在 processing 的批次重启后重新入队并成功；门店页面渲染。

### 2. 端到端自测：`python scripts/selftest.py` → **56/56 checks PASSED，退出码 0**

脚本自动拉起 gunicorn（最终一次工作目录 `/tmp/merge-selftest-n1ttycw7`，端口 41283），
关键实测输出：

- 健康检查 `worker_alive=true`；前置中心单 `DUP-001` 开单成功（wait=22ms）；
- 上传含 `DUP-001/A-1001/A-1002` 的 ST-A 分库：批次成功，`renumbered=1, inserted_orders=3`，
  API 查 `ST-A/DUP-001` → `DUP-001-ST-A`（renumbered=1），`A-1001` 保留原号；
  订单列表同时可见 `DUP-001` 与 `DUP-001-ST-A`。
- **并发开单**：先上传 30000 单 / 60000 明细的压测分库（文件 8.85 MB；
  单独计时合库约 **2.1s**），批次进入 processing 后用 12 线程并发提交 12 个网页开单：
  - `succeeded=12/12`，无任何错误/锁异常；
  - 页面字段实测 `total_wait_ms` = 1908…2049 ms，`queue_wait_ms` = 1898…2039 ms，
    呈清晰 FIFO 排队梯度（第 1 单约 1.91s、第 12 单约 2.05s），证明开单确实排在合库之后；
  - 并发段中心库新增订单数 = 12 + 30000，与预期精确一致。
- **合库失败**：上传 `branch_bad_orphan.db`（脚本另生成同款孤儿文件）：
  批次 `status=failed, error_kind=orphan_detail`，消息为
  “发现 1 个明细单号在订单表中找不到原单（如 ST03-GHOST-9）；本批 3 张订单、7 条明细及
  单号对照全部不生效。”；失败前后计数
  `orders=30016 / items=60019 / mappings=30003` **完全不变**，仅 `batches 2→3、jobs 15→16`
  （失败批次/任务自身留痕）；`/api/lookup ST03/ST03-0001` → 404；库内无 ST03 订单/对照；
  对应 job 为 failed 且错误一致。
- **重传**：ST-R 首次上传 3 单成功（R-1→R-1）；同文件再传返回
  `302 /batches/4?reused=1`（即首次批次），落地页含“首次”；
  库内 ST-R 批次=1、对照=3、订单=3，`R-1` 对照号不变；场景 1 的 ST-A 文件重传同样回到 `/batches/1?reused=1`。
- **停收 / 交错 / 补交 / 退役**（ST01/ST02/ST03-R/ST04，数字为本环境最后一次实跑）：
  - ST01 先上传 8000 单分库（进入合库）后立即停收：门店转 `stopping`，快照成员=[该批次]；
    停收后重传同一文件 → `302 /batches/5?reused=1`；停收后上传新文件 → 首页提示“已停止受理新的分库
    文件”且未登记批次；成员合库成功后门店转 `retirable`，确认退役后 `retired`，再传新文件被拒。
  - ST02 真并发上传 + 停收：本次停收先提交，上传被拒（`302 /`）、批次数保持 1、门店直接
    `retirable` 并可退役；上传先提交时断言该批次进入快照（两种结果均由同一把锁保证）。
  - ST03-R 停收时登记的孤儿批次失败 → 停收 `restored`、门店回 `open`、失败列表含该批次；
    补交 2 单新文件成功；再次停收 → `retirable`；退役后批次 7 仍 0 订单、补交批次 2 单。
  - ST04 失败未补交：门店 `open` + 最近停收 `restored`，可再次发起。
- **带原数据卷重启**（同一 CENTRAL_DB 起第二个 gunicorn，重启前人为留下 `processing` 批次 +
  `running` 任务）：4000 单批次重新入队并成功、原任务恢复为 `succeeded`；ST04 的 `restored`、
  ST01 的 `retired` 状态保留；重启后新发起停收正常判定、中心开单、客服查单（`ST-A/DUP-001`）、
  其他门店 `ST-OK` 合库均照常；重启后 `integrity_check=ok` 且无重复单号。
- 收尾完整性：`PRAGMA integrity_check=ok`；孤儿明细 0、悬空对照 0、重复中心单号 0。

### 3. 提交样例 + Compose 默认种子路径冒烟：`python scripts/smoke_demo.py` → **DEMO SMOKE PASSED**

以 `SEED_DEMO=1`、全新临时库启动同款 gunicorn：种子 `SO-1001/SO-1002` 写入；
上传仓库自带 `samples/branch_store_01.db`（ST01）→ 成功 21 单、**换号恰好 1 张**，
查 `ST01/SO-1001` → `SO-1001-ST01`；`branch_store_02.db`（ST02）→ 16 单、换号 1；
`branch_bad_orphan.db`（ST03）→ orphan_detail 失败、查单 404；
**ST03 发起停收 → 门店 `open` + 最近停收 `restored`，失败批次列出；补传
`branch_store_03_fixed.db` → 成功 3 单；再次停收 → `retirable` → 确认退役 `retired`；
退役后重传该文件仍回批次 #4（`reused=1`）**；
重传 store_01 → 回到批次 #1；`/`、`/lookup`、`/orders/new`、`/orders`、`/stores`、
`/stores/ST03`、批次页均 200，`/jobs/nonexistent` 404；种子库上网页开单成功，
自动单号 `C20261205000001`（wait=16ms）。

### 4. 入口与静态资源

- `python run.py`（Flask 开发服务器）实际启动，`/api/health`、`/`、`/lookup` 均 200，worker 线程存活；
- gunicorn 入口 `wsgi:app` 在 selftest/smoke 中被反复启动验证；
- `/static/style.css`（200, 9336B）、`/static/app.js`（200, 9619B）正常；
- 所有模板经测试客户端/HTTP 渲染无 Jinja 异常。

### 5. 交付前静态检查与最终回归

- `ruff check app scripts tests run.py wsgi.py` → **All checks passed!**（已清理未用导入/变量、
  统一导入排序、脚本加可执行位；对刻意保留的宽异常与长生命周期日志句柄加了 noqa 说明）；
- lint 清理后重新执行全部验证：`pytest` → **15 passed**；`scripts/smoke_demo.py` → **DEMO SMOKE PASSED**；
  `scripts/selftest.py` → **27/27 checks PASSED，退出码 0**（最终一次
  `/tmp/merge-selftest-*`：12 并发单 `total_wait_ms` 1850–2003、`queue_wait_ms` 1840–1993，
  失败回滚计数与重传幂等断言依旧全部通过）。上文第 2、3 节的详细数字来自清理前同构代码的真实运行，
  清理仅涉及导入排序、未用变量与注释，不改变运行行为，且清理后已全量重跑确认。

## 四、未完成项与已知限制

1. **未在真实 Docker 守护进程中 `docker compose up`**：本环境 `docker`/`docker compose`
   均不可用（`docker: command not found`，无 docker socket、无 root），未能实际起容器；
   Dockerfile/compose 已做静态校验（YAML 解析、端口 `8000:8000`、卷 `./data:/app/data`、
   环境变量一致），容器 CMD 与 E2E 实际使用的 gunicorn 命令一致，并已用**同一数据目录重启
   gunicorn** 验证“带原数据卷重启继续处理原停收与未完批次”。在有 Docker 的机器上首次构建需
   拉取 `python:3.12-slim` 与 PyPI 依赖。
2. **单进程队列假设**：队列是进程内 FIFO + SQLite `jobs` 持久化/恢复；Compose 固定
   `gunicorn -w 1`（多线程）。已加任务原子领取以防重复，但未做跨进程/多副本分布式队列；
   如需水平扩展，应把队列改为外部 broker 或用 SQLite 行锁抢占的独立 worker 容器。
3. **无认证/授权/CSRF/审计**：定位为内网客服工具，未做登录与权限；表单未启用 CSRF 令牌。
   停收/退役是改变收件状态的敏感操作，目前任何能打开页面的人都能发起；若暴露到公网，
   需要在前置网关加鉴权或补 Flask-Login/CSRF，并至少限制停收按钮的权限。
4. **合库采用单事务且整文件读入内存校验**：3 万单/6 万明细约 2 秒、内存占用可控；
   百万级超大分库建议改流式读取与分批（但孤儿校验仍需先收集单号集合）。
5. **重叠快照的明细级合并未做**：不同文件含同一门店同一原单号时，按“入库在先”跳过整单
   （计入 `skipped_existing`），不会把新文件的额外明细合并进已迁入订单；同文件重传由哈希幂等覆盖。
6. **分库 schema 为约定 + 别名兼容**：支持常见列名与“恰好两张表”约束；高度自定义的列名/
   带触发器/视图的库需要按错误提示调整（样例生成器即标准模板）。
7. **未做浏览器视觉/截图回归**：UI 为响应式原生 CSS，功能与渲染经 HTTP 状态、页面文案断言和
   测试客户端覆盖；建议人工按 `samples/README.md` 走一遍界面。
8. **停收页面无独立审计日志/操作人**：只有 `intake_stops` 档案（时间、快照、结果、退役时间），
   未记录操作人；内网工具定位下可接受，需要时可在 `intake_stops` 增加 operator 字段。
9. **停收快照只覆盖“停收生效时尚未完成”的批次**：更早已失败的批次不计入本次停收；若其在
   最后一次成功之前则视为已被补交覆盖（可退役），在之后则恢复收件（页面只列最后一次成功之后的
   失败）。这是按“补交后再次发起”的语义设计的，若业务要求“历史失败一律阻塞”，需要调整
   `intake.unsuperseded_failures` 的判定。
10. **Git 提交未执行**：交付物在工作区（新增 `app/intake.py`、2 个模板、`tests/test_intake.py`、
   样例 `branch_store_03_fixed.db` 等），按“仅在用户要求时提交”的约定未 commit；
    需要的话可在 `main` 上整理一次提交（含 Co-Authored-By 署名）。

## 五、复现命令

```bash
# 安装运行依赖（Docker 方式无需本机安装）
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# 测试
python -m pytest tests/
python scripts/selftest.py
python scripts/smoke_demo.py

# Docker 演示
docker compose up --build
# 打开 http://localhost:8000，按 samples/README.md 上传 samples/ 下三个样例
```
