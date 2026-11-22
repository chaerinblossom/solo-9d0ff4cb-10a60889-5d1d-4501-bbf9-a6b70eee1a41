# PostgreSQL 复制槽清理演练 API

值班 DBA 的复制槽清理"沙盘"：录入当前 WAL 边界、复制槽与订阅确认位点，服务计算每个槽的
WAL 占用、最早保留点、预计可释放范围，并生成清理预览。清理只允许针对**明确停用
（disabled）且不再被在线/停顿订阅引用**的槽；确认时任何位点、槽状态或 WAL 边界变化都会
让整次请求被拒绝，数据库保持原样。执行失败或进程重启不会留下半完成的删除状态。

- Swagger 操作入口：`http://localhost:8000/docs`
- 可视化演练控制台：`http://localhost:8000/demo`
- 原始库存 JSON：`GET /api/inventory`；事件流：`GET /api/state`

## 启动

```bash
docker compose up --build        # 等价于 docker compose up --build -d
# 打开 http://localhost:8000/docs
```

数据存放在命名卷 `drill-data`（`/data/drill.db`）。默认演示数据已就绪；
`PREVIEW_TTL_SECONDS`（默认 900）控制预览有效期，`ENABLE_DEMO=false` 可关闭注入接口，
`SEED_DEMO=false` 可关闭演示数据自动播种。

本地不使用 Docker 时：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

## /docs 演示路径

1. `GET /api/inventory`：查看 5 个演示槽、各自占用（`restart_lsn` 决定保留量）、
   订阅、`eligible` 与 `blocking_reasons`（含 `source` 字段指出占用/阻断来源）。
2. `POST /api/previews`，body `{"slot_names": ["slot_old_metrics"]}`：得到预览、
   `fingerprint`、`reclaimable_range`、`detach_subscriptions`。
3. **过期确认**：
   - 漂移：`PUT /api/cluster` 改 WAL 边界（或 `PATCH /api/slots/...`、注入订阅停顿），
     再 `POST /api/previews/{id}/confirm` 带上指纹 → `409 preview_stale`，
     `detail.changes` 列出逐字段 before/after，**一个槽都不删**；
   - 过期：`POST /api/demo/previews/{id}/expire` 后再确认 → `409 preview_expired`。
4. **失败保留**：`POST /api/demo/cleanup-failure?slot_names=slot_old_metrics`，
   新建预览并确认 → `200` 但 `ok=false, status=failed`；槽、订阅绑定、WAL 边界均不变，
   `GET /api/inventory` 中该槽 `pending_cleanup.status=failed`。清除注入
   （`DELETE /api/demo/cleanup-failure`）后重新预览即可成功。
5. **崩溃/重启**：`POST /api/demo/crash-before-commit` 后确认 →
   删除事务未提交、库存不变；`POST /api/demo/recover`（或重启容器）把
   `applying` 收敛为 `failed`，仍然没有任何槽被删除。
6. **订阅停顿/恢复**：`POST /api/demo/subscriptions/sub_audit/stall` 让订阅进入
   stalled（仍阻断清理）；`.../resume` 恢复为 online（**仍然阻断**）。只有显式
   `disabled` 且解绑的订阅不阻断。
7. **同名槽重录**：按第 4 步产生一条 `failed` 预览后，清除注入、重新预览并确认
   成功把槽删掉；再用 `POST /api/slots` 录入同名槽 → `GET /api/inventory` 中该槽
   `pending_cleanup` 显示此前的 `failed` 记录（`completed` 不会被显示）。
8. `POST /api/demo/reset` 重置演示数据（清空预览与待清理索引，库存只剩重置后记录）。

## 数据模型与规则

- `cluster`：单行，`wal_boundary_lsn` 为当前 WAL 边界。
- `slots`：`restart_lsn` 决定 WAL 保留起点（占用来源），`confirmed_flush_lsn`
  为订阅消费位点（滞后参考）；`active`、`disabled`、`wal_status` 参与安全判定。
- `subscriptions`：`status ∈ {online, stalled, disabled}`；`online` / `stalled` 都是
  活跃引用，阻断清理；`disabled` 必须不绑定槽（`slot_name` 为空），清理它引用的槽时
  会在同一事务里解绑。
- 可清理判定（任一不满足即阻断）：`active=false`、`disabled=true`、
  不被非 disabled 订阅引用、位点不超过 WAL 边界（`invalid_position`）。
- 占用与释放：每槽 `boundary - restart_lsn`；最早保留点取所有槽 `restart_lsn` 最小值；
  清理后最早保留点取剩余槽最小值，差额即预计可释放区间（按 LSN 估算，不含 16MiB
  WAL 段对齐误差，响应中有说明）。

## 一致性 / 崩溃安全设计

- 预览保存**安全性关键字段**的 SHA-256 指纹（位点、槽类型、active/disabled、
  wal_status、订阅绑定与状态、WAL 边界）。备注、时间戳、revision 不参与指纹。
- 确认采用两段写入：
  1. 校验过期/回传指纹/现网指纹/可清理性，并提交 `preview → applying` 声明；
  2. 单事务内重新校验指纹、解绑 disabled 订阅、删除槽、置 `completed`、递增 revision。
- 第 2 段是原子的：注入失败会整体回滚并把预览标为 `failed`（需要重新生成预览）；
  进程在提交前死亡只会留下 `applying`，启动时 `recover_interrupted` 将其收敛为
  `failed`，**不会留下删除了一半的库存**。删除语句本身还带
  `AND active=0 AND disabled=1` 前置条件，并有 `ON DELETE RESTRICT` 外键兜底。
- 预览一次性使用：`completed` 重复确认幂等返回 `already_applied=true`；
  `failed/rejected/expired/cancelled/applying` 不能再次确认。
- 所有写操作在单进程内串行（`RLock`）+ `BEGIN IMMEDIATE`，单容器部署下无并发写竞态。

## 待清理查询与库存一致性

`GET /api/inventory` 的"待清理"字段不再扫描全部历史预览计划，而是按槽定位：

- `preview_slots` 为每条"非 completed"预览保存 `(preview_id, slot_name, created_at)`
  并在 `(slot_name, created_at DESC, preview_id DESC)` 上建索引。每次库存读取按当前
  库存中的槽名做一次索引 seek，取**该槽最新一条符合现有规则**（`preview` / `applying`
  / `failed` / `rejected` / `expired`）的记录，只读取命中预览的
  `status/created_at/expires_at/result_json/reject_reason`，不再 JSON 解析历史计划。
- 该索引在**生成预览的同一事务**内写入，并在确认成功置 `completed` 的同一事务内
  移除；清理失败、拒绝、崩溃恢复只改预览状态、不删索引行，因此仍能作为"最新一条"。
- 同名槽被清理后重新录入：`completed` 永久排除，库存会显示该槽名下**最新一条仍适用
  的旧预览**；没有则显示"—"。
- 索引行**不随槽删除而删除**，所以重录同名槽后旧记录仍可回填显示；重置演示数据会
  同时清空 `previews` 与 `preview_slots`。
- 库存读取（槽、待清理、故障开关）与 `/api/state` 都在同一个 `db.read_snapshot`
  （SQLite 延迟读事务）内完成，读到的是**同一份已提交数据**：清理确认、注入失败回滚、
  重启恢复、演示重置期间不会出现"槽已删/未删"与"待清理状态"互相矛盾的组合。

## 旧 SQLite 库升级

- `schema_meta.schema_version` 记录结构版本（当前 `2`）。启动时若版本落后，会把
  历史非 completed 预览回填进 `preview_slots`，并把版本标记**与回填放在同一个
  `BEGIN IMMEDIATE` 事务**里提交。
- 升级中途进程被杀/语句失败会整体回滚，数据库保持升级前状态；下次启动（或下一次
  成功打开连接）自动重试。版本标记只会在回填完整后写入，所以**第一次成功读取库存
  就能看到升级前已有的旧记录**，不存在"表已建但索引只填了一半"的中间态。
- 高版本数据库（`schema_version` 大于程序支持值）会拒绝启动，避免旧程序写坏新结构。

## 测试

```bash
pip install -r requirements-dev.txt
python -m pytest tests -q
```

覆盖：LSN 解析、占用/最早保留点/可释放区间、阻断规则、指纹稳定性；API 的录入与校验、
预览确认成功、指纹错误、WAL 边界/槽/订阅漂移整批拒绝、预览过期、混合批次含阻断槽整批拒绝、
订阅停顿阻断与恢复、注入清理失败回滚、提交前崩溃与恢复、演示接口开关、SQLite 层
原子性与外键约束；以及按文档走一遍的 storyboard 场景。

另外覆盖本次优化：按槽取最新适用预览（completed 排除、坏 JSON 历史计划不再被解析）、
同名槽清理后重录显示最新旧记录、注入失败/崩溃/恢复期间库存与预览状态一致、读快照下
并发提交不可见、重置后只剩重置后记录、旧版库首次读取即可见旧记录、升级中断回滚后可重试。

## 已完成 / 已验证 / 未完成

已完成：上述 API、计算、两段式事务确认、恢复扫描、故障注入、`/docs` 与 `/demo` 页面、
Dockerfile 与 Compose、测试套件；按槽索引的待清理查询、同快照库存读取、可重试的
版本化旧库升级。

已验证：`python -m pytest tests -q` 全部通过（62 项）；在本地以真实 uvicorn 进程启动后，
通过 HTTP 走通库存 → 预览 → 漂移拒绝 → 注入失败保留 → 清理成功 → 重启后历史保留，
并实测旧版库升级与清理期间的库存读取。

未完成 / 已知限制：

- 容器镜像**未在本环境实际构建**（沙箱内没有 docker CLI），`Dockerfile`/Compose
  仅经静态检查；首次 `docker compose up --build` 需联网安装依赖。
- 数据是演练/模拟库存，不会连接真实 PostgreSQL 执行 `pg_drop_replication_slot`；
  若要接入真实库，需要在阶段 2 用 `pg_drop_replication_slot` 替换本地 DELETE，
  并把确认语义映射到真实事务（PG 的 DDL 在事务内可回滚）。
- 单实例假设（进程内 RLock）；多副本部署需要改为数据库行锁/租约。
- 无鉴权与审计账号体系（演练环境），生产接入需前置 SSO/网关与操作人记录。
- 预估可释放量为 LSN 区间估算，未模拟检查点、WAL 段回收与 `max_wal_size` 行为。
