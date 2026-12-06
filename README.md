# 【S3-MINI-056】候补自动递补 worker：名额释放后按序转正并发出通知事件

消费 `signup.cancelled`（`released_seat=true`）与 `event.capacity_increased` 两类消息，把有空余名额的活动
按 `waitlist_seq` 升序递补为 `confirmed`，**在同一事务内签发电子票**并写出 `signup.promoted` 事件；
活动开始前 `WAITLIST_PROMOTE_CUTOFF_MINUTES`（默认 60 分钟）之后不再递补，对仍在候补的记录各发一次
`waitlist.expired`。同一条消息重复投递、两个 worker 并发处理同一活动，都不会超出名额。

## 快速开始

```bash
pip install -r requirements.txt

python -m pytest -v                       # 122 passed, 7 skipped（SQLite，无需数据库服务器）
python -m app.waitlist.cli demo           # 不连数据库，打印一遍完整场景
DATABASE_URL='sqlite+pysqlite:///./poc.db' python -m app.waitlist.cli sweep   # 5 分钟兜底扫描一次

sh scripts/check.sh                       # 上面全部 + 迁移往返，一条命令
# 真实 PostgreSQL 16（TCP + SCRAM）：
PG_TEST_URL='postgresql+psycopg://<user>:<password>@<host>:<port>/<database>' sh scripts/verify_postgres.sh
```

`demo` 的输出（`deliver/demo.txt` 为原文）：

```
event 1b68c103… · capacity 10 · starts 2026-12-06T09:00:00+00:00
confirmed 10 · waiting 5 · now 2026-12-01T09:00:00+00:00
  demo-cancel-1: promoted 1 · available_after 0
  demo-cancel-2: promoted 1 · available_after 0
  redelivery of demo-cancel-1: duplicate=True promoted=0
  at 2026-12-06T08:05:00+00:00 (inside the cutoff): promoted 0, expired 3
confirmed 10 · tickets 2
```

## 验收标准对照

| 验收标准 | 实现 | 测试 |
|---|---|---|
| 1. 名额 10、候补 5 人，取消 2 人 → `waitlist_seq` 最小的 2 人转正，各 1 张电子票 | `promote_for_event()` | `tests/test_promotion.py::test_capacity_ten_waitlist_five_cancel_two_promotes_two`（票 2 张、seq 1·2、`promoted_at`、剩余候补不变） |
| 2. 同一 `signup.cancelled` 投递 3 次 → 转正仍为 2 人 | `queue_processed_messages` 幂等键 + 每次重算实时名额 | `tests/test_idempotency.py::test_same_message_three_times_promotes_two`、`test_redelivery_under_a_new_message_id_still_cannot_over_promote` |
| 3. 截止之后不递补，`waitlist.expired` 对同一记录只发一次（时间冻结） | `cutoff_at()` + `expired_notified_at` | `tests/test_cutoff.py` 11 个（含边界：正好截止、截止前 1 秒、兜底扫描补发） |
| 4. 两个 worker 并发处理同一活动，confirmed ≤ capacity | `locked_event()`：PostgreSQL `SELECT … FOR UPDATE` / SQLite 进程锁 | `tests/test_concurrency.py::test_two_workers_never_exceed_the_capacity`（4 线程、文件库、栅栏同时开始） |

并发测试不是纸面结论：把 `app/waitlist/locking.py` 里 SQLite 进程锁的获取去掉，
`test_two_workers_never_exceed_the_capacity`、`test_two_workers_with_one_free_seat_promote_one`、
`test_the_lock_lets_one_worker_into_the_critical_section` 三个会失败（4 个线程各转正 4 人 → 16 confirmed），
恢复后全部通过。复现步骤见 `deliver/acceptance.md`。

## 结构

```
app/waitlist/models.py      mini_events / mini_signups / mini_tickets / queue_processed_messages / outbox_events
app/waitlist/promotion.py   递补核心：名额计算、顺序、电子票、事件、截止
app/waitlist/locking.py     活动行锁（PG FOR UPDATE / SQLite 进程锁）
app/waitlist/worker.py      消息处理 + 队列消费入口（python -m app.waitlist.worker）
app/waitlist/scheduler.py   5 分钟兜底扫描（递补 + 截止补发 waitlist.expired）
app/waitlist/queue.py       Queue 协议、InMemoryQueue、RedisQueue（消费组 / XAUTOCLAIM / 死信）
app/waitlist/cli.py         demo / sweep / worker
migrations/                 Alembic 0001（upgrade + downgrade）
docs/event-format.md        消息与事件格式、队列契约
scripts/                    check.sh（本地全量检查）、verify_postgres.sh、pg_local.sh
deliver/                    demo 输出、pytest 日志、验收对照全文
```

## 数据约定

* 业务表统一含 `id`(UUID)、`org_id`(NOT NULL)、`site_id`、`created_at`、`created_by`、`updated_at`、`deleted_at`。
* `waitlist_seq` **只在活动内唯一**（`uq_mini_signups_event_waitlist_seq`）；转正后不清空，便于审计。
* `mini_tickets.event_id`、`mini_tickets.signup_id` 都有外键；`mini_tickets.signup_id` 唯一 —— 一次报名只有一张票。
* 删除是软删除（`deleted_at`），名额计算、候补排序、扫描查询都排除软删除行；`status='cancelled'` 与软删除都释放名额。
* 金额一律「分」为整数 —— 本单不涉及金额，没有金额列。
* 时间一律 UTC aware（`UtcDateTime` 在 SQLite 上也会补上时区），测试通过参数注入 `now`，代码内部不调用 `datetime.now()` 做判断。

## 部署

```bash
export DATABASE_URL='postgresql+psycopg://user:pass@host:5432/mini'
alembic upgrade head

# 事件消费 worker（systemd 或容器）：同一活动由行锁串行化，可起多个副本
REDIS_URL='redis://redis:6379/0' WAITLIST_ORG_ID='<org uuid>' \
  python -m app.waitlist.worker

# 5 分钟兜底扫描（cron）；也可以直接 --watch 常驻
*/5 * * * * cd /srv/mini && DATABASE_URL=... python -m app.waitlist.cli sweep >> /var/log/waitlist-sweep.log 2>&1
```

`systemd` 单元示例：

```ini
[Service]
Environment=DATABASE_URL=postgresql+psycopg://user:pass@host:5432/mini
Environment=REDIS_URL=redis://redis:6379/0
Environment=WAITLIST_ORG_ID=11111111-1111-4111-8111-111111111111
Environment=WAITLIST_CONSUMER_NAME=worker-1
ExecStart=/srv/mini/.venv/bin/python -m app.waitlist.worker
Restart=always
RestartSec=3
```

| 环境变量 | 默认 | 含义 |
|---|---|---|
| `DATABASE_URL` | 无（运行时命令缺失即退出码 2） | 数据库连接串。命令不会退回到隐式 SQLite |
| `REDIS_URL` | 无（消费进程缺失即退出码 2） | Redis 连接串，只在队列适配器里读取 |
| `WAITLIST_ORG_ID` | 无（同上） | 组织 UUID；每个组织一条 stream `clawhunt:waitlist:{org_id}` |
| `WAITLIST_CONSUMER_NAME` | `worker-1` | 消费组内唯一的名字，每个副本不同 |
| `WAITLIST_PROMOTE_CUTOFF_MINUTES` | `60` | 开始前多少分钟停止递补（0~10080，越界启动失败） |
| `WAITLIST_SCAN_INTERVAL_SECONDS` | `300` | 兜底扫描周期 |
| `WAITLIST_MAX_ATTEMPTS` | `5` | 同一条消息最多投递几次，超过后进死信 stream |
| `WAITLIST_VISIBILITY_TIMEOUT_SECONDS` | `60` | 消费中消息空闲多久后被 `XAUTOCLAIM` 接管 |
| `WAITLIST_LOCK_TIMEOUT_SECONDS` | `5` | 等待活动行锁的上限；超时以 SQLSTATE `55P03` 失败并重试，不会无限挂住 |
| `WAITLIST_DB_RETRY_ATTEMPTS` | `3` | 死锁 `40P01` / 序列化失败 `40001` / 锁超时 `55P03` 时，一条消息最多尝试几次 |
| `DATABASE_ISOLATION_LEVEL` | `READ COMMITTED` | PostgreSQL 事务隔离级别（显式设置，可设 REPEATABLE READ / SERIALIZABLE） |

`worker.run_once()` 对异常一律 `log.exception` + `nack` + **重新抛出**（不吞异常）。`nack` 会先 `XACK`
原投递，再把消息以 `attempts + 1` 重新 `XADD`；达到 `WAITLIST_MAX_ATTEMPTS` 后写入
`clawhunt:waitlist:{org_id}:dead` 并记 error 日志。消费进程由 systemd `Restart=always` 拉起，
所以一条坏消息不会让整个消费循环卡死。

## 并发控制与隔离级别

结论：**READ COMMITTED（显式设置）+ `SELECT … FOR UPDATE`** 足以保证「confirmed ≤ capacity」，
不需要 SERIALIZABLE；同时把「数据库让重试」的三类错误当作可重试，不会静默丢弃。

* 名额计算只依赖两处数据：被锁的活动行（`capacity`）与该活动的报名行（`confirmed` 计数）。
* 所有会改变这两处的写路径都必须先拿同一个活动行锁：worker 的每条消息、兜底扫描的每次递补都是
  `locked_event()` 先锁后算。两个 worker 因此在同一活动上串行；第二个在锁释放后拿到 READ COMMITTED 的
  新快照，读到第一个事务已提交的结果，可用名额为 0，不再重复转正（`tests/test_postgres_live.py::
  test_second_worker_waits_and_then_sees_the_committed_promotion` 实测两个连接两个事务）。
* 既然所有写入都经过同一把行锁，就没有「两个事务各读旧值再各自写」的窗口，SERIALIZABLE 提供的
  额外检测在这里不会被触发，只会带来 40001 重试开销。隔离级别仍由 `DATABASE_ISOLATION_LEVEL` 显式设置
  （默认 `READ COMMITTED`），内部评审或客户若要求更严格级别，改环境变量即可，见下一条。
* **数据库要求重试时**（死锁 `40P01`、序列化失败 `40001`、锁超时 `55P03`）：`worker.handle_with_retry()`
  回滚后用新 session 重放整条消息，最多 `WAITLIST_DB_RETRY_ATTEMPTS` 次（指数退避 + 抖动），每次记 warning；
  用尽后把最后一次异常抛出 → `run_once` 记 error、`nack`（超过 `WAITLIST_MAX_ATTEMPTS` 进死信），
  绝不吞掉。`cli sweep` 同样对整趟扫描重试。因为一次尝试只在一个事务里，回滚后不会留下半截状态；
  幂等行与递补同生共死，重放不会多转正。
* **不会无限等待**：`locked_event()` 在 PostgreSQL 上先 `SET LOCAL lock_timeout`（`WAITLIST_LOCK_TIMEOUT_SECONDS`，
  默认 5 秒），拿不到锁就以 `55P03` 失败，交由上面的重试逻辑处理。
* 代价：拿不到锁时最多等 5 秒再重试；吞吐由同一活动串行化决定，不同活动之间互不阻塞。

## 事件格式

见 `docs/event-format.md`：消息字段、`message_id` 幂等键、`released_seat` 的字符串/布尔兼容、
outbox 事件 payload、Redis 键与消费组约定。

## 联调点（接口桩）

| 联调 | 现在 | 对接时 |
|---|---|---|
| 取消 API | 只消费 `signup.cancelled`，投递方在本单范围外 | 取消事务提交后 `XADD`，`message_id` 用取消事件 id |
| 名额变更 API | 只消费 `event.capacity_increased` | 名额已提交后再投递；worker 以库里的 `capacity` 为准 |
| 通知发送 | 只写 `outbox_events` 行 | 调度器取 `published_at IS NULL` 调订阅消息接口，成功后回写 `published_at` |
| 活动/报名主数据 | `mini_events` / `mini_signups` | 与 S3-MINI 既有表同名同列，可直接合并或用视图对接 |

## 已知边界（如实说明）

* SQLite 没有行锁，本地测试用一个进程内锁把 worker 串行化；部署（PostgreSQL）走真实的
  `SELECT … FOR UPDATE`，`tests/test_postgres_live.py` 用两个连接、两个事务实测（需 `PG_TEST_URL`）。
  两条路径在 `locked_event()` 里按方言分支，离线运行时**不会执行任何 PostgreSQL 特有语法**
  （`tests/test_concurrency.py::test_the_sqlite_path_never_runs_a_for_update_statement` 捕获 SQL 断言无 `FOR UPDATE`），
  所以 `pip install` 后不装数据库也能跑完全部并发/幂等/截止测试。
* 截止后的 `waitlist.expired` 由消息消费或兜底扫描触发：若既没有新消息、扫描也没跑，通知会等到下一次扫描，
  最多晚 `WAITLIST_SCAN_INTERVAL_SECONDS`（默认 5 分钟）。这是宁可晚到也不漏发的取舍。
* 候补序号不重排：中间取消留下的空号保留，递补只按大小顺序取。
* 通知文案与发送渠道不在本单范围，本单只保证「给谁、发什么事件」。
* `queue_processed_messages` 是消费幂等技术表，`org_id` 允许为空（消息本身只带活动 id），其余业务表 `org_id` 非空。
