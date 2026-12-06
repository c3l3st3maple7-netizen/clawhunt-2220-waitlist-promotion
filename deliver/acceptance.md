# 验收对照（acceptance）

任务：【S3-MINI-056】候补自动递补任务 —— 名额释放后按序转正并发出通知事件。
下列路径都是仓库内的真实文件；`python -m pytest -v` 的原文见 `deliver/pytest-log.txt`，
真实 PostgreSQL 16.4 的原文见 `docs/test-results-postgres.txt`。

## 环境

* Python 3.11+、SQLAlchemy 2、Alembic、pytest；运行期依赖 `requirements.txt`。
* 测试数据库：SQLite（无需服务器）；部署：PostgreSQL 16，`DATABASE_URL` 环境变量。
* 时间一律 UTC aware。需要冻结时间的地方把 `now` 作为参数传入，判断代码不调用 `datetime.now()`。

## AC1 —— 名额 10、候补 5 人，取消 2 人 → 序号最小的 2 人转正，各 1 张电子票

测试：`tests/test_promotion.py::test_capacity_ten_waitlist_five_cancel_two_promotes_two`

```
assert result.promoted == 2
assert result.available_before == 2 and result.available_after == 0
assert [signup.waitlist_seq for signup in promoted] == [1, 2]
assert len(tickets) == 2 and {ticket.signup_id} == {promoted ids}
assert confirmed_count == 10
```

同一文件里 `test_each_promotion_emits_one_signup_promoted_event` 断言 `signup.promoted` 为每人 1 条、
payload 恰为 `{signup_id, member_id, event_id}`；`test_ticket_codes_are_unique` 断言 5 张票码互不相同。

## AC2 —— 同一 `signup.cancelled` 投递 3 次，转正人数仍为 2

测试：`tests/test_idempotency.py::test_same_message_three_times_promotes_two`

```
first.handled is True and first.promotion.promoted == 2
second.duplicate is True and third.duplicate is True
confirmed_count == 10 · tickets == 2 · queue_processed_messages == 1
```

`test_redelivery_under_a_new_message_id_still_cannot_over_promote` 覆盖幂等的另一条腿：`message_id` 不同，
但实时名额为 0，所以仍然不转正（消息键 + 实时名额双保险）。
`test_a_failed_promotion_does_not_mark_the_message_processed` 证明递补失败时幂等行随之回滚，消息可以重试。
`test_a_duplicate_does_not_roll_back_other_work_in_the_session` 证明重复消息不会顺手丢掉调用方尚未提交的改动。
`test_a_duplicate_under_a_new_id_cannot_use_a_free_seat_twice`（名额 10、已确认 9、先有 1 个空位：第一次转正 1 人，
换 id 再投 2 次都是 0）与 `test_ten_deliveries_with_distinct_ids_still_stop_at_the_capacity`（10 条不同 id 的重复消息，
转正合计仍等于初始空位数 2）证明**上限来自实时名额而不是 message_id**，即 message_id 可被伪造也不会超额。

## AC3 —— 截止之后不递补，`waitlist.expired` 对同一记录只发一次

测试：`tests/test_cutoff.py`（11 个）

* `test_after_the_cutoff_a_freed_seat_promotes_nobody` —— 开始前 30 分钟（截止 60 分钟前）转正 0，
  `reason="past_cutoff"`，票 0 张。
* `test_exactly_at_the_cutoff_promotion_stops` / `test_one_second_before_the_cutoff_still_promotes` —— 边界。
* `test_waitlist_expired_is_emitted_once_per_waiting_record` —— 第一次 5 条，第二次 0 条，outbox 恰好 5 行。
* `test_the_sweep_expires_waitlists_after_the_cutoff` —— **满员活动**在截止后由兜底扫描补发 3 条，
  下一次扫描为 0；`test_the_sweep_does_not_expire_before_the_cutoff` 反向确认截止前不发。
* `test_a_waiting_member_promoted_before_the_cutoff_is_not_expired_later` —— 已转正的人不会被「未能递补」。

`WAITLIST_PROMOTE_CUTOFF_MINUTES` 由 `app/waitlist/config.py` 校验（非数字、越界都在启动时失败）。

## AC4 —— 两个 worker 并发处理同一活动，confirmed ≤ capacity

测试：`tests/test_concurrency.py::test_two_workers_never_exceed_the_capacity`

```
capacity 10 · 取消 4 人 · 候补 20 人
4 个线程，栅栏同时开始，各自独立连接（文件 SQLite）
→ confirmed == 10，转正合计 == 4，票 4 张，同一报名没有两张票
```

锁真的在起作用的证据：把 `app/waitlist/locking.py` 中 SQLite 进程锁的获取去掉，
`test_two_workers_never_exceed_the_capacity`、`test_two_workers_with_one_free_seat_promote_one`、
`test_the_lock_lets_one_worker_into_the_critical_section` 三个失败（4 个线程各转正 4 人 → 16 confirmed），
恢复后全部通过。PostgreSQL 路径由 `tests/test_postgres_live.py` 用两个连接、两个事务实测：
第一个 worker 持有 `SELECT … FOR UPDATE` 未提交时，第二个线程在 5 秒内仍被阻塞，提交后才继续并看到 0 个名额。

## 验收之外、评审会看的部分

| 要求 | 位置 | 验证 |
|---|---|---|
| Redis 队列 + worker | `app/waitlist/queue.py`、`app/waitlist/worker.py` | `tests/test_queue_redis.py` 7 个（fakeredis：XACK 用 entry id、重投 attempts+1、死信、XAUTOCLAIM 接管、消费组幂等） |
| 5 分钟兜底扫描 | `app/waitlist/scheduler.py` | `tests/test_scheduler.py` 10 个 + 截止补发 2 个 |
| 递补与发票同一事务 | `promote_for_event()` 在同一 session 内 `Ticket` + outbox | `test_promotion.py`、`test_idempotency.py` |
| 异常记录日志后抛出（不吞） | `worker.run_once()` 的 `log.exception` + `raise` | `test_unknown_event_type_is_rejected_not_swallowed` |
| 统一字段、UUID、软删除 | `app/waitlist/models.py`、`migrations/versions/0001_waitlist_promotion.py` | `tests/test_schema.py`（含 `mini_tickets` 双外键、索引、迁移升级/降级/再升级） |
| 只用虚构数据、无客户名称 | 全仓库 | `tests/test_delivery_contract.py` |
| 配置与密钥只从环境变量 | `app/waitlist/config.py` 是唯一读 `os.environ` 的模块 | `test_environment_is_read_in_one_place` |
| 离线运行不依赖 PG 方言 | `locked_event()` 按方言分支；SQLite 用进程锁 | `tests/test_concurrency.py::test_the_sqlite_path_never_runs_a_for_update_statement`（捕获执行过的 SQL，断言无 `FOR UPDATE`） |
| 并发正确性依据与数据库重试 | `app/waitlist/locking.py`（显式隔离级别、`SET LOCAL lock_timeout`）、`app/waitlist/retry.py` | `tests/test_retry.py` 12 个（40P01/40001/55P03 识别、退避、重试上限、非瞬时错误不重试、sweep 重试）；`test_postgres_live.py::test_a_held_event_lock_times_out_with_55p03_instead_of_hanging`、`test_make_engine_sets_the_isolation_level_on_the_server` |

## 本轮修掉的真实缺陷（都有回归测试）

1. **满员活动的截止通知永远发不出**：旧扫描只挑「有空位且有候补」的活动，而截止时活动通常是满员，
   若之后没有新的取消消息，`waitlist.expired` 就永远不发。新增第二趟扫描（`expiry_candidates`），
   原先把该行为当作预期的测试改为断言补发。
2. **Redis 适配器 XACK 用错 id**：`XACK` 需要 stream entry id，旧代码传业务 `message_id`，永远 ack 不掉，
   消息会无限重投。现在适配器保存 entry id 并在 ack/nack 使用；新增消费组创建（`MKSTREAM`、`BUSYGROUP` 容忍）。
3. **README 记载的消费入口不存在**：`python -m app.waitlist.worker` 原先没有 `__main__`，运行即退出。
   现在实现常驻消费循环，缺 `REDIS_URL`/`WAITLIST_ORG_ID`/`DATABASE_URL` 时打印明确原因并以 2 退出。
4. **`DATABASE_URL` 缺失时静默用内存 SQLite**：运维以为扫描成功，其实什么都没做。现在命令必须显式配置，
   缺失即退出码 2（`sweep`、`worker` 都有测试）。
5. **坏消息无限重试**：消息重投没有上限。现在 `attempts` 随消息走，超过 `WAITLIST_MAX_ATTEMPTS` 进死信 stream。
6. **`mini_tickets.event_id` 无外键、无索引**：删除活动会留下孤立票，按活动查票也走全表。模型与迁移已补。
7. **`released_seat` 字符串误判**：`"false"`/`0` 被当成真值会替没有释放的名额转正。现在统一识别假值。
8. **重复消息会回滚调用方事务**：改为先查询幂等键，只有并发的唯一约束冲突才回滚（`run_once` 每条消息独立 session）。
9. **数据库要求重试时无处理、行锁无超时**：死锁/序列化失败/锁超时会让消息直接失败，锁竞争还可能无限挂住。
   现在显式设置隔离级别、加 `SET LOCAL lock_timeout`，并把三类 SQLSTATE 作为可重试错误（有界重试 + 日志 + 用尽后抛出）。
10. **无 CI、无脚本、无实库验证入口**：新增 GitHub Actions（PostgreSQL 16 服务 + ruff + mypy + pytest + 迁移往返）
   与 `scripts/check.sh`、`scripts/verify_postgres.sh`、`scripts/pg_local.sh`（均 755）。

## 实测结果

| 项目 | 结果 |
|---|---|
| `ruff check .` | All checks passed |
| `mypy` | Success: no issues found in 12 source files |
| `pytest`（SQLite） | 122 passed, 7 skipped（skip 的是仅 PG 的用例） |
| `pytest`（PostgreSQL 16.4，TCP + SCRAM） | 128 passed, 1 skipped in 260.95s |
| Alembic SQLite / PostgreSQL | upgrade → check（No new upgrade operations detected）→ downgrade base → upgrade |
| demo | `deliver/demo.txt` |
