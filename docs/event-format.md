# 事件格式与队列契约

worker 从 Redis 队列消费两类消息，向 outbox 写出两类事件（`signup.promoted`、`waitlist.expired`）。

## 消费的消息

```json
{
  "message_id": "0b7c5f1e-6d4a-4a4e-9d1f-1f0f6c2f9a11",
  "event_type": "signup.cancelled",
  "payload": {
    "event_id": "1b68c103-7a81-4d83-80b4-8782fe473591",
    "signup_id": "c115c997-6173-49dd-a70a-c60d30099191",
    "member_id": "8aae38e7-e752-4a5a-9b51-72e02d94fbfc",
    "released_seat": true
  },
  "attempts": 1
}
```

| 字段 | 必填 | 含义 |
|---|---|---|
| `message_id` | ✔ | 幂等键。同一个值再次投递不会重复转正 |
| `event_type` | ✔ | `signup.cancelled` 或 `event.capacity_increased` |
| `payload.event_id` | ✔ | 需要重新计算名额的活动 |
| `payload.released_seat` | `signup.cancelled` 用 | `false` / `"false"` / `0` 表示这次取消没有释放名额，什么都不做 |
| `payload.signup_id` / `member_id` | 建议 | 仅用于日志关联 |
| `attempts` | worker 自己维护 | 已投递次数；投递方不填时按 1 处理 |

`event.capacity_increased` 只要有 `event_id` 即可：名额以库里的 `capacity` 为准，消息里的数字不参与计算
（名额必须已经在库里提交）。

`released_seat` 兼容字符串写法：`"false"`、`"0"`、`"no"`、`"off"`、`null` 都视为「没有释放」，
避免把 `"false"` 当成真值而误转正。字段缺失时按「已释放」处理 —— 真正的兜底是实时名额计算与行锁。

不支持的 `event_type`、缺少或非法的 `event_id` 会抛 `UnsupportedMessage`（记录日志并重新抛出，不静默丢弃）。

## 写出的事件（outbox）

与递补事务同一提交写入 `outbox_events`：递补回滚，通知也不会留下。调度器取 `published_at IS NULL` 的行，
调用订阅消息服务后回写 `published_at`。

| event_type | payload | 消费方 |
|---|---|---|
| `signup.promoted` | `signup_id`、`member_id`、`event_id` | 「候补成功」订阅消息 |
| `waitlist.expired` | `signup_id`、`member_id`、`event_id`、`reason=promotion_closed` | 「未能递补」通知 |
| `event.capacity_increased` | `event_id`、`capacity` | 其他域发布；本 worker 只消费 |

`signup.promoted` 为**每转正 1 人 1 条**；`waitlist.expired` 为**每名候补 1 次**，
以 `mini_signups.expired_notified_at` 为标记（该列在数据库层由本 worker 维护）。

## 队列适配器

`app/waitlist/queue.py` 的 `Queue` 协议只有 `pop()` / `ack()` / `nack()`。

* 测试与 demo：`InMemoryQueue`（FIFO，记录 ack/nack，`nack` 以 `attempts + 1` 重新入队）。
* 生产：`RedisQueue`
  * stream `clawhunt:waitlist:{org_id}`，消费组 `waitlist-worker`，首次使用时 `XGROUP CREATE`（`MKSTREAM`，
    `BUSYGROUP` 视为已存在）。
  * `XACK` 使用 `XREADGROUP` 返回的**stream entry id**，不是业务 `message_id`。
  * 消费中崩溃的消息留在 pending 列表，超过 `WAITLIST_VISIBILITY_TIMEOUT_SECONDS` 后由 `XAUTOCLAIM` 接管。
  * 失败消息 `nack`：先 `XACK` 原投递，再以 `attempts + 1` 重新 `XADD`；达到 `WAITLIST_MAX_ATTEMPTS` 后
    写入 `clawhunt:waitlist:{org_id}:dead`。
* 多个 worker 用不同的 `WAITLIST_CONSUMER_NAME` 加入同一消费组。

## 一条消息的处理顺序

1. 按 `message_id` 查 `queue_processed_messages`；已存在 → `duplicate`，结束（不产生任何写入）。
2. 插入幂等行并与后续递补同一事务提交；并发重复投递由唯一约束兜底。
3. 锁定活动行（PostgreSQL `SELECT … FOR UPDATE` / SQLite 进程锁）。
4. 可用名额 = `capacity − confirmed`（取消、软删除都不计入，最小为 0）。
5. `now` 早于截止时间：按 `waitlist_seq` 升序转正 + 签发电子票 + `signup.promoted`。
6. `now` 到达截止时间：不转正，候补记录各发一次 `waitlist.expired`。
7. 提交。异常 → 回滚、`log.exception`、`nack`、重新抛出。
8. 死锁 `40P01` / 序列化失败 `40001` / 锁超时 `55P03` 属于「数据库要求重试」：回滚后用新 session
   重放整条消息，最多 `WAITLIST_DB_RETRY_ATTEMPTS` 次（每次记 warning，指数退避），用尽才 `nack` 并抛出。

## 5 分钟兜底扫描

`scan_and_promote()` 不看队列只看库，跑两趟：

1. **递补趟**：`status='open'`、有候补、`capacity − confirmed > 0` 的活动，按开始时间最早优先，最多 200 个。
2. **截止补发趟**：`status='open'`、已有 `starts_at ≤ now + 截止分钟`、还有 `expired_notified_at IS NULL`
   的候补的活动。这一趟专门覆盖「活动满员、之后没有任何取消消息」的情况 —— 否则「未能递补」通知永远不会发出。

两趟都经过 `locked_event()`，PostgreSQL 上会先 `SET LOCAL lock_timeout`，锁竞争超时按可重试错误处理。

两趟按活动去重；已通知过的记录创建了 `expired_notified_at`，下一次扫描不会再选中该活动。
