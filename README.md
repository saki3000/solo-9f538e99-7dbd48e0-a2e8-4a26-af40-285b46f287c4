# 在线改表服务（Online DDL）

FastAPI + PostgreSQL 实现的在线加列 API：为样例表 `orders` 添加**可空 text 列**，
并支持应用改版取消后，由值班员在 `/docs` 凭**成功的加列单号**撤回新列。

专门解决「长读事务持有表锁时，`ALTER TABLE` 排队会堵住后续普通查询」的问题。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 锁忙重试 | 每次尝试用 `lock_timeout = 100ms` 在数据库锁队列中最多等 **100 毫秒**，超时即回滚重试 |
| 尝试之间普通查询可通过 | 两次尝试之间连接**不持有任何锁**（事务已回滚），并停顿 40~120ms |
| 等锁总时限 | 从**受理时刻**起算，超时仍未拿到锁 → 出具「未执行」回执，该单号**此后不可再加列** |
| 加列与回执一起提交 | `ALTER TABLE` 与成功回执的写入在**同一事务**中提交（PG 事务性 DDL） |
| 重启后同单同列返回原回执 | 回执持久化在 `schema_change_receipts` 表，重启后原样返回（同一回执编号/时间戳） |
| 已受理单号换列拒收 | 同单号不同列名 → `409 Conflict` |
| 只撤回本服务加的列 | 撤回以 `schema_change_columns` 加列登记为准；普通 SQL 自建列、未成功加列的单号 → `409` |
| 撤回资格看「非空写入」 | 列启用后任何**已提交**的非空写入（含之后清空）永久取消撤回资格；回滚的写入不影响 |
| 撤回与写入并发 | 撤回先取 `ACCESS EXCLUSIVE` 表锁再判定：**先提交的非空写入一定挡住删列**，保留列并说明原因 |
| 撤回回执幂等 | 删列与撤回回执同事务提交；重启/重试同单返回**同一份**撤回回执，原加列回执照常可查 |
| 使用登记不互相等待 | 使用情况日志只做堆追加、无唯一索引/行锁，两笔事务写同一列的不同记录互不阻塞 |

## 快速开始

```bash
docker compose up --build
```

- API 文档（Swagger UI）：http://localhost:8000/docs
- 在 `/docs` 中展开 `POST /schema-changes/add-column`（加列）或
  `POST /schema-changes/withdraw-column`（撤回），填字段即可试调用：
  - `ticket_no`：变更单号（幂等键；撤回时填原加列单号）
  - `column_name`：列名（撤回时必须是该单添加的列）
  - `wait_timeout_ms`：等锁总时限（毫秒）

也可以用 curl：

```bash
curl -s -X POST http://localhost:8000/schema-changes/add-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"deploy_note","wait_timeout_ms":5000}'
```

成功回执示例：

```json
{
  "receipt_no": "9f2c…",
  "ticket_no": "CHG-20261123-001",
  "table_name": "public.orders",
  "column_name": "deploy_note",
  "column_type": "text",
  "nullable": true,
  "status": "success",
  "message": "已执行：可空 text 列已添加，加列与回执在同一事务中提交",
  "attempts": 1,
  "accepted_at": "2026-11-23T08:00:00.001234+00:00",
  "finished_at": "2026-11-23T08:00:00.010123+00:00"
}
```

## 撤回新列（应用改版取消后）

```bash
curl -s -X POST http://localhost:8000/schema-changes/withdraw-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"deploy_note","wait_timeout_ms":5000}'
```

撤回回执示例（`status` 取值：`withdrawn` / `rejected_in_use` / `not_executed`）：

```json
{
  "receipt_no": "5a71…",
  "ticket_no": "CHG-20261123-001",
  "table_name": "public.orders",
  "column_name": "deploy_note",
  "status": "withdrawn",
  "message": "已撤回：该列启用后从未出现已提交的非空写入，列已删除；删列与撤回回执在同一事务中提交",
  "attempts": 1,
  "accepted_at": "2026-11-23T09:00:00.001234+00:00",
  "finished_at": "2026-11-23T09:00:00.020123+00:00"
}
```

撤回规则：

- **只受理本服务添加的列**：加列成功时在 `schema_change_columns` 登记；
  普通 SQL 自建的同名列、或加列未成功（`not_executed`）的单号一律 `409`。
- **非空写入即永久失去资格**：列启用后，普通 SQL 向该列 `INSERT` 非空值或
  `UPDATE` 写为非空值并**提交**，此后即使再清空也不能撤回。判定依据是加列时
  安装在列上的触发器写入的 `online_ddl_column_usage` 日志；登记与业务写入同事务，
  所以**回滚的写入不影响资格**。
- **先提交的写入挡住删列**：撤回先 `LOCK TABLE … IN ACCESS EXCLUSIVE MODE`，
  已在进行中的写事务先完成；拿到锁后重新检查使用日志。因此先提交的非空写入
  一定被看见——接口保留该列并返回 `rejected_in_use` 与原因。
- **不回退重试**：`not_executed`（等锁总时限内没拿到表锁，列未改动）不落回执，
  可稍后重试；`withdrawn` / `rejected_in_use` 是终态，同单重试只返回原回执。

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/schema-changes/add-column` | 受理加列变更单 |
| `POST` | `/schema-changes/withdraw-column` | 撤回由本服务添加的列 |
| `GET` | `/receipts/{ticket_no}` | 按单号查询**加列**回执（撤回后照常可查） |
| `GET` | `/receipts/{ticket_no}/withdraw` | 按单号查询**撤回**回执 |
| `GET` | `/tables/columns` | 查看目标表现有列 |
| `GET` | `/health` | 健康检查 |

## 验证「锁忙重试 / 超时不执行」

1. 开一个长读事务，持有 `orders` 的 ACCESS SHARE 锁（模拟长读事务查部署记录）：

   ```bash
   docker compose exec db psql -U app -d appdb
   ```

   ```sql
   BEGIN;
   SELECT count(*) FROM orders;   -- 事务不提交，锁一直持有
   ```

2. 另开终端调用 API（总时限 3 秒）：

   ```bash
   curl -s -X POST http://localhost:8000/schema-changes/add-column \
     -H 'Content-Type: application/json' \
     -d '{"ticket_no":"CHG-002","column_name":"remark","wait_timeout_ms":3000}'
   ```

   约 3 秒后返回 `"status": "not_executed"` 的回执；期间每次抢锁最多在锁队列里
   停 100ms，其余时间普通 `SELECT` 照常通过（可在第三个终端反复查询验证）。

3. 在 psql 里 `ROLLBACK;` 释放锁。此时列**并未**加上（未执行），且单号 `CHG-002`
   已作废：同单号同列名只会返回原来的「未执行」回执，换列名则 `409` 拒收。

4. 换个新单号再调用即可成功加列。

## 验证幂等与重启

```bash
# 同一单号同一列名：返回与首次完全相同的回执（同一 receipt_no）
curl -s -X POST http://localhost:8000/schema-changes/add-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"deploy_note","wait_timeout_ms":5000}'

# 重启服务后再次调用，仍返回原回执
docker compose restart app

# 已受理的单号换列名 → 409
curl -s -X POST http://localhost:8000/schema-changes/add-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"other_col","wait_timeout_ms":5000}'
```

## 验证撤回

SQL 写入请在 `docker compose exec db psql -U app -d appdb` 中执行。下面用
`CHG-20261123-001` / `deploy_note` 演示（先按上文加列成功）。

```bash
# 1) 无任何非空写入：撤回成功，列被删除
curl -s -X POST http://localhost:8000/schema-changes/withdraw-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"deploy_note","wait_timeout_ms":5000}'
# => {"status":"withdrawn", ...}

# 2) 原加列回执照常可查
curl -s http://localhost:8000/receipts/CHG-20261123-001

# 3) 重启后用原单号重试：返回同一份撤回回执（receipt_no 不变）
docker compose restart app
curl -s -X POST http://localhost:8000/schema-changes/withdraw-column \
  -H 'Content-Type: application/json' \
  -d '{"ticket_no":"CHG-20261123-001","column_name":"deploy_note","wait_timeout_ms":5000}'
```

验证「非空写入永久取消资格」：

```sql
-- 用新单号 CHG-003 加列 remark，然后在 psql 中：
UPDATE orders SET remark = 'hi' WHERE order_no = 'SO-2026-0001';
UPDATE orders SET remark = NULL  WHERE order_no = 'SO-2026-0001';  -- 又清空
-- 撤回 CHG-003/remark => status = rejected_in_use，列保留
```

- 若上面的 `UPDATE` 换成 `BEGIN; …; ROLLBACK;`，则不登记使用情况，撤回仍会成功。
- 撤回与写入并发时：让写事务先 `UPDATE … remark='x'` 但不提交，再调用撤回。
  撤回会在表锁上等待；写事务一旦提交，撤回重新检查使用日志并拒绝删列。

### 自动化回归测试

```bash
# 在已启动的 compose 环境中跑（使用独立的 test profile）
docker compose run --rm tests
```

测试用 FastAPI `TestClient` 直接调用接口，并用独立的 libpq 连接模拟普通 SQL 的
提交/回滚与并发写入，覆盖：清空后仍拒绝撤回、回滚写入不影响资格、先提交的写入
挡住删列、两笔事务写同一列不同记录不互相等待、撤回回执幂等重放、只受理本服务
添加的列等。测试会反复加列/删列，请只在演示库运行。

## 设计要点

- **每次最多在锁队列等 100ms**：`SET LOCAL lock_timeout = '100ms'`（仅本事务生效，
  连接归还连接池后不残留）。PostgreSQL 的锁队列是排他的——排队的 `ALTER TABLE`
  会堵住后来的 `SELECT`，所以必须把单次排队时间压短。
- **两次尝试之间不持锁**：超时后事务回滚、停顿 40~120ms 再试，普通查询得以通过。
- **原子性**：`ALTER TABLE` 与回执 `UPDATE` 同事务提交；进程崩溃时事务整体回滚，
  不会出现「列加了但回执丢了」或反之。
- **幂等**：`ticket_no` 是回执表主键。并发同单号只有一方能 `INSERT … ON CONFLICT
  DO NOTHING` 抢占成功，另一方等待并返回同一回执。
- **重启恢复**：启动时清理残留的 `processing` 占位记录（其事务已随连接断开回滚，
  列并未加上，允许重新受理）；已办结的回执原样保留。
- 单号一旦出具「未执行」回执即作废，防止「超时后又被重放加列」造成账实不符。
- **撤回资格以加列登记为准**：加列成功时同一事务写入 `schema_change_columns`，
  撤回只认这里的登记；普通 SQL 自建的同名列不会被误删。
- **非空写入登记用触发器**：加列时在目标列上建立 `AFTER INSERT/UPDATE OF` 行触发器，
  把非空写入追加到 `online_ddl_column_usage`。登记与业务写入同事务，因此回滚即消失。
- **撤回的锁顺序**：先取 `ACCESS EXCLUSIVE` 表锁、再读使用日志、后删列，三步在同一
  事务内。表锁使撤回与普通写事务全序化：先提交的写入必然被看到；锁之后的写入
  只能等撤回提交（列已删，写入会报列不存在）。
- **使用日志避免写写等待**：日志表不设主键/唯一索引，触发器只做「查无则插」的堆追加，
  两笔事务写同一列的不同记录不会因登记而互相阻塞。
- **撤回回执同事务落库**：`DROP COLUMN`、摘除触发器、`status='withdrawn'` 与撤回回执
  `UPDATE` 同事务提交；`in_use` 拒绝结论也在同一事务内以条件更新落库，并发重试
  各自读回同一份回执，不会产生第二份。

## 目录结构

```
├── app/main.py             # FastAPI 应用（加列 + 撤回全部逻辑）
├── db/init/01_init.sql     # 样例表 orders 及示例数据（首次启动自动执行）
├── tests/test_withdraw.py  # 撤回/并发语义回归测试
├── Dockerfile
├── docker-compose.yml      # app + postgres:16 一键启动；tests profile 跑回归
├── requirements.txt
└── requirements-dev.txt    # 含测试依赖
```
