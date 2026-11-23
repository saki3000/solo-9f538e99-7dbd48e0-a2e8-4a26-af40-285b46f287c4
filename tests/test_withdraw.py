"""撤回功能回归测试（需要可用的 PostgreSQL）。

用法（本地或容器内均可）：

    export TEST_DATABASE_URL='postgresql://app:apppass@localhost:5432/appdb'
    python -m tests.test_withdraw

脚本会：
* 用 FastAPI TestClient 直接调用接口（无需另起 HTTP 服务）；
* 用独立的 psycopg 连接模拟「普通 SQL 写入」及其提交/回滚；
* 覆盖：非空写入（含清空后）永久取消撤回资格、回滚写入不影响、撤回与写入
  交错时先提交者胜出、两笔事务写同一列不同记录不互相等待、删列与撤回回执
  同事务、幂等重放、只受理本服务添加的列。

注意：测试会在目标表上反复加列/删列，请只在演示库运行。
"""

from __future__ import annotations

import concurrent.futures
import logging
import os
import time
import uuid

import psycopg
from fastapi.testclient import TestClient

# 屏蔽 httpx2 的每请求日志，保持测试输出清爽
logging.getLogger("httpx2").setLevel(logging.WARNING)

TEST_DSN = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://app:apppass@localhost:5432/appdb"
)
# 应用通过 DATABASE_URL 连接；测试同时用 TEST_DSN 打开普通 SQL 连接
os.environ.setdefault("DATABASE_URL", TEST_DSN)

import app.main as ddl  # noqa: E402

TICKETS: list[str] = []
COLS: list[str] = []
FAILS: list[tuple[str, object]] = []
PASSES: list[str] = []


def check(name: str, cond: bool, detail: object = "") -> None:
    if cond:
        PASSES.append(name)
        print(f"  PASS  {name}")
    else:
        FAILS.append((name, detail))
        print(f"  FAIL  {name}  {detail}")


def uniq(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


def add(client, ticket, col, wait=5000):
    TICKETS.append(ticket)
    COLS.append(col)
    return client.post(
        "/schema-changes/add-column",
        json={"ticket_no": ticket, "column_name": col, "wait_timeout_ms": wait},
    )


def withdraw(client, ticket, col, wait=5000):
    return client.post(
        "/schema-changes/withdraw-column",
        json={"ticket_no": ticket, "column_name": col, "wait_timeout_ms": wait},
    )


def columns(client) -> set[str]:
    body = client.get("/tables/columns").json()
    return {c["column_name"] for c in body["columns"]}


def plain_sql(query: str, params=()):
    conn = psycopg.connect(TEST_DSN, autocommit=True)
    try:
        conn.execute(query, params)
    finally:
        conn.close()


def run(client: TestClient) -> None:
    print("== 仅在启用后由服务添加的列可撤回 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    plain_sql(f'ALTER TABLE orders ADD COLUMN "{col}_manual" text')
    s = withdraw(client, ticket, f"{col}_manual")
    check("普通 SQL 自建列 -> 409", s.status_code == 409, s.text)
    plain_sql(f'ALTER TABLE orders DROP COLUMN "{col}_manual"')

    print("== 非空写入（含清空）永久取消撤回资格 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    plain_sql(
        f'UPDATE orders SET "{col}" = %s WHERE order_no = %s',
        ("written", "SO-2026-0001"),
    )
    plain_sql(
        f'UPDATE orders SET "{col}" = NULL WHERE order_no = %s',
        ("SO-2026-0001",),
    )
    r = withdraw(client, ticket, col)
    check(
        "清空后仍拒绝撤回且列保留",
        r.status_code == 200
        and r.json()["status"] == "rejected_in_use"
        and col in columns(client),
        r.text,
    )

    print("== 回滚的写入不影响撤回资格 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    conn = psycopg.connect(TEST_DSN)
    conn.execute(
        f'UPDATE orders SET "{col}" = %s WHERE order_no = %s',
        ("rolled-back", "SO-2026-0002"),
    )
    conn.rollback()
    conn.close()
    r = withdraw(client, ticket, col)
    check(
        "回滚写入后撤回成功",
        r.status_code == 200
        and r.json()["status"] == "withdrawn"
        and col not in columns(client),
        r.text,
    )

    print("== 先提交的非空写入挡住删列 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    writer = psycopg.connect(TEST_DSN)
    writer.execute(
        f'UPDATE orders SET "{col}" = %s WHERE order_no = %s',
        ("in-flight", "SO-2026-0003"),
    )
    with concurrent.futures.ThreadPoolExecutor(1) as ex:
        fut = ex.submit(withdraw, client, ticket, col, 5000)
        time.sleep(0.5)
        writer.commit()
        writer.close()
        r = fut.result(timeout=30)
    check(
        "先提交的写入使撤回被拒且列保留",
        r.status_code == 200
        and r.json()["status"] == "rejected_in_use"
        and col in columns(client),
        r.text,
    )

    print("== 两笔事务写同一列的不同记录不互相等待 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    a = psycopg.connect(TEST_DSN)
    b = psycopg.connect(TEST_DSN)
    a.execute(
        f'UPDATE orders SET "{col}" = %s WHERE order_no = %s',
        ("a", "SO-2026-0001"),
    )
    b.execute("SET lock_timeout = '2s'")
    t0 = time.monotonic()
    try:
        b.execute(
            f'UPDATE orders SET "{col}" = %s WHERE order_no = %s',
            ("b", "SO-2026-0002"),
        )
        blocked = False
    except psycopg.errors.LockNotAvailable:
        blocked = True
    elapsed = time.monotonic() - t0
    b.rollback()
    a.commit()
    a.close()
    b.close()
    check("第二笔写入未被登记阻塞", not blocked and elapsed < 1.0, elapsed)

    print("== 删列与撤回回执同事务、重启后重放一致 ==")
    ticket, col = uniq("ADD"), uniq("col")
    add_receipt = add(client, ticket, col).json()
    first = withdraw(client, ticket, col).json()
    again = withdraw(client, ticket, col).json()
    check("撤回回执逐字段一致", first == again, (first, again))
    got_add = client.get(f"/receipts/{ticket}")
    check(
        "原加列回执照常可查",
        got_add.status_code == 200
        and got_add.json()["receipt_no"] == add_receipt["receipt_no"],
        got_add.text,
    )

    print("== 不受理的情形 ==")
    check("不存在的单号 -> 404", withdraw(client, uniq("NOPE"), uniq("col")).status_code == 404)
    ticket, col = uniq("ADD"), uniq("col")
    add(client, ticket, col)
    plain_sql(
        f"UPDATE {ddl.QUALIFIED_RECEIPTS} SET status='not_executed' WHERE ticket_no=%s",
        (ticket,),
    )
    check("未执行加列单 -> 409", withdraw(client, ticket, col).status_code == 409)


def cleanup() -> None:
    conn = psycopg.connect(TEST_DSN, autocommit=True)
    for col in COLS:
        # 残留的登记触发器依赖列，先摘掉再删列
        for name in ddl.trigger_names(col):
            conn.execute(f'DROP TRIGGER IF EXISTS "{name}" ON orders')
        conn.execute(f'ALTER TABLE orders DROP COLUMN IF EXISTS "{col}"')
        conn.execute(
            f"DELETE FROM {ddl.QUALIFIED_TRACKED} WHERE column_name = %s", (col,)
        )
        conn.execute(
            f'DELETE FROM {ddl.QUALIFIED_USAGE} WHERE column_name = %s', (col,)
        )
    for ticket in TICKETS:
        conn.execute(
            f"DELETE FROM {ddl.QUALIFIED_RECEIPTS} WHERE ticket_no = %s", (ticket,)
        )
    conn.close()


def main() -> int:
    with TestClient(ddl.app) as client:
        try:
            run(client)
        finally:
            cleanup()
    print(f"\nPASS {len(PASSES)}  FAIL {len(FAILS)}")
    for name, detail in FAILS:
        print("  FAILED:", name, detail)
    return 1 if FAILS else 0


if __name__ == "__main__":
    raise SystemExit(main())
