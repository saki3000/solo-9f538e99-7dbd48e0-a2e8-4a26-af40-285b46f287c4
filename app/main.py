"""在线改表（Online DDL）服务

为指定 PostgreSQL 表在线添加「可空 text 列」，并支持在应用改版取消后，由值班员
凭成功的加列单号撤回该服务添加的新列。语义如下：

加列
----
* 锁忙重试：每次尝试在数据库锁队列中最多等待 100ms（lock_timeout），
  超时即回滚、退出锁队列，稍作停顿后重试；两次尝试之间不持有任何锁，
  普通查询可以正常通过。
* 总时限：从受理时刻起，累计等待超过「等锁总时限」仍未拿到锁，
  出具「未执行」回执，且该单号此后不可再用于加列。
* 原子提交：加列（ALTER TABLE）与成功回执在同一事务中提交，
  要么同时生效，要么同时回滚。
* 幂等回执：回执持久化在 PostgreSQL 中。服务重启后，
  同单号同列名返回原回执；已受理的单号换列名一律拒收。

撤回
----
* 只受理本服务在撤回功能启用后成功添加的列：变更单必须处于 ``success``
  状态，且该列在 ``schema_change_columns`` 中有由本服务写入的加列登记。
* 撤回资格以「该列启用后是否出现过非空写入」为准。加列时会在列上安装
  行级触发器，把任何非空写入（INSERT 非空值、UPDATE 写为非空值）登记到
  使用情况日志表。登记与业务写入处于同一事务，因此：
  - 普通 SQL 写入非空值并提交后，即使后来清空，该列永久不可撤回；
  - 回滚（未提交）的写入随事务一起回滚，不影响撤回资格。
* 使用情况日志只在首次非空写入时落一条记录（查无则插），没有唯一索引/主键
  冲突，也不对该列加行锁，两笔事务给不同记录填同一列时不会互相等待。
* 撤回与写入并发：撤回事务先以 ``LOCK TABLE ... IN ACCESS EXCLUSIVE MODE``
  取得表锁（同样受 100ms 锁等待上限与总时限约束），这会等待已在进行中的
  写入事务结束；拿到锁后再以新快照检查使用情况日志，因此先提交的非空写入
  一定挡住删列。此时接口保留该列，并出具「因已使用不撤回」的回执。
* 删列、摘除触发器与撤回回执在同一事务中提交。重启后用原单号重试仍返回
  同一份撤回回执（同一回执编号/时间戳），原加列回执照常可查。
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import random
import re
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from psycopg import errors
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field, field_validator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("online-ddl")

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://app:apppass@localhost:5432/appdb"
)
DB_SCHEMA = os.environ.get("DB_SCHEMA", "public")
TARGET_TABLE = os.environ.get("TARGET_TABLE", "orders")

# 每次尝试在数据库锁队列中的最大等待时间（毫秒）
LOCK_QUEUE_TIMEOUT_MS = 100
# 两次尝试之间的停顿区间（秒）：不持锁，让普通查询从锁队列中通过
RETRY_PAUSE_RANGE_S = (0.04, 0.12)

IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
if not IDENT_RE.fullmatch(TARGET_TABLE) or not IDENT_RE.fullmatch(DB_SCHEMA):
    raise RuntimeError(f"非法的表名/模式名配置: {DB_SCHEMA}.{TARGET_TABLE}")

QUALIFIED_TABLE = f'"{DB_SCHEMA}"."{TARGET_TABLE}"'

# 使用情况日志表：某列首次出现非空写入时落一条记录。故意不建主键/唯一索引，
# 并发写入只做堆追加，不因「登记使用情况」而互相等待。
USAGE_TABLE = "online_ddl_column_usage"
QUALIFIED_USAGE = f'"{DB_SCHEMA}"."{USAGE_TABLE}"'
# 跟踪列使用情况的触发器函数（每列各挂一对 row-level 触发器）
USAGE_TRIGGER_FN = "online_ddl_track_column_usage"

# 撤回结论占用的单据状态（与加列状态存在同一列）
WITHDRAW_STATUSES = ("withdrawn", "in_use")

# 服务自身的表（全部模式限定，支持非 public 的 DB_SCHEMA）
RECEIPTS_TABLE = "schema_change_receipts"
TRACKED_TABLE = "schema_change_columns"
QUALIFIED_RECEIPTS = f'"{DB_SCHEMA}"."{RECEIPTS_TABLE}"'
QUALIFIED_TRACKED = f'"{DB_SCHEMA}"."{TRACKED_TABLE}"'


CREATE_RECEIPTS_SQL = f"""
CREATE TABLE IF NOT EXISTS {QUALIFIED_RECEIPTS} (
    ticket_no        TEXT PRIMARY KEY,
    column_name      TEXT NOT NULL,
    status           TEXT NOT NULL,
    receipt          TEXT,
    withdraw_receipt TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

# 兼容旧版本库（旧版没有 withdraw_receipt、状态约束只允许三种加列状态）。
# 用 DO 块保证幂等：约束已能容纳新状态时就不再 DROP/ADD，避免每次启动
# 都对回执表取 ACCESS EXCLUSIVE 锁。
MIGRATE_RECEIPTS_SQL = (
    f"ALTER TABLE {QUALIFIED_RECEIPTS} "
    "ADD COLUMN IF NOT EXISTS withdraw_receipt TEXT",
    f"""
    DO $$
    DECLARE
        def text;
    BEGIN
        SELECT pg_get_constraintdef(c.oid) INTO def
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE t.relname = '{RECEIPTS_TABLE}'
          AND n.nspname = '{DB_SCHEMA}'
          AND c.contype = 'c'
          AND c.conname = 'schema_change_receipts_status_check';
        IF def IS NULL OR def NOT LIKE '%withdrawn%' THEN
            ALTER TABLE {QUALIFIED_RECEIPTS}
                DROP CONSTRAINT IF EXISTS schema_change_receipts_status_check;
            ALTER TABLE {QUALIFIED_RECEIPTS}
                ADD CONSTRAINT schema_change_receipts_status_check
                CHECK (status IN ('processing', 'success', 'not_executed',
                                  'withdrawn', 'in_use'));
        END IF;
    END
    $$
    """,
)

# 本服务成功添加过的列（撤回资格的唯一来源）。功能启用后才会写入。
CREATE_TRACKED_COLUMNS_SQL = f"""
CREATE TABLE IF NOT EXISTS {QUALIFIED_TRACKED} (
    column_name  TEXT PRIMARY KEY,
    ticket_no    TEXT NOT NULL REFERENCES {QUALIFIED_RECEIPTS} (ticket_no),
    column_type  TEXT NOT NULL DEFAULT 'text',
    added_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    withdrawn_at TIMESTAMPTZ
)
"""

CREATE_USAGE_SQL = f"""
CREATE TABLE IF NOT EXISTS {QUALIFIED_USAGE} (
    column_name TEXT NOT NULL,
    seen_at     TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

CREATE_USAGE_INDEX_SQL = (
    f"CREATE INDEX IF NOT EXISTS online_ddl_column_usage_column_idx "
    f"ON {QUALIFIED_USAGE} (column_name)"
)

# 登记非空写入。函数随业务写入事务提交/回滚，因此回滚的写入不会留痕；
# SECURITY DEFINER 让普通业务账号无需直接写登记表。
#
# 每个事务最多留一条记录（先查后插；并发首写各插一条也无妨），避免常规写入
# 持续膨胀日志，同时不引入唯一索引/行锁，写写之间不会互相等待。
CREATE_USAGE_FN_SQL = f"""
CREATE OR REPLACE FUNCTION {DB_SCHEMA}.{USAGE_TRIGGER_FN}()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM {QUALIFIED_USAGE} WHERE column_name = TG_ARGV[0]
    ) THEN
        INSERT INTO {QUALIFIED_USAGE} (column_name, seen_at)
        VALUES (TG_ARGV[0], now());
    END IF;
    RETURN NULL;
END
$$
"""


def trigger_names(column_name: str) -> tuple[str, str]:
    """每列一对触发器的确定性名称（受 PG 63 字节标识符长度限制）。"""
    digest = hashlib.sha1(column_name.encode("utf-8")).hexdigest()[:16]
    return f"online_ddl_use_i_{digest}", f"online_ddl_use_u_{digest}"


def create_usage_triggers_sql(column_name: str) -> list[str]:
    """为指定列安装 INSERT/UPDATE 非空写入的登记触发器。

    UPDATE 用「新值非空且与旧值不同」而非 ``UPDATE OF``：后者对多列赋值、
    ``UPDATE ... SET col = col`` 等写法并不可靠；直接比较新旧值能覆盖所有
    「写入了非空值」的情形（包括把 NULL 改成非空）。
    """
    ins_name, upd_name = trigger_names(column_name)
    fn = f"{DB_SCHEMA}.{USAGE_TRIGGER_FN}"
    return [
        f'DROP TRIGGER IF EXISTS "{ins_name}" ON {QUALIFIED_TABLE}',
        f'DROP TRIGGER IF EXISTS "{upd_name}" ON {QUALIFIED_TABLE}',
        f"""
        CREATE TRIGGER "{ins_name}"
            AFTER INSERT ON {QUALIFIED_TABLE}
            FOR EACH ROW
            WHEN (NEW."{column_name}" IS NOT NULL)
            EXECUTE FUNCTION {fn}('{column_name}')
        """,
        f"""
        CREATE TRIGGER "{upd_name}"
            AFTER UPDATE ON {QUALIFIED_TABLE}
            FOR EACH ROW
            WHEN (NEW."{column_name}" IS NOT NULL
                  AND NEW."{column_name}" IS DISTINCT FROM OLD."{column_name}")
            EXECUTE FUNCTION {fn}('{column_name}')
        """,
    ]


def drop_usage_triggers_sql(column_name: str) -> list[str]:
    ins_name, upd_name = trigger_names(column_name)
    return [
        f'DROP TRIGGER IF EXISTS "{ins_name}" ON {QUALIFIED_TABLE}',
        f'DROP TRIGGER IF EXISTS "{upd_name}" ON {QUALIFIED_TABLE}',
    ]


pool: ConnectionPool


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@contextmanager
def db_conn():
    """借出一条连接：正常退出则提交，异常则回滚，始终归还连接池。"""
    with pool.connection() as conn:
        try:
            yield conn
            conn.commit()
        except BaseException:
            try:
                conn.rollback()
            except Exception:
                pass
            raise


def create_pool_with_retry(retries: int = 30, delay: float = 1.0) -> ConnectionPool:
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            p = ConnectionPool(
                DATABASE_URL,
                min_size=1,
                max_size=10,
                kwargs={"row_factory": dict_row, "autocommit": False},
            )
            with p.connection() as conn:
                conn.execute("SELECT 1")
            log.info("数据库连接池已就绪")
            return p
        except Exception as exc:  # noqa: BLE001
            last = exc
            log.info("等待数据库就绪 (%d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"数据库不可用: {last}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = create_pool_with_retry()
    with db_conn() as conn:
        conn.execute(CREATE_RECEIPTS_SQL)
        for stmt in MIGRATE_RECEIPTS_SQL:
            conn.execute(stmt)
        conn.execute(CREATE_TRACKED_COLUMNS_SQL)
        conn.execute(CREATE_USAGE_SQL)
        conn.execute(CREATE_USAGE_INDEX_SQL)
        conn.execute(CREATE_USAGE_FN_SQL)
        # 上次进程退出时仍停留在 processing 的单据：其事务已随连接断开而回滚，
        # 列并未真正加上，删除占位记录，允许该单号重新受理。
        cur = conn.execute(
            f"DELETE FROM {QUALIFIED_RECEIPTS} WHERE status = 'processing'"
        )
        if cur.rowcount:
            log.warning("清理了 %d 条上次中断的处理中记录", cur.rowcount)
    yield
    pool.close()


app = FastAPI(
    title="在线改表服务（Online DDL）",
    description=__doc__,
    version="2.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------- models


class AddColumnRequest(BaseModel):
    ticket_no: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="变更单号（全局唯一，作为幂等键）",
        examples=["CHG-20261123-001"],
    )
    column_name: str = Field(
        ...,
        pattern=r"^[a-z_][a-z0-9_]{0,62}$",
        description="要新增的列名（小写字母/数字/下划线；可空 text 列）",
        examples=["deploy_note"],
    )
    wait_timeout_ms: int = Field(
        ...,
        ge=0,
        le=3_600_000,
        description="等锁总时限（毫秒）：从受理时刻起，累计等待表锁的上限",
        examples=[5000],
    )

    @field_validator("ticket_no")
    @classmethod
    def _strip_ticket(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("变更单号不能为空")
        return v


class WithdrawColumnRequest(BaseModel):
    ticket_no: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="原加列变更单号（撤回的幂等键）",
        examples=["CHG-20261123-001"],
    )
    column_name: str = Field(
        ...,
        pattern=r"^[a-z_][a-z0-9_]{0,62}$",
        description="要撤回的列名（必须是该单成功添加的列）",
        examples=["deploy_note"],
    )
    wait_timeout_ms: int = Field(
        5000,
        ge=0,
        le=3_600_000,
        description="等锁总时限（毫秒）：从受理时刻起，累计等待表锁的上限",
        examples=[5000],
    )

    @field_validator("ticket_no")
    @classmethod
    def _strip_ticket(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("变更单号不能为空")
        return v


class AddColumnReceipt(BaseModel):
    receipt_no: str = Field(description="回执编号")
    ticket_no: str = Field(description="变更单号")
    table_name: str = Field(description="目标表")
    column_name: str = Field(description="列名")
    column_type: str = Field(description="列类型")
    nullable: bool = Field(description="是否可空")
    status: Literal["success", "not_executed"] = Field(description="执行结果")
    message: str = Field(description="结果说明")
    attempts: int = Field(description="抢锁尝试次数")
    accepted_at: str = Field(description="受理时间（UTC）")
    finished_at: str = Field(description="办结时间（UTC）")


class WithdrawColumnReceipt(BaseModel):
    receipt_no: str = Field(description="撤回回执编号")
    ticket_no: str = Field(description="原加列变更单号")
    table_name: str = Field(description="目标表")
    column_name: str = Field(description="列名")
    status: Literal["withdrawn", "rejected_in_use", "not_executed"] = Field(
        description="撤回结果：已撤回 / 因已使用而保留 / 未执行"
    )
    message: str = Field(description="结果说明")
    attempts: int = Field(description="抢锁尝试次数")
    accepted_at: str = Field(description="受理时间（UTC）")
    finished_at: str = Field(description="办结时间（UTC）")


# ---------------------------------------------------------------- db helpers


def get_ticket(ticket_no: str) -> dict | None:
    with db_conn() as conn:
        return conn.execute(
            f"SELECT ticket_no, column_name, status, receipt, withdraw_receipt "
            f"FROM {QUALIFIED_RECEIPTS} WHERE ticket_no = %s",
            (ticket_no,),
        ).fetchone()


def try_claim(ticket_no: str, column_name: str) -> bool:
    """插入 processing 占位记录抢占单号；已存在则返回 False。"""
    with db_conn() as conn:
        row = conn.execute(
            f"""
            INSERT INTO {QUALIFIED_RECEIPTS} (ticket_no, column_name, status)
            VALUES (%s, %s, 'processing')
            ON CONFLICT (ticket_no) DO NOTHING
            RETURNING ticket_no
            """,
            (ticket_no, column_name),
        ).fetchone()
    return row is not None


def release_claim(ticket_no: str) -> None:
    """加列未发生（如列已存在等校验失败）时释放单号占位。"""
    try:
        with db_conn() as conn:
            conn.execute(
                f"DELETE FROM {QUALIFIED_RECEIPTS} "
                "WHERE ticket_no = %s AND status = 'processing'",
                (ticket_no,),
            )
    except Exception:  # noqa: BLE001
        log.exception("释放单号占位失败: %s", ticket_no)


def wait_for_final(ticket_no: str, timeout_s: float) -> dict | None:
    """等待同一单号的并发请求产出最终回执。"""
    deadline = time.monotonic() + timeout_s
    while True:
        row = get_ticket(ticket_no)
        if row is None or row["status"] != "processing":
            return row
        if time.monotonic() >= deadline:
            return row
        time.sleep(0.1)


def build_receipt(
    ticket_no: str,
    column_name: str,
    status: str,
    message: str,
    attempts: int,
    accepted_at: datetime,
    finished_at: datetime,
) -> dict:
    return {
        "receipt_no": uuid.uuid4().hex,
        "ticket_no": ticket_no,
        "table_name": f"{DB_SCHEMA}.{TARGET_TABLE}",
        "column_name": column_name,
        "column_type": "text",
        "nullable": True,
        "status": status,
        "message": message,
        "attempts": attempts,
        "accepted_at": accepted_at.isoformat(),
        "finished_at": finished_at.isoformat(),
    }


def replay(row: dict, column_name: str) -> AddColumnReceipt:
    """已受理的单号：同列名返回原回执，换列名一律拒收。"""
    if row["column_name"] != column_name:
        raise HTTPException(
            status_code=409,
            detail=(
                f"变更单 {row['ticket_no']} 已受理（列 "
                f"{row['column_name']}，状态 {row['status']}），"
                "同一单号不允许更换列名"
            ),
        )
    return AddColumnReceipt(**json.loads(row["receipt"]))


# ---------------------------------------------------------------- add column


def run_change(
    req: AddColumnRequest, accepted_at: datetime, deadline: float
) -> AddColumnReceipt:
    """抢锁重试循环：成功则加列与回执同事务提交；超时则出具未执行回执。"""
    ticket_no, column_name = req.ticket_no, req.column_name
    attempts = 0

    while True:
        remaining_ms = (deadline - time.monotonic()) * 1000
        if remaining_ms <= 0:
            break
        # 每次尝试在数据库锁队列中最多等 100ms（且不超过剩余总时限）
        lock_ms = max(1, min(LOCK_QUEUE_TIMEOUT_MS, math.ceil(remaining_ms)))
        attempts += 1
        try:
            with db_conn() as conn:
                # set_config(..., is_local=true)：仅本事务生效，连接归还池后不残留
                conn.execute(
                    "SELECT set_config('lock_timeout', %s, true)", (f"{lock_ms}ms",)
                )
                conn.execute(
                    f'ALTER TABLE {QUALIFIED_TABLE} ADD COLUMN "{column_name}" text'
                )
                # 使用情况日志：从这一次「启用」开始重新计数（清掉同名列的旧日志）
                conn.execute(
                    f"DELETE FROM {QUALIFIED_USAGE} WHERE column_name = %s",
                    (column_name,),
                )
                # 非空写入登记触发器与加列在同一事务中生效，中间不存在
                # 「列已可见但没有触发器」的窗口。
                for stmt in create_usage_triggers_sql(column_name):
                    conn.execute(stmt)
                # 登记本服务添加的列（撤回资格的唯一来源）
                conn.execute(
                    f"""
                    INSERT INTO {QUALIFIED_TRACKED}
                        (column_name, ticket_no, column_type, added_at, withdrawn_at)
                    VALUES (%s, %s, 'text', now(), NULL)
                    ON CONFLICT (column_name) DO UPDATE
                        SET ticket_no = EXCLUDED.ticket_no,
                            column_type = EXCLUDED.column_type,
                            added_at = EXCLUDED.added_at,
                            withdrawn_at = NULL
                    """,
                    (column_name, ticket_no),
                )
                receipt = build_receipt(
                    ticket_no,
                    column_name,
                    "success",
                    "已执行：可空 text 列已添加，加列与回执在同一事务中提交",
                    attempts,
                    accepted_at,
                    utcnow(),
                )
                # 加列与成功回执在同一事务中提交
                conn.execute(
                    f"UPDATE {QUALIFIED_RECEIPTS} "
                    "SET status = 'success', receipt = %s, updated_at = now() "
                    "WHERE ticket_no = %s",
                    (json.dumps(receipt, ensure_ascii=False), ticket_no),
                )
            log.info(
                "单号 %s：列 %s 添加成功（第 %d 次尝试）",
                ticket_no, column_name, attempts,
            )
            return AddColumnReceipt(**receipt)
        except errors.LockNotAvailable:
            # 本次尝试已回滚，不持有任何锁；停顿片刻让普通查询通过后再重试
            remaining_ms = (deadline - time.monotonic()) * 1000
            if remaining_ms <= 0:
                break
            log.info(
                "单号 %s：第 %d 次尝试未拿到锁（%dms 内），稍后重试",
                ticket_no, attempts, lock_ms,
            )
            time.sleep(min(random.uniform(*RETRY_PAUSE_RANGE_S), remaining_ms / 1000))
        except errors.DuplicateColumn:
            release_claim(ticket_no)
            raise HTTPException(
                status_code=409,
                detail=f"列 {column_name} 已存在于表 {DB_SCHEMA}.{TARGET_TABLE}",
            )
        except errors.UndefinedTable:
            release_claim(ticket_no)
            raise HTTPException(
                status_code=404,
                detail=f"目标表 {DB_SCHEMA}.{TARGET_TABLE} 不存在",
            )
        except Exception:
            release_claim(ticket_no)
            raise

    # 从受理起到时仍未拿到锁：出具「未执行」回执，此后该单号不可再加列
    receipt = build_receipt(
        ticket_no,
        column_name,
        "not_executed",
        "未执行：从受理起在等锁总时限内未获得表锁；该单号此后不可再用于加列",
        attempts,
        accepted_at,
        utcnow(),
    )
    with db_conn() as conn:
        conn.execute(
            f"UPDATE {QUALIFIED_RECEIPTS} "
            "SET status = 'not_executed', receipt = %s, updated_at = now() "
            "WHERE ticket_no = %s AND status = 'processing'",
            (json.dumps(receipt, ensure_ascii=False), ticket_no),
        )
    log.warning(
        "单号 %s：等锁总时限已到（尝试 %d 次），未执行", ticket_no, attempts
    )
    return AddColumnReceipt(**receipt)


# ---------------------------------------------------------------- withdraw

class _ColumnInUse(Exception):
    """该列启用后出现过已提交的非空写入，不能删列。"""


class _AlreadyWithdrawn(Exception):
    """该列已被撤回（并发请求或重放）。"""


class _NotTracked(Exception):
    """该列不是本服务添加（或该单号与该列不符），不受理撤回。"""


def _column_exists(conn, column_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s AND column_name = %s",
        (DB_SCHEMA, TARGET_TABLE, column_name),
    ).fetchone()
    return row is not None


def _usage_seen(conn, column_name: str) -> bool:
    """使用情况日志里是否有该列的非空写入记录。

    必须在取得 ACCESS EXCLUSIVE 表锁之后、以独立语句执行，这样快照里
    包含所有在拿到锁之前已提交的写入。
    """
    row = conn.execute(
        f"SELECT EXISTS (SELECT 1 FROM {QUALIFIED_USAGE} "
        "WHERE column_name = %s) AS seen",
        (column_name,),
    ).fetchone()
    return bool(row and row["seen"])


def _scan_nonnull(conn, column_name: str) -> bool:
    """兜底：直接扫描表内当前是否已有非空值（覆盖登记缺失的旧数据）。

    正常情况下每个本服务添加的列都挂着登记触发器，日志就是权威来源，
    不必扫全表；只有触发器缺失（如人工摘除）时才兜底扫描。
    """
    row = conn.execute(
        f"SELECT EXISTS (SELECT 1 FROM {QUALIFIED_TABLE} "
        f'WHERE "{column_name}" IS NOT NULL) AS seen'
    ).fetchone()
    return bool(row and row["seen"])


def _has_usage_triggers(conn, column_name: str) -> bool:
    ins_name, upd_name = trigger_names(column_name)
    row = conn.execute(
        "SELECT count(*) AS n FROM pg_trigger tg "
        "JOIN pg_class t ON t.oid = tg.tgrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = %s AND t.relname = %s "
        "AND tg.tgname IN (%s, %s) AND NOT tg.tgisinternal",
        (DB_SCHEMA, TARGET_TABLE, ins_name, upd_name),
    ).fetchone()
    return bool(row and row["n"] == 2)


def _column_was_used(conn, column_name: str) -> bool:
    """撤回判定：日志有记录即视为已使用；日志/触发器缺失时兜底扫描表内非空值。"""
    if _usage_seen(conn, column_name):
        return True
    if not _has_usage_triggers(conn, column_name):
        log.warning("列 %s 缺少使用登记触发器，改以全表扫描兜底判定", column_name)
        return _scan_nonnull(conn, column_name)
    return False


def _withdraw_receipt(
    ticket_no: str,
    column_name: str,
    status: str,
    message: str,
    attempts: int,
    accepted_at: datetime,
    finished_at: datetime,
) -> dict:
    return {
        "receipt_no": uuid.uuid4().hex,
        "ticket_no": ticket_no,
        "table_name": f"{DB_SCHEMA}.{TARGET_TABLE}",
        "column_name": column_name,
        "status": status,
        "message": message,
        "attempts": attempts,
        "accepted_at": accepted_at.isoformat(),
        "finished_at": finished_at.isoformat(),
    }


def _stored_withdraw_receipt(ticket_no: str) -> dict | None:
    row = get_ticket(ticket_no)
    if row and row["withdraw_receipt"]:
        return json.loads(row["withdraw_receipt"])
    return None


def _replay_stored(
    ticket_no: str, column_name: str, wait_s: float = 10.0
) -> WithdrawColumnReceipt:
    """返回已落库的撤回回执（重启后/并发重试时保证同一份回执）。

    并发请求可能刚刚才由另一方写入结论，因此短暂等待其可见，避免返回
    「终态却无回执」的假象。
    """
    deadline = time.monotonic() + wait_s
    while True:
        stored = _stored_withdraw_receipt(ticket_no)
        if stored is not None:
            break
        if time.monotonic() >= deadline:
            raise HTTPException(
                status_code=409,
                detail=f"变更单 {ticket_no} 已处于撤回终态，但未找到撤回回执",
            )
        time.sleep(0.05)
    if stored["column_name"] != column_name:
        raise HTTPException(status_code=409, detail="撤回回执对应的列名与该单不一致")
    return WithdrawColumnReceipt(**stored)


def run_withdraw(
    req: WithdrawColumnRequest, accepted_at: datetime, deadline: float
) -> WithdrawColumnReceipt:
    """撤回循环：删列与撤回回执同事务提交；被使用则保留列并说明原因。

    每一次尝试都在**同一个事务**里完成「取证 + 判定 + 写结论」：

    * 撤回成功：删列、摘触发器、置 withdrawn 状态、写撤回回执 一起提交；
    * 因已使用而拒绝：置 in_use 状态、写拒绝回执 一起提交（列保留）；
    * 不是本服务添加的列：不写任何结论，直接 409（可凭原单号再次尝试）。

    后用该单号重试时，只返回落库的那份回执，不会重新判定或产生第二份回执。
    """
    ticket_no, column_name = req.ticket_no, req.column_name
    attempts = 0

    while True:
        remaining_ms = (deadline - time.monotonic()) * 1000
        if remaining_ms <= 0:
            break
        lock_ms = max(1, min(LOCK_QUEUE_TIMEOUT_MS, math.ceil(remaining_ms)))
        attempts += 1
        try:
            with db_conn() as conn:
                conn.execute(
                    "SELECT set_config('lock_timeout', %s, true)", (f"{lock_ms}ms",)
                )
                # 1) 先做一次无锁校验，尽早拒绝不受理的撤回（不产生任何写入）。
                tracked = conn.execute(
                    f"SELECT ticket_no FROM {QUALIFIED_TRACKED} "
                    "WHERE column_name = %s",
                    (column_name,),
                ).fetchone()
                if tracked is None or tracked["ticket_no"] != ticket_no:
                    raise _NotTracked()

                # 2) 取得 ACCESS EXCLUSIVE 表锁。加列与撤回都用「先表锁、后登记表」
                #    的顺序，避免两者交叉成死锁。
                #    - 已在进行中的普通写入会先提交，因此「先提交的非空写入」
                #      不可能漏过下一步的检查；
                #    - 锁拿到之后的写入会被挡在删列之后，检查与删列之间无窗口。
                conn.execute(
                    f"LOCK TABLE {QUALIFIED_TABLE} IN ACCESS EXCLUSIVE MODE"
                )

                # 3) 在表锁保护下重新确认加列登记（锁已经拿稳，不会变化）
                tracked = conn.execute(
                    f"SELECT ticket_no, withdrawn_at FROM {QUALIFIED_TRACKED} "
                    "WHERE column_name = %s",
                    (column_name,),
                ).fetchone()
                if tracked is None or tracked["ticket_no"] != ticket_no:
                    raise _NotTracked()
                if tracked["withdrawn_at"] is not None:
                    raise _AlreadyWithdrawn()
                if not _column_exists(conn, column_name):
                    raise _AlreadyWithdrawn()
                if _column_was_used(conn, column_name):
                    raise _ColumnInUse()

                # 4) 删列 + 摘除触发器 + 打撤回标记，与撤回回执同一事务提交
                for stmt in drop_usage_triggers_sql(column_name):
                    conn.execute(stmt)
                conn.execute(
                    f'ALTER TABLE {QUALIFIED_TABLE} DROP COLUMN "{column_name}"'
                )
                conn.execute(
                    f"UPDATE {QUALIFIED_TRACKED} "
                    "SET withdrawn_at = now() WHERE column_name = %s",
                    (column_name,),
                )
                receipt = _withdraw_receipt(
                    ticket_no,
                    column_name,
                    "withdrawn",
                    "已撤回：该列启用后从未出现已提交的非空写入，列已删除；"
                    "删列与撤回回执在同一事务中提交",
                    attempts,
                    accepted_at,
                    utcnow(),
                )
                conn.execute(
                    f"UPDATE {QUALIFIED_RECEIPTS} "
                    "SET status = 'withdrawn', withdraw_receipt = %s, "
                    "updated_at = now() WHERE ticket_no = %s",
                    (json.dumps(receipt, ensure_ascii=False), ticket_no),
                )
            log.info(
                "单号 %s：列 %s 已撤回（第 %d 次尝试）",
                ticket_no, column_name, attempts,
            )
            return WithdrawColumnReceipt(**receipt)
        except (errors.LockNotAvailable, errors.DeadlockDetected):
            # 本次尝试已回滚，不持有任何锁；停顿后重试
            remaining_ms = (deadline - time.monotonic()) * 1000
            if remaining_ms <= 0:
                break
            log.info(
                "单号 %s：撤回第 %d 次尝试未拿到锁（%dms 内），稍后重试",
                ticket_no, attempts, lock_ms,
            )
            time.sleep(min(random.uniform(*RETRY_PAUSE_RANGE_S), remaining_ms / 1000))
        except _NotTracked:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"列 {column_name} 不是变更单 {ticket_no} 由本服务添加的列，"
                    "不受理撤回（仅受理本功能启用后由服务添加的列）"
                ),
            )
        except _AlreadyWithdrawn:
            # 并发/重放：另一请求已完成撤回，返回已落库的那份回执
            return _replay_stored(ticket_no, column_name)
        except _ColumnInUse:
            receipt = _withdraw_receipt(
                ticket_no,
                column_name,
                "rejected_in_use",
                "未撤回：该列启用后已出现已提交的非空写入，为避免丢失数据，"
                "列被保留（即使之后清空也不能撤回）；回滚的写入不影响撤回资格",
                attempts,
                accepted_at,
                utcnow(),
            )
            with db_conn() as conn:
                # 仅在尚未有撤回结论时落库，避免并发请求各自写一份回执
                conn.execute(
                    f"UPDATE {QUALIFIED_RECEIPTS} "
                    "SET status = 'in_use', withdraw_receipt = %s, "
                    "updated_at = now() "
                    "WHERE ticket_no = %s AND status = 'success'",
                    (json.dumps(receipt, ensure_ascii=False), ticket_no),
                )
            # 无论本请求是否抢到落库权，都返回库里的那一份
            return _replay_stored(ticket_no, column_name)

    # 等锁总时限已到：未执行撤回，列保持原样（不落撤回回执，可稍后重试）
    receipt = _withdraw_receipt(
        ticket_no,
        column_name,
        "not_executed",
        "未执行：从受理起在等锁总时限内未获得表锁，列保持原样；可稍后重试撤回",
        attempts,
        accepted_at,
        utcnow(),
    )
    log.warning(
        "单号 %s：撤回等锁总时限已到（尝试 %d 次），未执行", ticket_no, attempts
    )
    return WithdrawColumnReceipt(**receipt)


# ---------------------------------------------------------------- endpoints


@app.post(
    "/schema-changes/add-column",
    response_model=AddColumnReceipt,
    summary="为样例表添加可空 text 列（在线改表）",
    tags=["在线改表"],
    responses={
        409: {"description": "单号冲突：该单号已受理但列名不同 / 列已存在 / 正在处理中"},
        404: {"description": "目标表不存在"},
    },
)
def add_column(req: AddColumnRequest) -> AddColumnReceipt:
    accepted_at = utcnow()
    deadline = time.monotonic() + req.wait_timeout_ms / 1000.0

    row = get_ticket(req.ticket_no)
    if row is None:
        if try_claim(req.ticket_no, req.column_name):
            return run_change(req, accepted_at, deadline)
        row = get_ticket(req.ticket_no)  # 被并发请求抢先受理
    if row is not None and row["status"] == "processing":
        # 另一个并发请求正在处理同一单号：等它产出最终回执
        row = wait_for_final(req.ticket_no, req.wait_timeout_ms / 1000.0 + 10)
    if row is None or row["status"] == "processing":
        raise HTTPException(
            status_code=409,
            detail="该变更单正在处理中，请稍后通过 GET /receipts/{ticket_no} 查询回执",
        )
    return replay(row, req.column_name)


@app.post(
    "/schema-changes/withdraw-column",
    response_model=WithdrawColumnReceipt,
    summary="撤回由本服务添加的列（改版取消）",
    tags=["撤回"],
    responses={
        409: {"description": "该单未成功加列 / 该列不是该单添加的列 / 参数不一致"},
        404: {"description": "变更单不存在"},
    },
)
def withdraw_column(req: WithdrawColumnRequest) -> WithdrawColumnReceipt:
    accepted_at = utcnow()
    deadline = time.monotonic() + req.wait_timeout_ms / 1000.0

    row = get_ticket(req.ticket_no)
    if row is None:
        raise HTTPException(status_code=404, detail="变更单不存在")

    # 幂等：已有撤回结论的单号，直接返回当初落库的那份撤回回执。
    if row["status"] in WITHDRAW_STATUSES and row["withdraw_receipt"]:
        if row["column_name"] != req.column_name:
            raise HTTPException(
                status_code=409,
                detail="撤回回执对应的列名与该单不一致",
            )
        return WithdrawColumnReceipt(
            **json.loads(row["withdraw_receipt"])
        )

    if row["column_name"] != req.column_name:
        raise HTTPException(
            status_code=409,
            detail=(
                f"变更单 {req.ticket_no} 添加的是列 {row['column_name']}，"
                "不能撤回其它列"
            ),
        )
    if row["status"] != "success":
        raise HTTPException(
            status_code=409,
            detail=(
                f"变更单 {req.ticket_no} 的状态为 {row['status']}，"
                "只有成功的加列单才能撤回"
            ),
        )

    return run_withdraw(req, accepted_at, deadline)


@app.get(
    "/receipts/{ticket_no}",
    response_model=AddColumnReceipt,
    summary="按变更单号查询加列回执（撤回后照常可查）",
    tags=["在线改表"],
    responses={404: {"description": "变更单不存在或没有加列回执"}},
)
def get_receipt(ticket_no: str) -> AddColumnReceipt:
    row = get_ticket(ticket_no)
    if row is None:
        raise HTTPException(status_code=404, detail="变更单不存在")
    if row["status"] == "processing":
        raise HTTPException(status_code=409, detail="变更单处理中，请稍后重试")
    if not row["receipt"]:
        raise HTTPException(status_code=404, detail="该变更单没有加列回执")
    return AddColumnReceipt(**json.loads(row["receipt"]))


@app.get(
    "/receipts/{ticket_no}/withdraw",
    response_model=WithdrawColumnReceipt,
    summary="按变更单号查询撤回回执",
    tags=["撤回"],
)
def get_withdraw_receipt(ticket_no: str) -> WithdrawColumnReceipt:
    row = get_ticket(ticket_no)
    if row is None:
        raise HTTPException(status_code=404, detail="变更单不存在")
    if not row["withdraw_receipt"]:
        raise HTTPException(status_code=404, detail="该变更单尚无撤回回执")
    return WithdrawColumnReceipt(**json.loads(row["withdraw_receipt"]))


@app.get("/tables/columns", summary="查看目标表现有列", tags=["在线改表"])
def list_columns() -> dict:
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT column_name, data_type, is_nullable "
            "FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "ORDER BY ordinal_position",
            (DB_SCHEMA, TARGET_TABLE),
        ).fetchall()
    return {"table": f"{DB_SCHEMA}.{TARGET_TABLE}", "columns": rows}


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse("/docs")


@app.get("/health", include_in_schema=False)
def health() -> dict:
    with db_conn() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}
