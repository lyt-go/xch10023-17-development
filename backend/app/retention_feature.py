"""留存交割证包：可导出的交割材料，把重放取证与按期清理纳入同一本可核查台账。

证包在「导出中」快照批号下应留对象的编号、结论与抽取条件，交付值班人后冻结清单；
重放取证先查询证据可用性再登记，清理只处理已结项条目，待补与迟到确认始终保留可追证。
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
import sqlite3
import zipfile

from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from app.store import store

router = APIRouter(prefix="/api/retention", tags=["留存交割"])

# 条目处置态：待补（导出时回执缺失）→ 待取证（迟到确认到达或取证未结项）→ 可清理 → 已清理。
DISPOSITION_MISSING = "待补"
DISPOSITION_READY = "可清理"
DISPOSITION_PENDING_FORENSIC = "待取证"
DISPOSITION_CLEANED = "已清理"

PACKAGE_EXPORTING = "导出中"
PACKAGE_DELIVERED = "已交付"
PACKAGE_CLEANED = "已清理"

FORENSIC_OPEN = "待核对"
FORENSIC_CLOSED = "已结项"

LATE_PENDING = "待补"
LATE_MERGED = "已并入"


class PackageCreate(BaseModel):
    archive_batch: str = Field(min_length=1, max_length=100, pattern=r"\S")
    module: str = Field(min_length=1, max_length=50)
    entry_no_field: str = Field(default="登记编号", min_length=1)
    filters: dict[str, str] = Field(default_factory=dict)
    expected_entry_nos: list[str] = Field(default_factory=list)
    operator: str | None = None
    retention_ref: str | None = None
    archive_location: str | None = None
    retain_until: str | None = None


class ForensicQuery(BaseModel):
    entry_no: str = Field(min_length=1, max_length=100)


class ForensicRegister(BaseModel):
    entry_no: str = Field(min_length=1, max_length=100)
    request_no: str = Field(min_length=1, max_length=100)
    replay_ref: str | None = None
    operator: str | None = None


class ForensicFinalize(BaseModel):
    request_no: str = Field(min_length=1, max_length=100)


class LateArrivalRegister(BaseModel):
    entry_no: str = Field(min_length=1, max_length=100)


class CleanupRequest(BaseModel):
    operator: str | None = None


@contextmanager
def database():
    path = Path(os.environ.get("RETENTION_DB", "runtime/retention.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS packages (
                    id INTEGER PRIMARY KEY,
                    package_no TEXT UNIQUE NOT NULL,
                    archive_batch TEXT NOT NULL,
                    retention_ref TEXT,
                    archive_location TEXT,
                    retain_until TEXT,
                    operator TEXT,
                    criteria TEXT NOT NULL,
                    criteria_digest TEXT NOT NULL,
                    manifest_digest TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    delivered_at REAL,
                    finalized_at REAL
                );
                CREATE TABLE IF NOT EXISTS package_items (
                    id INTEGER PRIMARY KEY,
                    package_id INTEGER NOT NULL,
                    item_no INTEGER NOT NULL,
                    source_module TEXT NOT NULL,
                    source_id INTEGER,
                    entry_no TEXT NOT NULL,
                    conclusion TEXT NOT NULL,
                    snapshot TEXT,
                    disposition TEXT NOT NULL,
                    UNIQUE(package_id, item_no),
                    UNIQUE(package_id, source_module, entry_no)
                );
                CREATE TABLE IF NOT EXISTS forensics (
                    id INTEGER PRIMARY KEY,
                    package_id INTEGER NOT NULL,
                    item_id INTEGER NOT NULL,
                    request_no TEXT UNIQUE NOT NULL,
                    replay_ref TEXT,
                    operator TEXT,
                    status TEXT NOT NULL,
                    registered_at REAL NOT NULL,
                    finalized_at REAL
                );
                CREATE TABLE IF NOT EXISTS late_arrivals (
                    id INTEGER PRIMARY KEY,
                    package_id INTEGER NOT NULL,
                    item_id INTEGER NOT NULL,
                    entry_no TEXT NOT NULL,
                    source_id INTEGER,
                    snapshot TEXT,
                    arrived_at REAL NOT NULL,
                    status TEXT NOT NULL,
                    forensic_id INTEGER,
                    UNIQUE(package_id, item_id)
                );
                CREATE TABLE IF NOT EXISTS cleanups (
                    id INTEGER PRIMARY KEY,
                    package_id INTEGER NOT NULL,
                    operator TEXT,
                    cleaned TEXT NOT NULL,
                    retained TEXT NOT NULL,
                    executed_at REAL NOT NULL
                );
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _digest(payload: object) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _iso(ts: float | None) -> str | None:
    return datetime.fromtimestamp(ts).isoformat(timespec="seconds") if ts else None


def _matches(row: dict, filters: dict[str, str]) -> bool:
    return all(
        expected.casefold() in str(row.get(field, "") or "").casefold()
        for field, expected in filters.items()
    )


def _select_rows(module: str, filters: dict[str, str]) -> list[dict]:
    if module not in store.module_names():
        raise HTTPException(404, f"未知业务模块：{module}")
    return [row for row in store.rows(module) if _matches(row, filters)]


def _get_package(conn: sqlite3.Connection, package_id: int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM packages WHERE id=?", (package_id,)).fetchone()
    if row is None:
        raise HTTPException(404, f"留存交割证包 {package_id} 不存在")
    return row


def _get_item(conn: sqlite3.Connection, package_id: int, entry_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM package_items WHERE package_id=? AND entry_no=?",
        (package_id, entry_no),
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"证包内不存在编号 {entry_no} 的交割条目")
    return row


def _manifest_digest(criteria_digest: str, items: list[sqlite3.Row]) -> str:
    # 冻结对象仅含编号、结论与抽取条件（criteria_digest）；迟到回填只更新快照与处置态，
    # 不改动导出时刻的编号与结论，因此摘要在证包全生命周期内保持稳定。
    frozen = [
        [item["item_no"], item["source_module"], item["entry_no"], item["conclusion"]]
        for item in sorted(items, key=lambda r: r["item_no"])
    ]
    return _digest([criteria_digest, frozen])


def _item_public(row: sqlite3.Row) -> dict:
    return {
        "item_id": row["id"],
        "item_no": row["item_no"],
        "source_module": row["source_module"],
        "source_id": row["source_id"],
        "entry_no": row["entry_no"],
        "conclusion": row["conclusion"],
        "disposition": row["disposition"],
        "snapshot": json.loads(row["snapshot"]) if row["snapshot"] else None,
    }


def _package_public(conn: sqlite3.Connection, package: sqlite3.Row) -> dict:
    items = [
        _item_public(row)
        for row in conn.execute(
            "SELECT * FROM package_items WHERE package_id=? ORDER BY item_no", (package["id"],)
        )
    ]
    forensics = [
        dict(row) for row in conn.execute(
            "SELECT * FROM forensics WHERE package_id=? ORDER BY id", (package["id"],)
        )
    ]
    late = [
        dict(row) for row in conn.execute(
            "SELECT * FROM late_arrivals WHERE package_id=? ORDER BY id", (package["id"],)
        )
    ]
    return {
        "id": package["id"],
        "package_no": package["package_no"],
        "archive_batch": package["archive_batch"],
        "retention_ref": package["retention_ref"],
        "archive_location": package["archive_location"],
        "retain_until": package["retain_until"],
        "operator": package["operator"],
        "status": package["status"],
        "criteria": json.loads(package["criteria"]),
        "criteria_digest": package["criteria_digest"],
        "manifest_digest": package["manifest_digest"],
        "created_at": _iso(package["created_at"]),
        "delivered_at": _iso(package["delivered_at"]),
        "finalized_at": _iso(package["finalized_at"]),
        "items": items,
        "forensics": forensics,
        "late_arrivals": late,
        "summary": {
            "total": len(items),
            "ready": sum(i["disposition"] == DISPOSITION_READY for i in items),
            "pending_supplement": sum(i["disposition"] == DISPOSITION_MISSING for i in items),
            "pending_forensic": sum(
                i["disposition"] == DISPOSITION_PENDING_FORENSIC for i in items
            ),
            "cleaned": sum(i["disposition"] == DISPOSITION_CLEANED for i in items),
        },
    }


@router.post("/packages")
def create_package(payload: PackageCreate) -> dict:
    """开始导出：按抽取条件快照当批对象，缺失的回执以待补条目入包，证包进入导出中。"""
    import time

    matched = _select_rows(payload.module, payload.filters)
    by_no = {str(row.get(payload.entry_no_field) or ""): row for row in matched}
    expected = payload.expected_entry_nos or [
        str(row.get(payload.entry_no_field) or "") for row in matched
    ]
    if not expected:
        raise HTTPException(422, "抽取条件没有匹配到任何交割对象，无法导出证包")

    criteria = {
        "module": payload.module,
        "entry_no_field": payload.entry_no_field,
        "filters": payload.filters,
        "expected_entry_nos": expected,
    }
    criteria_digest = _digest(criteria)
    now = time.time()

    with database() as conn:
        next_id = conn.execute("SELECT COALESCE(MAX(id),0)+1 FROM packages").fetchone()[0]
        package_no = f"RC-{next_id:06d}"
        cursor = conn.execute(
            """INSERT INTO packages(package_no, archive_batch, retention_ref, archive_location,
               retain_until, operator, criteria, criteria_digest, manifest_digest, status, created_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (package_no, payload.archive_batch, payload.retention_ref,
             payload.archive_location, payload.retain_until, payload.operator,
             json.dumps(criteria, ensure_ascii=False), criteria_digest, "",
             PACKAGE_EXPORTING, now),
        )
        package_id = cursor.lastrowid
        for item_no, entry_no in enumerate(expected, start=1):
            row = by_no.get(entry_no)
            if row is None:
                conn.execute(
                    """INSERT INTO package_items(package_id, item_no, source_module, source_id,
                       entry_no, conclusion, snapshot, disposition)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (package_id, item_no, payload.module, None, entry_no,
                     "回执未到", None, DISPOSITION_MISSING),
                )
                continue
            confirmed = row.get("status") == "已确认"
            conn.execute(
                """INSERT INTO package_items(package_id, item_no, source_module, source_id,
                   entry_no, conclusion, snapshot, disposition)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (package_id, item_no, payload.module, row["id"], entry_no,
                 str(row.get("status") or ""), json.dumps(row, ensure_ascii=False),
                 DISPOSITION_READY if confirmed else DISPOSITION_MISSING),
            )
        items = conn.execute(
            "SELECT * FROM package_items WHERE package_id=?", (package_id,)
        ).fetchall()
        manifest_digest = _manifest_digest(criteria_digest, items)
        conn.execute(
            "UPDATE packages SET manifest_digest=? WHERE id=?",
            (manifest_digest, package_id),
        )
        package = _get_package(conn, package_id)
        return _package_public(conn, package)


@router.get("/packages")
def list_packages(archive_batch: str | None = None) -> list[dict]:
    with database() as conn:
        if archive_batch:
            rows = conn.execute(
                "SELECT * FROM packages WHERE archive_batch=? ORDER BY id DESC",
                (archive_batch,),
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM packages ORDER BY id DESC").fetchall()
        return [_package_public(conn, row) for row in rows]


@router.get("/packages/by-batch/{archive_batch}")
def packages_by_batch(archive_batch: str) -> list[dict]:
    """按原归档批号查询交割材料，供值班人清理前核对处理范围。"""
    return list_packages(archive_batch)


@router.get("/packages/{package_id}")
def get_package(package_id: int) -> dict:
    with database() as conn:
        return _package_public(conn, _get_package(conn, package_id))


@router.post("/packages/{package_id}/deliver")
def deliver_package(package_id: int) -> dict:
    """证包交给值班人：清单冻结，此后清理与取证都以包内编号结论为准。"""
    import time

    with database() as conn:
        package = _get_package(conn, package_id)
        if package["status"] != PACKAGE_EXPORTING:
            raise HTTPException(409, f"证包当前状态为{package['status']}，不能重复交付")
        conn.execute(
            "UPDATE packages SET status=?, delivered_at=? WHERE id=?",
            (PACKAGE_DELIVERED, time.time(), package_id),
        )
        return _package_public(conn, _get_package(conn, package_id))


@router.post("/packages/{package_id}/forensics/query")
def query_forensic(package_id: int, payload: ForensicQuery) -> dict:
    """重放取证第一步：只查询证据可用性，不做登记，不夸大可取证范围。"""
    with database() as conn:
        _get_package(conn, package_id)
        item = _get_item(conn, package_id, payload.entry_no)
        disposition = item["disposition"]
        if disposition == DISPOSITION_CLEANED:
            availability = "已清除，无法核对"
            traceable = False
        elif disposition == DISPOSITION_MISSING:
            availability = "回执未到，待补可追证"
            traceable = True
        else:
            availability = "可取证"
            traceable = True
        return {
            "entry_no": payload.entry_no,
            "availability": availability,
            "traceable": traceable,
            "disposition": disposition,
            "has_snapshot": item["snapshot"] is not None,
        }


@router.post("/packages/{package_id}/forensics")
def register_forensic(package_id: int, payload: ForensicRegister) -> dict:
    """重放取证第二步：查询可用后实际登记；已清除档案一律拒绝，避免空头可取证。"""
    import time

    with database() as conn:
        _get_package(conn, package_id)
        item = _get_item(conn, package_id, payload.entry_no)
        if item["disposition"] == DISPOSITION_CLEANED:
            raise HTTPException(409, f"编号 {payload.entry_no} 的档案已清除，无法登记取证")
        exists = conn.execute(
            "SELECT 1 FROM forensics WHERE request_no=?", (payload.request_no,)
        ).fetchone()
        if exists:
            raise HTTPException(409, f"取证请求 {payload.request_no} 已登记")
        cursor = conn.execute(
            """INSERT INTO forensics(package_id, item_id, request_no, replay_ref, operator,
               status, registered_at) VALUES (?,?,?,?,?,?,?)""",
            (package_id, item["id"], payload.request_no, payload.replay_ref,
             payload.operator, FORENSIC_OPEN, time.time()),
        )
        conn.execute(
            "UPDATE package_items SET disposition=? WHERE id=?",
            (DISPOSITION_PENDING_FORENSIC, item["id"]),
        )
        late = conn.execute(
            "SELECT id FROM late_arrivals WHERE package_id=? AND item_id=?",
            (package_id, item["id"]),
        ).fetchone()
        if late:
            conn.execute(
                "UPDATE late_arrivals SET status=?, forensic_id=? WHERE id=?",
                (LATE_MERGED, cursor.lastrowid, late["id"]),
            )
        return _package_public(conn, _get_package(conn, package_id))


@router.post("/packages/{package_id}/forensics/finalize")
def finalize_forensic(package_id: int, payload: ForensicFinalize) -> dict:
    """取证结项：未结项条目受清理保护，结项后回到可清理范围。"""
    import time

    with database() as conn:
        row = conn.execute(
            "SELECT * FROM forensics WHERE package_id=? AND request_no=?",
            (package_id, payload.request_no),
        ).fetchone()
        if row is None:
            raise HTTPException(404, f"取证请求 {payload.request_no} 不存在")
        if row["status"] == FORENSIC_CLOSED:
            raise HTTPException(409, "该取证请求已结项")
        conn.execute(
            "UPDATE forensics SET status=?, finalized_at=? WHERE id=?",
            (FORENSIC_CLOSED, time.time(), row["id"]),
        )
        open_count = conn.execute(
            "SELECT COUNT(*) FROM forensics WHERE item_id=? AND status=?",
            (row["item_id"], FORENSIC_OPEN),
        ).fetchone()[0]
        if open_count == 0:
            item = conn.execute(
                "SELECT * FROM package_items WHERE id=?", (row["item_id"],)
            ).fetchone()
            if item["disposition"] == DISPOSITION_PENDING_FORENSIC:
                # 取证全部结项后回到可清理范围；迟到确认的独立追踪仍保留在 late_arrivals 台账。
                conn.execute(
                    "UPDATE package_items SET disposition=? WHERE id=?",
                    (DISPOSITION_READY, item["id"]),
                )
        return _package_public(conn, _get_package(conn, package_id))


@router.get("/packages/{package_id}/forensics")
def list_forensics(package_id: int) -> list[dict]:
    with database() as conn:
        _get_package(conn, package_id)
        return [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM forensics WHERE package_id=? ORDER BY id", (package_id,)
            )
        ]


def _record_late_arrival(
    conn: sqlite3.Connection, package_id: int, item: sqlite3.Row
) -> sqlite3.Row:
    import time

    package = _get_package(conn, package_id)
    criteria = json.loads(package["criteria"])
    current = next(
        (
            row
            for row in _select_rows(criteria["module"], criteria["filters"])
            if str(row.get(criteria["entry_no_field"]) or "") == item["entry_no"]
        ),
        None,
    )
    if current is None:
        raise HTTPException(
            409, f"编号 {item['entry_no']} 的确认尚未到达，不能登记迟到确认"
        )
    conn.execute(
        "UPDATE package_items SET source_id=?, snapshot=?, disposition=? WHERE id=?",
        (current["id"], json.dumps(current, ensure_ascii=False),
         DISPOSITION_PENDING_FORENSIC, item["id"]),
    )
    cursor = conn.execute(
        """INSERT INTO late_arrivals(package_id, item_id, entry_no, source_id, snapshot,
           arrived_at, status) VALUES (?,?,?,?,?,?,?)""",
        (package_id, item["id"], item["entry_no"], current["id"],
         json.dumps(current, ensure_ascii=False), time.time(), LATE_PENDING),
    )
    return conn.execute("SELECT * FROM late_arrivals WHERE id=?", (cursor.lastrowid,)).fetchone()


@router.post("/packages/{package_id}/late-arrivals")
def register_late_arrival(package_id: int, payload: LateArrivalRegister) -> dict:
    """当批遗漏、随后到达的确认：单独建账，并回填对应的待补条目。"""
    with database() as conn:
        item = _get_item(conn, package_id, payload.entry_no)
        if item["disposition"] != DISPOSITION_MISSING:
            raise HTTPException(
                409, f"编号 {payload.entry_no} 不是待补条目，无需登记迟到确认"
            )
        duplicate = conn.execute(
            "SELECT 1 FROM late_arrivals WHERE package_id=? AND item_id=?",
            (package_id, item["id"]),
        ).fetchone()
        if duplicate:
            raise HTTPException(409, f"编号 {payload.entry_no} 的迟到确认已登记")
        arrival = _record_late_arrival(conn, package_id, item)
        return dict(arrival)


@router.post("/packages/{package_id}/late-arrivals/scan")
def scan_late_arrivals(package_id: int) -> dict:
    """扫描全部待补条目：已在业务台账出现的确认自动并入迟到账，未到的继续待补。"""
    with database() as conn:
        _get_package(conn, package_id)
        pending_items = conn.execute(
            "SELECT * FROM package_items WHERE package_id=? AND disposition=?",
            (package_id, DISPOSITION_MISSING),
        ).fetchall()
        registered, still_missing = [], []
        for item in pending_items:
            already = conn.execute(
                "SELECT 1 FROM late_arrivals WHERE package_id=? AND item_id=?",
                (package_id, item["id"]),
            ).fetchone()
            if already:
                continue
            criteria = json.loads(_get_package(conn, package_id)["criteria"])
            current = next(
                (
                    row
                    for row in _select_rows(criteria["module"], criteria["filters"])
                    if str(row.get(criteria["entry_no_field"]) or "") == item["entry_no"]
                ),
                None,
            )
            if current is None:
                still_missing.append(item["entry_no"])
            else:
                arrival = _record_late_arrival(conn, package_id, item)
                registered.append(dict(arrival))
        return {"registered": registered, "still_missing": still_missing}


@router.get("/packages/{package_id}/late-arrivals")
def list_late_arrivals(package_id: int) -> list[dict]:
    with database() as conn:
        _get_package(conn, package_id)
        return [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM late_arrivals WHERE package_id=? ORDER BY id", (package_id,)
            )
        ]


@router.post("/packages/{package_id}/cleanup")
def run_cleanup(package_id: int, payload: CleanupRequest) -> dict:
    """一次清理分两个范围办理：已结项可清，待补/待取证保留并注明原因，全程留痕。"""
    import time

    with database() as conn:
        package = _get_package(conn, package_id)
        if package["status"] == PACKAGE_EXPORTING:
            raise HTTPException(409, "证包仍在导出中，尚未交付，禁止清理")
        items = conn.execute(
            "SELECT * FROM package_items WHERE package_id=? ORDER BY item_no", (package_id,)
        ).fetchall()
        open_requests = {
            row["item_id"]
            for row in conn.execute(
                "SELECT item_id FROM forensics WHERE package_id=? AND status=?",
                (package_id, FORENSIC_OPEN),
            )
        }
        cleaned, retained = [], []
        for item in items:
            if item["disposition"] == DISPOSITION_CLEANED:
                continue
            if item["id"] in open_requests:
                reason = "重放取证未结项"
            elif item["disposition"] == DISPOSITION_MISSING:
                reason = "回执未到，待补"
            elif item["disposition"] == DISPOSITION_PENDING_FORENSIC:
                reason = "迟到确认待补取证"
            else:
                reason = ""
            if reason:
                retained.append({
                    "item_id": item["id"],
                    "item_no": item["item_no"],
                    "entry_no": item["entry_no"],
                    "reason": reason,
                })
                continue
            conn.execute(
                "UPDATE package_items SET disposition=? WHERE id=?",
                (DISPOSITION_CLEANED, item["id"]),
            )
            cleaned.append({
                "item_id": item["id"],
                "item_no": item["item_no"],
                "entry_no": item["entry_no"],
            })
        remaining = conn.execute(
            "SELECT COUNT(*) FROM package_items WHERE package_id=? AND disposition!=?",
            (package_id, DISPOSITION_CLEANED),
        ).fetchone()[0]
        new_status = PACKAGE_CLEANED if remaining == 0 else PACKAGE_DELIVERED
        conn.execute(
            "UPDATE packages SET status=?, finalized_at=? WHERE id=?",
            (new_status, time.time(), package_id),
        )
        cursor = conn.execute(
            "INSERT INTO cleanups(package_id, operator, cleaned, retained, executed_at) VALUES (?,?,?,?,?)",
            (package_id, payload.operator,
             json.dumps(cleaned, ensure_ascii=False),
             json.dumps(retained, ensure_ascii=False), time.time()),
        )
        return {
            "cleanup_id": cursor.lastrowid,
            "package_id": package_id,
            "scope_closed": cleaned,
            "scope_pending": retained,
            "cleaned_count": len(cleaned),
            "retained_count": len(retained),
            "package_status": new_status,
        }


@router.get("/packages/{package_id}/cleanups")
def list_cleanups(package_id: int) -> list[dict]:
    with database() as conn:
        _get_package(conn, package_id)
        rows = conn.execute(
            "SELECT * FROM cleanups WHERE package_id=? ORDER BY id", (package_id,)
        ).fetchall()
        return [
            {
                "cleanup_id": row["id"],
                "operator": row["operator"],
                "executed_at": _iso(row["executed_at"]),
                "scope_closed": json.loads(row["cleaned"]),
                "scope_pending": json.loads(row["retained"]),
            }
            for row in rows
        ]


@router.get("/packages/{package_id}/verify")
def verify_package(package_id: int) -> dict:
    """按原批号复核：重算抽取条件与清单摘要，证包交付后编号结论不可被悄悄改写。"""
    with database() as conn:
        package = _get_package(conn, package_id)
        criteria = json.loads(package["criteria"])
        criteria_ok = _digest(criteria) == package["criteria_digest"]
        items = conn.execute(
            "SELECT * FROM package_items WHERE package_id=?", (package_id,)
        ).fetchall()
        recomputed = _manifest_digest(package["criteria_digest"], items)
        manifest_ok = recomputed == package["manifest_digest"]
        return {
            "package_id": package_id,
            "package_no": package["package_no"],
            "archive_batch": package["archive_batch"],
            "criteria_ok": criteria_ok,
            "manifest_ok": manifest_ok,
            "ok": criteria_ok and manifest_ok,
            "stored_manifest_digest": package["manifest_digest"],
            "recomputed_manifest_digest": recomputed,
        }


def _items_csv(items: list[dict]) -> str:
    output = io.StringIO()
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["item_no", "source_module", "source_id", "entry_no", "conclusion", "disposition"])
    for item in items:
        writer.writerow([
            item["item_no"], item["source_module"], item["source_id"],
            item["entry_no"], item["conclusion"], item["disposition"],
        ])
    return output.getvalue()


@router.get("/packages/{package_id}/export")
def export_package(package_id: int) -> StreamingResponse:
    """导出可下载的证包 ZIP：清单、条目表、取证与迟到账、摘要校验文件一并交割。"""
    with database() as conn:
        package = _get_package(conn, package_id)
        detail = _package_public(conn, package)
        items = detail["items"]
        manifest = {
            "package_no": detail["package_no"],
            "archive_batch": detail["archive_batch"],
            "status": detail["status"],
            "retention_ref": detail["retention_ref"],
            "archive_location": detail["archive_location"],
            "retain_until": detail["retain_until"],
            "criteria": detail["criteria"],
            "criteria_digest": detail["criteria_digest"],
            "manifest_digest": detail["manifest_digest"],
            "created_at": detail["created_at"],
            "delivered_at": detail["delivered_at"],
            "items": [
                {k: item[k] for k in
                 ("item_no", "source_module", "source_id", "entry_no", "conclusion", "disposition")}
                for item in items
            ],
        }
        manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
        csv_bytes = _items_csv(items).encode("utf-8")
        forensics_bytes = json.dumps(
            detail["forensics"], ensure_ascii=False, indent=2
        ).encode("utf-8")
        late_bytes = json.dumps(
            detail["late_arrivals"], ensure_ascii=False, indent=2
        ).encode("utf-8")
        checksums = "\n".join([
            f"{hashlib.sha256(manifest_bytes).hexdigest()}  manifest.json",
            f"{hashlib.sha256(csv_bytes).hexdigest()}  items.csv",
            f"{hashlib.sha256(forensics_bytes).hexdigest()}  forensics.json",
            f"{hashlib.sha256(late_bytes).hexdigest()}  late_arrivals.json",
        ]) + "\n"

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("manifest.json", manifest_bytes)
        archive.writestr("items.csv", csv_bytes)
        archive.writestr("forensics.json", forensics_bytes)
        archive.writestr("late_arrivals.json", late_bytes)
        archive.writestr("SHA256SUMS", checksums.encode("utf-8"))
    buffer.seek(0)
    safe_batch = "".join(ch for ch in detail["archive_batch"] if ch.isalnum() or ch in "-_")
    filename = f"retention-{safe_batch}-{detail['package_no']}.zip"
    return StreamingResponse(
        buffer,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )
