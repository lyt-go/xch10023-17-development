"""留存交割证包 G17 时序：第 7 条回执迟到期间，导出、取证与清理的处理范围均可核查。"""

import asyncio
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest.mock import patch

from fastapi import HTTPException

from app import store as store_pkg
from app.retention_feature import (
    DISPOSITION_CLEANED,
    DISPOSITION_MISSING,
    DISPOSITION_PENDING_FORENSIC,
    DISPOSITION_READY,
    PACKAGE_DELIVERED,
    PACKAGE_EXPORTING,
    PackageCreate,
    ForensicQuery,
    ForensicRegister,
    ForensicFinalize,
    LateArrivalRegister,
    CleanupRequest,
    create_package,
    deliver_package,
    list_packages,
    packages_by_batch,
    get_package,
    query_forensic,
    register_forensic,
    finalize_forensic,
    scan_late_arrivals,
    register_late_arrival,
    run_cleanup,
    verify_package,
    export_package,
    database,
)
from app.services import SERVICES

BATCH = "G17"
ENTRY_NOS = [f"G17-RECE-{n:02d}" for n in range(1, 8)]


async def _collect(iterator):
    return [chunk async for chunk in iterator]


class RetentionPackageTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            "RETENTION_DB": str(Path(temp) / "retention.db"),
            "WORKBENCH_DB": str(Path(temp) / "workbench.sqlite3"),
        }))
        # 用独立台账重建 store，并把已导入的模块绑定一并替换。
        fresh = store_pkg.Store()
        store_pkg.store = fresh
        import app.services.base as base_mod
        base_mod.store = fresh
        import app.retention_feature as retention_mod
        retention_mod.store = fresh
        self.receipt_service = SERVICES["receipt"]

    def _create_receipt(self, entry_no: str, confirm: bool) -> int:
        entry, missing = self.receipt_service.create_entry({
            "投递编号": entry_no,
            "回执内容": f"回执正文-{entry_no}",
            "确认时刻": "2026-12-01T09:00:00",
            "登记编号": entry_no,
        })
        self.assertEqual(missing, [])
        if confirm:
            self.receipt_service.run_action(entry["id"], "签收回执")
        return entry["id"]

    def _g17_package(self):
        return create_package(PackageCreate(
            archive_batch=BATCH,
            module="receipt",
            entry_no_field="登记编号",
            filters={"登记编号": BATCH},
            expected_entry_nos=ENTRY_NOS,
            operator="值班人-甲",
            retention_ref="RETE-G17",
            archive_location="归档柜 G17",
        ))

    def test_g17_export_forensic_late_arrival_and_scoped_cleanup(self):
        # 归档 G17 打包：前 6 条回执已签收，第 7 条迟到，尚不存在。
        for no in ENTRY_NOS[:6]:
            self._create_receipt(no, confirm=True)

        # 第 7 条确认到达前开始导出。
        package = self._g17_package()
        self.assertEqual(package["status"], PACKAGE_EXPORTING)
        self.assertEqual(package["summary"]["total"], 7)
        items = {i["entry_no"]: i for i in package["items"]}
        self.assertEqual(items[ENTRY_NOS[6]]["disposition"], DISPOSITION_MISSING)
        self.assertIsNone(items[ENTRY_NOS[6]]["snapshot"])
        self.assertEqual(items[ENTRY_NOS[0]]["disposition"], DISPOSITION_READY)
        frozen_digest = package["manifest_digest"]
        self.assertTrue(frozen_digest)

        # 导出中提交取证：允许登记，但清理被禁止，证包不会出现“可取证却已清除”。
        registered = register_forensic(package["id"], ForensicRegister(
            entry_no=ENTRY_NOS[0], request_no="REQ-G17-01", operator="值班人-乙",
        ))
        self.assertEqual(
            next(i for i in registered["items"] if i["entry_no"] == ENTRY_NOS[0])["disposition"],
            DISPOSITION_PENDING_FORENSIC,
        )
        with self.assertRaises(HTTPException) as blocked:
            run_cleanup(package["id"], CleanupRequest(operator="值班人-甲"))
        self.assertEqual(blocked.exception.status_code, 409)

        # 证包交给值班人，清单冻结；编号、结论、抽取条件可按原批号复核。
        delivered = deliver_package(package["id"])
        self.assertEqual(delivered["status"], PACKAGE_DELIVERED)
        self.assertEqual(delivered["manifest_digest"], frozen_digest)
        self.assertEqual(delivered["criteria"]["expected_entry_nos"], ENTRY_NOS)
        check = verify_package(package["id"])
        self.assertTrue(check["ok"])

        # 第 7 条查询：仍可追证，明确标注待补而非声称可取证。
        availability = query_forensic(package["id"], ForensicQuery(entry_no=ENTRY_NOS[6]))
        self.assertTrue(availability["traceable"])
        self.assertEqual(availability["availability"], "回执未到，待补可追证")

        # 第 7 条回执随后到达并签收：迟到确认单独追踪，并回填待补条目。
        self._create_receipt(ENTRY_NOS[6], confirm=True)
        with self.assertRaises(HTTPException) as not_missing:
            register_late_arrival(package["id"], LateArrivalRegister(entry_no=ENTRY_NOS[0]))
        self.assertEqual(not_missing.exception.status_code, 409)
        arrival = register_late_arrival(
            package["id"], LateArrivalRegister(entry_no=ENTRY_NOS[6])
        )
        self.assertEqual(arrival["entry_no"], ENTRY_NOS[6])
        detail = get_package(package["id"])
        seventh = next(i for i in detail["items"] if i["entry_no"] == ENTRY_NOS[6])
        self.assertEqual(seventh["disposition"], DISPOSITION_PENDING_FORENSIC)
        self.assertIsNotNone(seventh["snapshot"])
        self.assertEqual(len(detail["late_arrivals"]), 1)
        # 扫描接口对同一待补条目不会重复建账。
        scan = scan_late_arrivals(package["id"])
        self.assertEqual(scan["registered"], [])
        self.assertEqual(scan["still_missing"], [])

        # 值班人用迟到回执办理重放取证：第 1 条取证结项，第 7 条取证仍在途。
        register_forensic(package["id"], ForensicRegister(
            entry_no=ENTRY_NOS[6], request_no="REQ-G17-07", operator="值班人-乙",
        ))
        detail = get_package(package["id"])
        late_row = detail["late_arrivals"][0]
        self.assertEqual(late_row["status"], "已并入")
        finalize_forensic(package["id"], ForensicFinalize(request_no="REQ-G17-01"))
        detail = get_package(package["id"])
        by_no = {i["entry_no"]: i for i in detail["items"]}
        self.assertEqual(by_no[ENTRY_NOS[0]]["disposition"], DISPOSITION_READY)
        # 第 7 条取证未结项，始终处于待补/待取证范围。
        self.assertEqual(by_no[ENTRY_NOS[6]]["disposition"], DISPOSITION_PENDING_FORENSIC)

        # 完成后按 G17 查询交割材料并执行一次清理：已结项与待补范围分别办理。
        located = packages_by_batch(BATCH)
        self.assertEqual([p["id"] for p in located], [package["id"]])
        cleanup = run_cleanup(package["id"], CleanupRequest(operator="值班人-甲"))
        cleaned_nos = {i["entry_no"] for i in cleanup["scope_closed"]}
        retained_nos = {i["entry_no"] for i in cleanup["scope_pending"]}
        self.assertEqual(cleaned_nos, set(ENTRY_NOS[:6]))
        self.assertEqual(retained_nos, {ENTRY_NOS[6]})
        self.assertEqual(cleanup["retained_count"], 1)
        self.assertEqual(cleanup["cleaned_count"], 6)

        # 核对第 7 条仍可追证；已清除条目查询与再取证都被明确拒绝。
        seventh_check = query_forensic(package["id"], ForensicQuery(entry_no=ENTRY_NOS[6]))
        self.assertTrue(seventh_check["traceable"])
        cleaned_check = query_forensic(package["id"], ForensicQuery(entry_no=ENTRY_NOS[0]))
        self.assertFalse(cleaned_check["traceable"])
        self.assertEqual(cleaned_check["availability"], "已清除，无法核对")
        with self.assertRaises(HTTPException) as gone:
            register_forensic(package["id"], ForensicRegister(
                entry_no=ENTRY_NOS[0], request_no="REQ-G17-LATE",
            ))
        self.assertEqual(gone.exception.status_code, 409)

        # 再清理一次：剩余的只有待补条目，清理范围为空且继续保留。
        second = run_cleanup(package["id"], CleanupRequest(operator="值班人-甲"))
        self.assertEqual(second["scope_closed"], [])
        self.assertEqual({i["entry_no"] for i in second["scope_pending"]}, {ENTRY_NOS[6]})

        # 第 7 条取证结项后可纳入下一轮清理；迟到确认仍在独立台账可单独追踪。
        finalize_forensic(package["id"], ForensicFinalize(request_no="REQ-G17-07"))
        detail = get_package(package["id"])
        self.assertEqual(
            next(i for i in detail["items"] if i["entry_no"] == ENTRY_NOS[6])["disposition"],
            DISPOSITION_READY,
        )
        third = run_cleanup(package["id"], CleanupRequest(operator="值班人-甲"))
        self.assertEqual({i["entry_no"] for i in third["scope_closed"]}, {ENTRY_NOS[6]})
        self.assertEqual(third["scope_pending"], [])
        self.assertEqual(third["package_status"], "已清理")
        late_list = list(dict.fromkeys(
            row["entry_no"] for row in detail["late_arrivals"]
        ))
        self.assertEqual(late_list, [ENTRY_NOS[6]])

        # 证包内编号、结论、抽取条件仍按原批号复核，清理不改写冻结清单。
        self.assertTrue(verify_package(package["id"])["ok"])
        response = export_package(package["id"])
        payload = b"".join(asyncio.run(_collect(response.body_iterator)))
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            names = set(archive.namelist())
            self.assertEqual(
                names,
                {"manifest.json", "items.csv", "forensics.json",
                 "late_arrivals.json", "SHA256SUMS"},
            )
            manifest = json.loads(archive.read("manifest.json"))
            self.assertEqual(manifest["archive_batch"], BATCH)
            self.assertEqual(manifest["manifest_digest"], frozen_digest)
            self.assertEqual(
                [i["entry_no"] for i in manifest["items"]], ENTRY_NOS
            )
            self.assertEqual(manifest["criteria"]["filters"], {"登记编号": BATCH})

    def test_unknown_module_and_empty_selection_rejected(self):
        with self.assertRaises(HTTPException) as unknown:
            create_package(PackageCreate(
                archive_batch=BATCH, module="not-a-module",
                entry_no_field="登记编号", filters={}, expected_entry_nos=["X-1"],
            ))
        self.assertEqual(unknown.exception.status_code, 404)
        with self.assertRaises(HTTPException) as empty:
            create_package(PackageCreate(
                archive_batch=BATCH, module="receipt",
                entry_no_field="登记编号",
                filters={"登记编号": "NO-SUCH-BATCH"},
                expected_entry_nos=[],
            ))
        self.assertEqual(empty.exception.status_code, 422)

    def test_manifest_tampering_is_detectable(self):
        for no in ENTRY_NOS[:2]:
            self._create_receipt(no, confirm=True)
        package = self._g17_package()
        self.assertTrue(verify_package(package["id"])["ok"])
        with database() as conn:
            conn.execute(
                "UPDATE package_items SET conclusion=? WHERE package_id=? AND item_no=1",
                ("被改写的结论", package["id"]),
            )
        self.assertFalse(verify_package(package["id"])["manifest_ok"])
        # 列表与按批号查询仍可正常工作。
        self.assertEqual([p["id"] for p in list_packages()], [package["id"]])

    def test_duplicate_forensic_request_and_missing_entry_guards(self):
        self._create_receipt(ENTRY_NOS[0], confirm=True)
        package = self._g17_package()
        deliver_package(package["id"])
        register_forensic(package["id"], ForensicRegister(
            entry_no=ENTRY_NOS[0], request_no="REQ-DUP",
        ))
        with self.assertRaises(HTTPException) as duplicate:
            register_forensic(package["id"], ForensicRegister(
                entry_no=ENTRY_NOS[0], request_no="REQ-DUP",
            ))
        self.assertEqual(duplicate.exception.status_code, 409)
        with self.assertRaises(HTTPException) as absent:
            query_forensic(package["id"], ForensicQuery(entry_no="NOT-IN-PACKAGE"))
        self.assertEqual(absent.exception.status_code, 404)
        # 待补条目在回执真正到达前不能登记迟到确认。
        with self.assertRaises(HTTPException) as not_arrived:
            register_late_arrival(
                package["id"], LateArrivalRegister(entry_no=ENTRY_NOS[1])
            )
        self.assertEqual(not_arrived.exception.status_code, 409)
        # 未结项取证保护条目不被清理。
        cleanup = run_cleanup(package["id"], CleanupRequest())
        retained = {i["entry_no"] for i in cleanup["scope_pending"]}
        self.assertIn(ENTRY_NOS[0], retained)
        self.assertIn(ENTRY_NOS[1], retained)
        self.assertEqual(cleanup["scope_closed"], [])
        detail = get_package(package["id"])
        self.assertEqual(detail["forensics"][0]["status"], "待核对")
        self.assertEqual(
            next(i for i in detail["items"] if i["entry_no"] == ENTRY_NOS[0])["disposition"],
            DISPOSITION_PENDING_FORENSIC,
        )


if __name__ == "__main__":
    unittest.main()
