# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 留存交割证包

留存规则除保留日期与归档位置外，另提供可导出的交割材料，让重放取证与按期清理各自找到应留对象。证包台账独立保存在 `backend/runtime/retention.sqlite3`，与业务资料分库。

工作流（以归档批号 G17、7 条回执、第 7 条迟到为例）：

1. `POST /api/retention/packages` 开始导出：按 `module`、过滤条件与应到编号列表快照当批对象。已确认回执标记「可清理」，导出时缺失的回执以「待补」占位条目入包，证包状态为「导出中」，并固化抽取条件摘要与清单摘要（仅含编号、结论与抽取条件）。
2. 导出中可先登记重放取证（`POST .../forensics`，先经 `.../forensics/query` 查可用性），但清理一律返回 409，杜绝证包尚未交割就清档。
3. `POST .../deliver` 把证包交给值班人，状态转为「已交付」，清单冻结；`GET .../verify` 可随时按原批号复核摘要，结论被改写会校验失败。
4. 当批遗漏、随后到达的确认通过 `POST .../late-arrivals` 单独建账（或 `.../late-arrivals/scan` 批量扫描），自动回填对应待补条目；条目进入「待取证」并保留至取证结项之后。
5. `POST .../cleanup` 执行一次清理，返回两个范围：`scope_closed` 为已结项可清条目（置「已清理」），`scope_pending` 为待补回执、迟到确认与未结项取证，逐条注明保留原因。已清除条目再查询证据返回「已清除，无法核对」，再登记取证返回 409，不会出现声称可取证但档案已清除。
6. `GET .../export` 下载 ZIP 证包（`manifest.json`、`items.csv`、`forensics.json`、`late_arrivals.json`、`SHA256SUMS`）；`GET /api/retention/packages/by-batch/{archive_batch}` 按原归档批号查询全部交割材料，历次清理在 `.../cleanups` 留痕。

```sh
curl -X POST http://127.0.0.1:8000/api/retention/packages -H 'Content-Type: application/json' \
  -d '{"archive_batch":"G17","module":"receipt","entry_no_field":"登记编号","filters":{"登记编号":"G17"},"expected_entry_nos":["G17-RECE-01","G17-RECE-07"]}'
curl -X POST http://127.0.0.1:8000/api/retention/packages/1/deliver
curl -X POST http://127.0.0.1:8000/api/retention/packages/1/forensics/query -H 'Content-Type: application/json' -d '{"entry_no":"G17-RECE-07"}'
curl -X POST http://127.0.0.1:8000/api/retention/packages/1/cleanup -H 'Content-Type: application/json' -d '{"operator":"值班人"}'
curl -OJ http://127.0.0.1:8000/api/retention/packages/1/export
```
