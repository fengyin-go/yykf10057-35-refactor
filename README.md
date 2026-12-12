# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 报告批量下载与审计签收

`GET /api/{模块}/export` 边读记录边回送 CSV（UTF-8 BOM、列序与转义与从前一致），响应头 `X-Export-Receipt` 给出下载批次回执。范围在读取开始时按记录版本锁定：下载途中撤回的记录若在本次范围内仍会出现，之后新登记的记录只进入下一次下载。请求断开时读取占用立即释放，批次记为 `partial`。

`GET /api/audit/caption/{回执}` 查看批次范围、成员与签名；`GET /api/audit/receipt/{回执}/file` 取回原文件。`POST /api/audit/receipt/{回执}/sign` 上传实际收到的完整原文件，按原下载范围核对后登记一件审计签收；未完整送达的批次只答复尚未收到完整文件，重复上传不会新建签收。导出端会先落盘一版可校对的证据文件，审计岗按回执逐字节核对。
