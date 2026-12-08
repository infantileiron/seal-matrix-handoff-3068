# 返盒社·周转餐盒密封件问答

周转餐盒维修台按现行配件表和清洗交接页回答型号兼容问题，并将每个事实对到原始凭据。

## 本地运行

运行环境为 Python 3.11.2。只使用标准库，SQLite 以 WAL 模式保存状态。

```sh
python3 -m app seed
python3 -m app demo
python3 -m app deltas --limit 4
python3 -m app --actor demo-viewer --role viewer search examples/query.json
python3 -m app --actor demo-viewer --role viewer search examples/dirty-query.json
python3 -m app operate examples/operation.json --key sample-operation
python3 -m unittest
```

正常样例首条结果为 `SE-C12`。异常样例结果为空或需澄清。

## 新版目录观察交班

`app/handover.py` 用确定性的 60,000 次曝光台账（东门/西门/南门 × 旧版/新版）复算站点完成率与空结果率，并生成交班文档：

```sh
python3 -m app --db data/handover.sqlite3 handover --rebuild \
  --json reports/handover-readback-2026-12-08.json \
  --markdown docs/handover-2026-12-08.md
python3 -m unittest tests.test_handover -v
```

回算在单个只读事务内钉住一个完整 release generation 并复核快照 checksum；同一回执重试经 `responses` 主键与幂等语义只计一次；命令附带发布失败/回滚与回读并发演练，并按 10 秒、256 MiB 预算校验。交班结论与逐站回读见 `docs/handover-2026-12-08.md`。

## 业务流程

- 从二维码或口头名称解析型号
- 追问清洗交接时复核上轮配件号
- 按站点切换凭据访问范围
- 换版后拒绝旧会话继承

## HTTP 服务

设置三个不同的 CATALOG_*_TOKEN 后运行 `python3 -m app serve --seed`。使用 Docker 时，也可运行 `docker compose up --build`。默认绑定同机的 8000 端口。

可用接口见 [HTTP 字段](docs/http.md)，上线与回滚规则见 [变更发布](docs/releases.md)。
