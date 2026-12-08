# 打印网关补发恢复台

打印网关下线后，值班员用本工具导入**单条 HTTP/2 连接的已解码记录**，核对哪些标签可以补打，
勾选后经 HTTP 向本地样例打印端补发。同一连接同一流，无论多少个页面同时点击，只发送一次。

## 判定口径

记录中的 GOAWAY 帧可能不止一个（HTTP/2 允许先发一个带较高末流号的 GOAWAY，再发最终帧），
因此以**最小末流号 `min_last_stream_id`** 作为安全水位：

| 标签情况 | 分类 | 处置 |
| --- | --- | --- |
| 已有完成回执（`completed=true`） | 已有回执 | 不处理 |
| 无回执 **且** `stream_id > 最小末流号` | 可补发 | 页面可勾选补发 |
| 无回执但 `stream_id ≤ 最小末流号` | 留待查单 | 不可勾选，人工查单 |
| 整条记录缺 GOAWAY | 留待查单 | 无法确认对端是否已处理，全部无回执标签留待查单 |

GOAWAY 末流号下调后重新导入同一连接记录，原 held 标签会自动放开为可补发
（已进入补发流程的标签状态保持不动）。

## 目录

```
app/common.py    记录解析、分类判定、幂等键
app/gateway.py   Flask 恢复页 + 补发台账（每流一把锁的幂等状态机）
app/printer.py   样例打印端（先入队立即回执，后台线程延迟落定打印结果）
app/templates/   恢复页前端
sample-data/     三份样例记录（常规 / 末流号下调 / 缺 GOAWAY）
tests/e2e_test.py 纯标准库端到端实测脚本
Dockerfile, docker-compose.yml
```

## Docker Compose 启动（交付方式）

```bash
docker compose up --build
# 恢复页: http://localhost:8080/
# 样例打印端: http://localhost:8081/ （GET /jobs 可核对实际入队的标签）
```

- `gateway`（8080）：1 worker + 多线程。**必须单 worker**，幂等台账是进程内内存态，
  多 worker 会绕开同一把锁。
- `printer`（8081）：`PRINTER_DELAY` 控制回执延迟秒数；`PRINTER_HANG=1` 时 `/print`
  挂起不响应，用于人工制造补发超时。
- `HTTP_TIMEOUT`（默认 3 秒）：网关等待打印端回执的超时。

## 补发与幂等语义

状态机：`PENDING → SENDING → ENQUEUED → SUCCESS/FAILED`，异常分支 `ERROR`，
超时分支 `UNKNOWN`。

- 每个 `(connection_id, stream_id)` 一把锁；只有 `PENDING` 状态会真正发 HTTP，
  其余状态（含 ENQUEUED / SUCCESS / FAILED / UNKNOWN / ERROR）重按只返回当前状态，
  返回体带 `deduped=true`，`send_attempts` 不增加。
- 打印端超时只代表**回执**没等到，请求可能已被对端入队，因此置 `UNKNOWN（结果未知）`
  并禁止重发；值班员可通过「查回执/刷新」向打印端核对该 job 的真实结果。
- 页面每行展示：等待时长（秒）、补发状态与原因、打印端 job_id / 入队时间 / 回执、
  实际尝试次数；打印端 `GET /jobs` 列出实际入队的全部标签用于交叉核对。
- 补发是**逐条 HTTP POST**（勾选多项时网关串行调用），便于按流隔离失败与幂等。

## 本地无 Docker 运行（沙箱实测方式）

```bash
./run_local.sh                 # 用 gunicorn 起 8080/8081 两个进程
python3 -I tests/e2e_test.py   # 端到端实测（43 项断言）
```

测试钩子 `POST /api/_test/printer-url` 仅在 `ENABLE_TEST_HOOKS=1` 时存在，
用于把打印端指向不可达地址制造超时；compose 默认不开启该变量。

## 记录格式

见 `sample-data/sample-record.json`。必填：`connection_id`、`labels[].stream_id`（正整数、
同连接不重复）、`labels[].label`；`goaways` 缺省或为空数组按「缺 GOAWAY」处理。
