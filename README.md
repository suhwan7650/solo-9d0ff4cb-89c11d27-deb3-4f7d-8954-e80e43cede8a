# ACME DNS-01 双权威 DNS 编排 + 本地 TXT 转发器

同一校验域名可以同时挂着多笔证书订单；每笔订单的 DNS-01 TXT 值必须一直保留，
直到所有用到它的订单都结束。本仓库实现这套编排，并提供两台独立的权威 DNS
节点（FastAPI 控制面 + dnslib 数据面），用 Docker Compose 一键起四份服务：

- `ns1` / `ns2`：两台现有权威 DNS 节点；
- `planner`：订单编排器；
- `forwarder`：**新增的本地 TXT 缓存转发器**，续签客户端只问它，它只向
  `ns1`/`ns2` 两台权威查询。

## 结构

```
app/dns_node.py       一台权威 DNS 节点：dnslib UDP/TCP 服务 + POST /zone 控制面
app/planner.py        编排器：订单、发布、就绪探测、重试、合并发布
app/forwarder.py      本地 TXT 转发器：缓存递减 TTL、并发回源、宽限旧值、
                      SERVFAIL、同名刷新序号防迟到覆盖；DNS 数据面 + FastAPI
                      观察面（/docs、/api/lookup、/api/cache、/admin/*）
app/sample_seed.py    Compose 一次性任务：向两台权威幂等推送 TTL=3 短样例
scripts/demo.py       编排器演示：节点不同步、节点下发失败、迟到旧更新、合并发布
scripts/forwarder_demo.py  转发器自检：短 TTL 3→2→1、/docs 真实应答、刷新交错、
                           可选 --docker-outage 双节点断连/恢复答空
tests/                端到端测试（真实 DNS socket + 真实 HTTP），
                      test_failover.py 覆盖编排器，test_forwarder.py 覆盖转发器
```

### 转发器（续签客户端实际读取的入口）

| 入口 | 地址（Compose 默认） | 说明 |
| --- | --- | --- |
| DNS（UDP+TCP） | `127.0.0.1:5353` | 客户端把它当本地解析器，只查 TXT |
| Swagger 文档 | http://127.0.0.1:8080/docs | 在 `GET /api/lookup` 的 `name` 里输入域名，Execute 后看到的是转发器**真实 DNS 应答**（rcode、标志位、每条 TXT 的实际 TTL）+ 缓存状态 |
| 仪表盘 | http://127.0.0.1:8080/ | 查询框、缓存 TTL 倒计时表、上游探测、运行配置 |
| `GET /api/lookup?name=...[&refresh=true]` | `:8080` | 转发器向自己的 DNS 端口发一次真实查询并返回 wire 应答 + 缓存诊断 |
| `GET /api/cache` | `:8080` | 全部缓存条目、剩余 TTL、采纳序号、事件日志 |
| `POST /admin/refresh` | `:8080` | `{name}` 强制发起一轮同名回源（交错测试/演示用） |
| `GET/POST /admin/config` | `:8080` | 运行时调整 `grace_period`、`upstream_timeout`、`empty_ttl` |
| `POST /admin/reset` | `:8080` | 清空转发器缓存（不影响权威节点） |

转发器环境变量（`docker-compose.yml` 已给出样例）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `UPSTREAM1_DNS` / `UPSTREAM2_DNS` | 本机直连时 `127.0.0.1:5301/5302` | **仅有的两个上游**，Compose 内为 `ns1:53`、`ns2:53` |
| `GRACE_PERIOD` | `15` | 原 TTL 到期后，双节点都失败时仍可 TTL 0 返回旧值的宽限秒数（可配置） |
| `UPSTREAM_TIMEOUT` | `1.5` | 单个上游 DNS 查询超时秒数 |
| `EMPTY_TTL` | `10` | 采纳的“NOERROR 空答复”在缓存中的保留秒数 |

### 转发器关键语义

- **缓存有效直接应答，TTL 递减**：采纳上游应答时记录原始 TTL 与采纳时刻；
  每次查询把剩余 TTL（向上取整）写进 DNS 应答，短 TTL 样例里可看到
  `3 → 2 → 1`。缓存命中不再向上游发查询。
- **回源时任一节点 NOERROR 即采纳**：一轮刷新并发查询两台，第一个
  NOERROR 应答（无论来自 ns1 还是 ns2）即被采用；带 TXT 就缓存 TXT，
  **NOERROR 但没有 TXT（答空）就以“空答案”覆盖并清掉旧值**。
- **两台都查失败**：仅当存在非空旧值且当前时间落在
  `采纳时刻 + 原 TTL + GRACE_PERIOD` 窗口内时，返回旧值且 **TTL=0**；
  超过宽限期（或没有旧值）一律回 **SERVFAIL**。
- **先发起的同名刷新晚回来，不能盖掉较新答复（含空答复）**：每个同名
  刷新在发起时分配单调递增的 per-name token；结果采纳时只有
  `token >= 已采纳 token` 才生效，较早轮次的迟到结果记为
  `discard_stale` 并丢弃。较新的答复即使是空集合也同样受保护。
- **等待上游不阻塞其他域名**：DNS 服务基于 dnslib 多线程 server，回源
  在独立线程池并发；某个域名的上游慢/断只影响该域名自己的请求
  （测试用门禁脚本化上游验证了这一点）。
- 非 TXT 类型（A/AAAA 等）不做缓存，按顺序透传给两台权威之一；转发器
  本身不做递归，也绝不查询这两台之外的任何解析器。

### 编排器 API（默认 `http://127.0.0.1:8000`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/orders` | `{order_id, name, txt_value}` 登记订单；相同订单重复登记幂等返回 200 |
| GET | `/orders?status=open` | 列出订单 |
| GET | `/orders/{id}` | 单笔订单 |
| GET | `/orders/{id}/readiness` | 查两台 DNS 的实际 TXT；都含该值才 `ready=true`，否则 `missing_nodes` 指明是哪台 |
| POST | `/orders/{id}/close` | 结束订单；只撤下其他未结束订单用不到的值 |
| POST | `/retry` | 按**当前未结束订单**重新下发，绝不回放旧快照 |
| POST | `/publish` | 立即下发当前待同步的域名 |
| POST | `/mode` | `{mode: immediate|coalesced, coalesce_ms}` 逐次发布 / 短暂合并连续变更 |
| GET | `/state` | 订单、期望值、每台节点的确认情况与发布事件 |

### 节点 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/zone` | `{name, values, ttl, generation}` 用完整值集替换该名记录 |
| GET | `/zone` | 当前 zone 快照 |
| GET | `/health` | 健康信息 |
| POST | `/admin/fail?after=N` | 演示/测试钩子：接受 N 次后开始返回 503（`-1` 关闭） |
| POST | `/admin/delay?ms=N` | 演示/测试钩子：把后续**下发**延迟 N 毫秒应用（`0` 关闭） |
| POST | `/admin/dns-delay?ms=N` | 演示/测试钩子：把后续 **DNS 应答**延迟 N 毫秒；延迟在应答构造之后插入，在途查询仍携带开始时读到的旧记录，用于复现转发器“旧刷新晚回来”的交错场景 |

DNS 数据面在容器内是 53/udp 和 53/tcp；宿主机映射为 ns1 `5301`、ns2 `5302`。
节点 `/zone` 推送支持每名单独的 `ttl`（短 TTL 样例推 `ttl=3`）；未指定时
用节点启动的 `ZONE_TTL`。转发器 DNS 映射在宿主机 `5353`，HTTP 文档在 `8080`。

## 关键语义

- **共享校验域名的值不提前删除**：每次发布的值 = 所有 `open` 订单在该名下的
  值的并集。结束订单后重算并集，只撤下没有其他 open 订单引用的值。
- **就绪以 DNS 实际结果为准**：`/readiness` 直接向两台 DNS 发 TXT 查询（UDP，
  被截断则走 TCP），只有两台都查到该订单的 TXT 值才报可校验；否则列出
  `missing_nodes` 与原因（无记录 / 只有别的值 / 不可达）。
- **迟到旧更新不能覆盖新记录**：每次发布携带单调递增的 `generation`；节点按
  **同名** 记录比较，较旧的 generation 返回 `stale` 并丢弃。不同名的更新互不影响。
  节点还支持延迟应用，用来复现"旧更新迟到"。
- **单台失败不影响另一台**：下发逐台进行并各自记录确认状态。一台 503 时另一台
  已生效的记录照常可查，`/readiness` 会准确指出失败的那台。`/retry` 按当前
  open 订单重新下发（含刚结束订单的撤下动作），不会复活已撤下的值。
- **逐次 / 合并发布**：`immediate` 每次变更立即下发；`coalesced` 在
  `coalesce_ms` 窗口内合并连续变更（防抖，窗口内再有变更会重置计时），
  窗口结束一次性下发。

## 运行

### Docker Compose

```bash
docker compose up --build -d
# 编排器   http://127.0.0.1:8000/docs
# 权威节点 http://127.0.0.1:8053 (ns1) / http://127.0.0.1:8054 (ns2)，DNS 5301/5302
# 转发器   http://127.0.0.1:8080/docs  （DNS 127.0.0.1:5353）
python scripts/demo.py              # 编排器演示，默认指向 8000/8053/8054
python scripts/forwarder_demo.py    # 转发器短 TTL + 交错自检（见下）
```

`sample-seed` 是一次性服务（`python -m app.sample_seed`）：等两台节点健康后，
自动把短 TTL 样例 `_acme-challenge.short.example.com = short-ttl-v1`（TTL=3，
固定 generation，重复执行幂等）推到 ns1/ns2，转发器等它成功后才启动。因此
`up` 完成后无需先跑脚本，直接在 `/docs` 输入该域名即可看到 TTL 3 的真实应答
并观察递减。

**在 /docs 里看转发器的真实 DNS 应答**：打开 http://127.0.0.1:8080/docs →
找到 `GET /api/lookup` → `Try it out` → 在 `name` 输入
`_acme-challenge.short.example.com`（先跑一次 `python scripts/forwarder_demo.py`
会把 TTL=3 的样例推到两台权威）→ `Execute`。返回的 `dns` 段就是转发器 DNS
端口实际发出的应答（`rcode`/`flags`/每条 TXT 的 `ttl` 与内容），`cache` 段
是对应的缓存状态、剩余 TTL、采纳序号与来源节点。也可以直接用 DNS 客户端：

```bash
dig @127.0.0.1 -p 5353 TXT _acme-challenge.short.example.com +noall +answer +ttlid
# 连续查几次可看到 TTL 3 -> 2 -> 1 递减；缓存过期后自动回源刷新
```

转发器自检脚本覆盖短 TTL 递减、`/api/lookup` 真实应答、刷新交错防覆盖；
加 `--docker-outage` 还会自动执行 `docker compose stop ns1 ns2`，观测
“新鲜缓存 → 宽限 TTL0 旧值 → SERVFAIL”，再 `docker compose start ns1 ns2`
验证恢复后空答复清缓存：

```bash
python scripts/forwarder_demo.py --docker-outage
```

手动复现双节点断连也可以：`docker compose stop ns1 ns2` 后反复 dig
`5353` 端口的样例名；`docker compose start ns1 ns2` 后节点内存 zone 为空，
转发器下一次回源会采纳空 NOERROR 并清掉旧值。

### 不用 Docker（本机 Python）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m app.dns_node --node ns1 --dns-port 5301 --api-port 8053 &
python -m app.dns_node --node ns2 --dns-port 5302 --api-port 8054 &
NODE1_API=http://127.0.0.1:8053 NODE1_DNS=127.0.0.1:5301 \
NODE2_API=http://127.0.0.1:8054 NODE2_DNS=127.0.0.1:5302 \
python -m app.planner &
# 转发器默认就上游到 127.0.0.1:5301/5302，DNS 监听 53、API 8080；
# 本机非 root 时换高端口：
FORWARDER_DNS_PORT=5353 FORWARDER_API_PORT=8080 \
python -m app.forwarder --dns-port 5353 --api-port 8080 &
python scripts/demo.py
python scripts/forwarder_demo.py
```

### 测试

```bash
pip install -r requirements.txt pytest
pytest -q                      # 11 个编排器端到端 + 6 个转发器端到端
pytest tests/test_forwarder.py -q
```

`tests/test_forwarder.py` 用两个**可编程的真实 dnslib 权威服务器**（真实 UDP
socket，支持门禁延迟与停服/重启）和真实转发器 DNS/HTTP 面，确定性覆盖：
TTL 递减且缓存不重复回源；任一节点 NOERROR 采纳；空答复清旧缓存且空答案
本身被缓存；双节点停服后宽限内 TTL0、超宽限 SERVFAIL、恢复答空清缓存；
value 与 empty 两种“新答复”下的迟到旧刷新丢弃；被门禁卡住的域名不阻塞
其他域名；`/docs` 与 `/api/lookup` 的真实 wire 应答。

## 演示脚本覆盖

`scripts/demo.py` 依次演示并自检：

1. 同一 `_acme-challenge.demo.example.com` 下两笔订单，两台节点都能查到各自值。
2. 让 ns2 延迟应用：`/readiness` 报不可校验且只列 ns2，同时显示 ns1 已生效。
3. 结束其中一笔：另一笔的值仍在两台节点上，仍可校验。
4. ns2 拒绝下发：ns1 继续服务，`/readiness` 指出 ns2；恢复后 `/retry` 使两台收敛。
5. 直接向节点发送旧 generation：返回 `stale`，新记录保持不变。
6. 切到 `coalesced` 模式登记新订单：窗口结束一次下发，两台节点都可查。

### `scripts/forwarder_demo.py` 覆盖

脚本对运行中的栈做真实 DNS/HTTP 自检并以 OK/FAIL 汇总：

1. 向两台权威推 `_acme-challenge.short.example.com` 的 `ttl=3` 样例；连续
   三次查转发器，wire TTL 为 `3 → 2 → 1`，且值始终正确。
2. 调 `/api/lookup`（即 `/docs` 用的接口）确认返回真实 NOERROR wire 应答
   与一致的缓存视图。
3. 用两台节点的 `/admin/dns-delay?ms=1200` 卡住第一轮同名刷新 R1；期间把
   记录换成 NEW 并解除延迟；再发起 R2 立即采纳 NEW；R1 的 OLD 晚回来后被
   序号守卫丢弃（缓存事件含 `discard_stale seq=... adopted_seq=...`），
   DNS 最终只返回 NEW。
4. 加 `--docker-outage`：`docker compose stop ns1 ns2` 后记录时间线，断言
   先看到宽限期内 TTL=0 的旧值、随后 SERVFAIL；`docker compose start` 后
   节点空 zone 答空，转发器采纳空答复；再推新值确认恢复服务。

## 已知限制

- 两台节点的 zone 是内存态，进程重启即清空；没有持久化或真正的 zone transfer。
- 转发器缓存也是内存态、单实例；重启后冷启动，没有持久化与多实例协调。
- 转发器只对 TXT 实现完整的缓存/宽限/序号语义；其他 qtype 仅原样透传、不缓存。
- 编排器、节点与转发器的控制面（含 `/admin/*`、`/api/cache`）没有鉴权（用于本地演示）。
- `/admin/fail`、`/admin/delay`、`/admin/dns-delay` 是演示钩子，会改变节点行为，生产部署应移除。
- 没有实现 TXT 值的逐字符 ACME 校验（如 digest 大小写），只做原值比对。
- 合并发布的定时器是进程内的；进程崩溃会丢失未下发的合并批次。
- 未做多编排器实例的分布式协调（单实例假设）。
- 宽限旧值返回 TTL 0 是“尽量继续服务”的演示语义；真实 ACME 续签是否接受
  过期/TTL0 的 TXT 取决于 CA 与客户端，本仓库只保证 DNS 应答行为符合约定。
