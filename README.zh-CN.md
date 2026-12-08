# heisenloop

**面向 Python asyncio 的确定性仿真测试（Deterministic Simulation Testing）。**

把你真实的 asyncio 代码（服务端、客户端、重试、超时）原封不动地放进一个由种子决定的世界：
虚拟时间、会出故障的网络、会崩溃的机器、会丢数据的磁盘、会说谎的时钟。
每一次运行都只由一个整数决定。生产环境里百万分之一概率出现的竞态，在这里**同一个种子每次都会出现**：
海森堡 bug（Heisenbug）变成玻尔 bug（Bohrbug）。

[![CI](https://github.com/lu666by/heisenloop/actions/workflows/ci.yml/badge.svg)](https://github.com/lu666by/heisenloop/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/heisenloop)](https://pypi.org/project/heisenloop/)
![Python 3.11–3.14](https://img.shields.io/badge/python-3.11%20%E2%80%93%203.14-3776ab)
![零依赖](https://img.shields.io/badge/dependencies-0-success)
[![MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

[English](README.md) | 简体中文 | [设计文档（英文）](docs/design.md)

<p align="center">
  <img src="docs/img/wal-unsynced-recovery.svg" alt="一个失败种子的时间线：数据库节点崩溃、重启，三个客户端在读写" width="100%">
</p>
<p align="center"><sub>
<a href="examples/wal_kv.py"><code>examples/wal_kv.py</code></a> 的第 280 号种子：进程崩溃（红 ✕）、重启（▲）、
节点宕机（灰色）、客户端操作（绿色：成功；琥珀色：结果未知），以及证明“已确认的状态丢了”的那次读（红框）。
</sub></p>

## 为什么需要它

并发和分布式代码总是坏在事件之间的缝隙里：`write()` 和 `fsync()` 之间的一次崩溃、持有租约时的一次 GC
停顿、超时已经触发之后才到达的一个回复。这些交错极其罕见，单元测试抓不到，生产环境会遇到，事后谁也复现不了。

FoundationDB 的做法是：把整个系统放进确定性仿真器，注入故障，探索数以百万计的交错，并给每个失败附上一个
能精确重放的种子。TigerBeetle、Antithesis、madsim、turmoil 把这个思路带到了其他生态。
**heisenloop 把它带到 asyncio，而且被测代码一行都不用改。**
`asyncio.open_connection`、`start_server`、`wait_for`、`TaskGroup`、`time.monotonic()`、`uuid.uuid4()`
在仿真里都照常工作。

## 快速上手

```bash
pip install heisenloop
```

```python
# test_bank.py
import asyncio
import heisenloop


@heisenloop.simulate(seeds=500)
async def test_transfers_never_overdraw(sim):
    balance = {"alice": 100, "bob": 0}

    async def transfer(src, dst, amount):
        await asyncio.sleep(sim.random.uniform(0, 1))        # 请求到达
        if balance[src] >= amount:                           # 先检查……
            await asyncio.sleep(sim.random.uniform(0, 0.02))  # ……问一下账本服务……
            balance[src] -= amount                           # ……再执行
            balance[dst] += amount

    await asyncio.gather(transfer("alice", "bob", 80), transfer("alice", "bob", 80))
    assert balance["alice"] >= 0, balance
```

```text
$ pytest test_bank.py
E   AssertionError: {'alice': -60, 'bob': 160}
E   [heisenloop] failed on seed 13 (14 of 500 seed(s) tried)
E   [heisenloop] replay: pytest 'test_bank.py::test_transfers_never_overdraw' --hl-seed 13
E   [heisenloop] report: .heisenloop/test_transfers_never_overdraw-seed13.html
E   [heisenloop] determinism: replay reproduced the failure exactly
```

500 个种子模拟了好几分钟的活动，实际只花不到一秒，因为时间是虚拟的：`asyncio.sleep(3600)` 会立刻返回，
返回时虚拟时钟正好是 t = 3600。

## 测试一个真实系统

一个 *scenario* 搭起一个小世界：运行你的服务的节点、客户端、一个捣乱的对手，最后检查客户端看到的东西是否合理：

```python
import asyncio
import heisenloop
from heisenloop.lincheck import KVModel


async def scenario(sim: heisenloop.Simulation) -> None:
    sim.add_node("db", main=kv_server)                     # 你真实的 asyncio 服务
    sim.nemesis(nodes=["db"], faults=("crash", "pause"))   # 随机 kill -9、随机冻结

    async def client(name: str) -> None:
        for i in range(25):
            op = sim.history.invoke(name, ("put", "x", i))
            try:
                await put("db", "x", i)                    # 内部就是普通的 asyncio.open_connection
            except (OSError, TimeoutError):
                sim.history.info(op)                       # 结果未知：可能生效了，也可能没有
                continue
            sim.history.ok(op)
            # ……读操作也这样记录

    await asyncio.gather(*(sim.spawn(client(f"c{i}")) for i in range(3)))
    sim.check_linearizable(KVModel())                      # 所有客户端看到的是同一段历史吗？


report = heisenloop.explore(scenario, seeds=2000)          # 或者：heisenloop explore mod:scenario
```

某个种子失败时，线性一致性检查器会指出哪一次观察是不可能的：

```text
history is NOT linearizable (key 'x'): no legal sequential order exists.
Longest linearizable prefix: 9 of 36 operation(s) in this partition
    7. [  0.1442s ..   0.1521s] c1         put('x', 'c1:5') -> None
    8. [  0.1720s ..   0.1793s] c1         put('x', 'c1:6') -> None
    9. [  0.1823s ..   0.1912s] c0         put('x', 'c0:8') -> None
Model state after that prefix: 'c0:8'
None of the operations that could come next can take effect:
    x [  0.4698s ..   0.6773s] c1         get('x') -> 'c1:6'   <- impossible in this state
    x [  0.4721s ..   0.6845s] c0         get('x') -> 'c1:6'   <- impossible in this state
```

再用 `heisenloop replay mod:scenario --seed N --report out.html`，就能拿到完整事件轨迹和上面那张时间线图。

## 直接跑你真实的 Web 技术栈

aiohttp（服务端和客户端）与 httpx 可以原样在仿真里运行：不用 mock，也不用换 transport。节点名就是主机名，
下文列出的所有故障都会作用在它们打开的连接上：

```python
import asyncio

import httpx
from aiohttp import web

import heisenloop


async def api() -> None:  # 一个普通的 aiohttp 应用
    async def hello(request: web.Request) -> web.Response:
        return web.json_response({"hello": request.remote})

    app = web.Application()
    app.router.add_get("/hello", hello)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, port=8080).start()
    await asyncio.Event().wait()


async def main(sim: heisenloop.Simulation) -> None:
    sim.add_node("api", main=api)  # 通过 http://api:8080 访问
    await asyncio.sleep(0.1)
    async with httpx.AsyncClient(timeout=1.0) as client:
        print((await client.get("http://api:8080/hello")).json())
        sim.network.partition(["driver"], ["api"])
        try:
            await client.get("http://api:8080/hello")
        except httpx.ReadTimeout:
            print(f"ReadTimeout at t={sim.now():.3f}")


heisenloop.run(main)
```

```text
{'hello': '10.0.255.254'}
ReadTimeout at t=1.109
```

[`examples/http_payments.py`](examples/http_payments.py) 是一个支付 API（aiohttp），通过银行服务（另一个 aiohttp
应用）扣款；结账客户端（httpx）在请求超时后会重试。故障注入器让银行偶尔出现 GC 停顿。heisenloop 在第一个种子就找到了
重复扣款：不只是最朴素的版本，连按 `Idempotency-Key` 回放已存响应的版本也会出错，因为它是在调用银行 *之后* 才保存响应：

```text
$ heisenloop replay examples.http_payments:check_then_act --seed 0 --trace 400 | grep -E "o0|pause|resume"
AssertionError: order o0 was charged 2 times (at t=[2.8843, 2.9081]); the client got {'transfer': 4, 'order': 'o0'}
[t=    1.264614 step=      98] bank       node.pause       duration=1.5970824376160646
[t=    1.267566 step=     100] -          log              msg=attempt order=o0 attempt=1
[t=    2.267566 step=     176] -          log              msg=retry order=o0 error=ReadTimeout
[t=    2.467566 step=     207] -          log              msg=attempt order=o0 attempt=2
[t=    2.861696 step=     301] bank       node.resume      deferred=8
[t=    2.884273 step=     357] bank       log              msg=charged order=o0 amount=10
[t=    2.908133 step=     442] bank       log              msg=charged order=o0 amount=10
```

修复方法是在干活之前先占住这个 key，重复请求就会等待原请求的结果；修复版在 CI 里跑 2000 个种子，笔记本单核上每个约 45 ms。

它是怎么做到的（也说明边界在哪里）：`loop.getaddrinfo` 解析节点名（包括 anyio 传入的 IDNA 编码 `bytes`）；
`loop.sock_connect` 加 `create_connection(sock=...)` 模拟了 aiohttp 通过 aiohappyeyeballs 做的裸 socket 连接；
aiohttp 的 aiodns 解析器会在 C 线程里发真实 DNS 请求，仿真期间换成它自带的 `ThreadedResolver`；httpcore 检查空闲连接
是否已被服务端关闭时，改为询问仿真 socket，而不是调用 `select()`，所以 keep-alive 连接池的行为和生产环境一致。
请在仿真开始前导入 aiohttp 和 httpx：这些替换只作用于已经加载的模块。

## 它真的能找到 bug

[`examples/`](examples) 里有三个小系统，分别埋着经典的持久化、分布式锁和重试错误。每种模式和正确版本只差一个决定：

| 示例 | 错误 | 首个失败种子 | 发现用时 |
|---|---|---:|---:|
| [`wal_kv`](examples/wal_kv.py) `buggy_ack` | 写入还没 `fsync` 就回复成功 | 0 | 0.15 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_dirty_reads` | 写入还没持久化就对外可读 | 21 | 0.46 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_no_truncate` | 恢复时保留了撕裂的日志记录 | 1 | 0.05 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_unsynced_recovery` | 恢复时信任了页缓存 | 280 | 11.1 s |
| [`lease_lock`](examples/lease_lock.py) `unsafe` | 只用租约锁，没有 fencing | 0 | 0.08 s |
| [`lease_lock`](examples/lease_lock.py) `check_clock` | 写之前再看一眼时钟确认租约 | 10 | 0.86 s |
| [`lease_lock`](examples/lease_lock.py) `fenced_writes` | fencing token 只校验写、不校验读 | 12 | 1.18 s |
| [`http_payments`](examples/http_payments.py) `no_key` | 重试 POST 却没有幂等键 | 0 | 0.21 s |
| [`http_payments`](examples/http_payments.py) `check_then_act` | 幂等键在干完活之后才记录 | 0 | 0.04 s |

正确版本能通过成千上万个种子（CI 里 `wal_kv:correct`、`lease_lock:fenced` 和 `http_payments:reserved` 各跑 2000 个）。
数据来自 [`benchmarks/hunt.py`](benchmarks/hunt.py)，Python 3.12，笔记本单核。

其中两行不是事先计划好的：

* **`buggy_unsynced_recovery`** 原本就是“正确版本”，直到 heisenloop 找到一个让它失败的种子。
  进程崩溃（而不是断电）之后，日志里没 fsync 的尾部还留在内核页缓存里；恢复逻辑把它重放出来并提供给客户端读，
  紧接着一次断电又把它抹掉了。客户端读到的值，对磁盘来说从未存在过。PostgreSQL 在崩溃恢复开始前会先 fsync
  整个数据目录（`SyncDataDirectory`），防的正是这件事。修复后的版本在对外服务前先 fsync 日志。
* **`fenced_writes`** 是 Kleppmann 那篇
  [*How to do distributed locking*](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
  里的标准修法：存储拒绝携带旧 fencing token 的写。但当锁保护的是“读-改-写”时这还不够：新的持有者可能在旧持有者的写落地之前就
  *读* 了。读也必须带上 token。

## 能注入哪些故障

| 故障 | 方法 | 被测代码的感受 |
|---|---|---|
| 进程崩溃（`kill -9`） | `node.crash()` | 任务停在 `await` 处：不执行 `finally`、不进 `except`。对端收到 `ConnectionResetError`。文件写入留在页缓存里。 |
| 断电 | `node.crash(hard=True)` | 对端什么也收不到，只能靠超时。没 fsync 的写丢失或被撕裂；没同步的目录项消失。 |
| GC / 虚拟机停顿 | `node.pause(seconds)` | 这个节点冻结，世界照常运转：租约过期、对端超时、报文排队。 |
| 网络分区 | `sim.network.partition(...)`、`isolate`、`block` | 报文被丢弃；TCP 指数退避重传，最终放弃。 |
| 慢链路 | `sim.network.clog(a, b, seconds)`、`set_latency` | 只延迟不丢失，每个方向保持 FIFO。 |
| 分片 | 默认开启 | 一次 `write()` 可能分几次读到，暴露分帧 bug。 |
| 说谎的时钟 | `node.set_clock(offset=..., drift=...)` | 墙上时钟会跳变；时钟会漂移；`time.monotonic()` 永不倒退。 |
| 有损数据报 | `Simulation(network={"udp_loss": ..., "udp_duplicate": ...})` | UDP 丢包、重复、乱序。 |
| 罕见代码路径 | 在你的代码里写 `if heisenloop.buggify(): ...` | FoundationDB 风格的故障点：生产环境永远关闭，仿真里时开时关。 |
| 以上全部随机组合 | `sim.nemesis(faults=(...))` | 一个由种子驱动的 Jepsen 风格捣乱者。 |

磁盘严格按 POSIX 的真实承诺建模，而不是按笔记本上通常的表现：`write()` 先进入易失的页缓存；`fsync()`
让内容持久化；新文件的目录项还需要对目录做一次 `fsync`（`disk.sync_dir()`），否则断电后可能消失。

## pytest 与命令行

```bash
pytest --hl-seeds 5000                # 浸泡测试：每个 @simulate 测试跑 5000 个种子
pytest -k failover --hl-seed 1337     # 重放某一个种子
HEISENLOOP_SEED=1337 python -m pytest # 同上，通过环境变量

heisenloop explore     examples.wal_kv:buggy_ack --seeds 1000 --report-dir reports/
heisenloop replay      examples.wal_kv:buggy_ack --seed 0 --report out.html --trace 40
heisenloop determinism examples.wal_kv:correct --seed 7 --runs 5
```

每个失败种子在报告前都会再重放一次，两次运行的事件摘要必须一致。如果不一致，说明有不确定因素混进了测试
（真实线程、模块级缓存等），heisenloop 会指出两次运行第一次分叉的事件。

## 速度

```text
$ python benchmarks/throughput.py        # Python 3.12，Windows，单核
timers             328,515 timers/s
task switches      733,508 switches/s
TCP round trips     13,635 round trips/s   (131,301 callbacks/s)
```

一次完整的 `wal_kv` 运行（一个数据库、三个客户端、四次崩溃、约 1100 个回调，外加一次线性一致性检查）
大约耗时 20 ms，模拟约 1.6 s 的活动：单核每秒约 50 个种子。

## 原理

* **自研事件循环。** `SimLoop` 从零实现了 `asyncio.AbstractEventLoop`。时钟只是一个数字，直接跳到下一个定时器，
  空闲时间不花任何成本。同一时刻到期的定时器按种子决定顺序；可选的 `scheduler="random"` 会打乱每一批就绪回调，
  以探索任务交错。
* **一个种子，多条随机流。** 每个随机源（延迟、故障、并列排序、`os.urandom`、`random` 模块、你的 `sim.random`）
  都有自己独立的随机流，用 BLAKE2b 从种子派生。加一行日志不会打乱故障时间表，排查时失败的种子会一直失败。
* **节点即“化身”（incarnation）。** 节点每次启动都是一个新化身，保存在 `ContextVar` 里，每个回调在被调度时捕获它。
  崩溃节点就是把化身标记为死亡，事件循环会静默丢弃它的回调。这是在 Python 里实现 `kill -9` 语义的唯一办法，
  因为取消任务会执行它的 `finally` 块。
* **运行期间替换全局状态。** `time.time()`、`time.monotonic()`、`time.sleep()`、`os.urandom()` 和 `random`
  模块在运行期间是虚拟的（结束后恢复）；循环垃圾回收被暂停，避免析构函数在取决于内存分配的时刻触发；aiohttp 的 DNS
  解析器和 httpcore 的 socket 可读性检查都被指向仿真。
* **一切皆有轨迹。** 网络报文、崩溃、fsync、故障以及你的 `heisenloop.log()` 调用构成一条事件轨迹，并维护一个
  滚动 BLAKE2b 摘要。它既是证明重放完全一致的指纹，也是 HTML 报告的数据来源。
* **线性一致性检查** 采用 Wing & Gong 的搜索加 Lowe 的记忆化（与 Porcupine 相同），独立的 key 分开检查
  （P-compositionality），结果未知的操作采用 Jepsen 的语义。测试套件会在随机历史上和暴力搜索的结果交叉比对。

[设计文档](docs/design.md) 讲得更深入，包括 heisenloop 在自己身上发现的几个 bug。

## 局限

* 只支持单线程 asyncio 代码。子进程、信号、TLS 和裸 socket 读写会抛出 `NotSimulated`，而不是悄悄逃出仿真；真实线程
  回调事件循环会让这次运行以 `NondeterminismError` 失败；`run_in_executor` 会内联执行。裸 socket 只支持 aiohttp
  用的“先连接、再交给 transport”这一种模式。
* I/O 必须走 asyncio 的 transport（streams、protocols、datagram endpoints）。在 C 里自己开 socket 的库会绕过仿真。
* TCP 被建模为带延迟、丢包、重传和 RST 的可靠字节流，没有拥塞控制和流控窗口。
* 时钟偏差只影响代码从时钟函数 *读到* 的值；定时器（`asyncio.sleep`）跑在理想的共享时钟上。
* 已崩溃节点的协程在仿真期间不会再运行；但仿真结束后关闭它们时，Python 仍会执行它们的 `finally` 块。
* 种子在相同的 Python 和依赖库版本上可复现。不同版本的 asyncio（以及 aiohttp）内部实现不同，同一个种子在 3.11 和 3.13 上可能走不同的交错。

## 致谢与参考

FoundationDB 仿真测试（Will Wilson，*Testing Distributed Systems w/ Deterministic Simulation*，Strange Loop 2014）·
TigerBeetle VOPR · Antithesis · madsim 与 turmoil（Rust）· Jepsen、Knossos 与 Porcupine ·
Martin Kleppmann，*How to do distributed locking*（2016）。

## 许可证

[MIT](LICENSE)
