# 机房 UPS 接收进程 · 文件描述符（RLIMIT_NOFILE）耗尽演练

模拟机房 UPS 电压接收进程被占满文件描述符的现场：**已连接设备照常上报电压并收到
回执，新连接要么等空位、要么收到忙回报，且接收进程绝不能陷入 accept 忙循环。**

## 组件

| 组件 | 文件 | 角色 |
| --- | --- | --- |
| 接收进程（独立 TCP 进程） | `receiver/receiver.py` | 启动即 `setrlimit(RLIMIT_NOFILE)` 压低上限，基于 `selectors`（epoll）的非阻塞 TCP 服务；事件驱动整份发布状态 + mtime 心跳 |
| Compose 就绪检查 | `receiver/healthcheck.py` | 校验完整状态 JSON + 心跳新鲜 + receiver pid 存活，作为 `docker-compose.yml` 的 healthcheck |
| Flask 本地演练页 | `web/app.py` + `web/templates/index.html` | 维持多条真实样例连接、发读数、开关诊断文件、发起限时探针；展示真实写入次数与在线/过期状态 |
| 自测脚本 | `tests/selftest.py`（8 项）、`tests/web_api_test.py`（9 项）、`tests/lifecycle_test.py`（15 项）、`tests/run_integration.sh` | 端到端验收，含空闲写入、满额变化 1s 发布、强停 3s 标过期、同卷重启就绪 |
| 编排 | `Dockerfile`、`docker-compose.yml` | 两个容器 + 共享卷 + 基于首份完整状态的 healthcheck 门控 |

两个进程解耦：

* **数据面**：设备 → 接收进程的真实 TCP 长连接，换行分隔 JSON（`reading`/`ack`/`busy`）。
* **控制面**：网页 → named pipe（`shared/control.fifo`），只在写入瞬间占一个 fd，
  不常驻 TCP。
* **状态面（事件驱动整份发布 + mtime 轻量心跳）**：
  接收进程启动时预开常驻 fd 并发布**首份完整** `shared/status.json`
  （`status_writes=1`，带 `boot_id`/`started_at_ms`）；此后**只有真实状态变化**
  （设备接入/退出、诊断文件开/关、busy 回报、accept 失败、reserve 翻转）才在主循环
  下一拍把整份 JSON 重写一次（同一拍多变化合并），变化到落盘通常几十毫秒内、保证
  1 秒内，且写盘不新开 fd，**24/24 满额时照样发布**。空闲时主循环每 0.5s 只对
  `status.json` 做一次 `utime` 心跳（刷新 mtime，不重写内容、不增加写入计数），
  网页与 compose healthcheck 据此判断进程存活。

值班页新增：

* **「整份状态实际写入」次数**（`status_writes`，接收进程计数，与日志中
  `状态整份写入 #N reason=...` 逐条一致）及最近写入原因、最后完整状态时刻；
* 在线/过期徽标：心跳年龄超过 `STATUS_STALE_MS`（默认 1500ms）即把最后一份完整
  状态标为**过期**（红色横幅 + 卡片描边），数值保留可查看，运行时长冻结在最后快照；
  在线时运行时长由页面按 `started_at_ms` 实时推算，空闲也照常走动；
* 状态区 500ms 快轮询、表格区 1s 轮询；网页后端在状态文件半包/暂不可读时重试并
  回退到最近一份内存完整状态。

编排侧 `receiver` 的 healthcheck 改为 `python -m receiver.healthcheck`
（`receiver/healthcheck.py`，纯标准库）：必须同时满足 ① `status.json` 是带
`boot_id/status_writes` 的完整 JSON；② mtime 心跳年龄 ≤ `HEALTH_FRESH_S`（3s）；
③ 状态里的 `pid` 在容器内仍存活。强停后卷上残留的旧状态（旧 `boot_id`、mtime
停更、pid 消失）不会判就绪；**沿用同一命名卷重启时，要等新进程发布首份完整状态、
心跳开始，healthcheck 才通过，`web` 的 `depends_on: condition: service_healthy`
才放行，页面才恢复在线。**

## fd 预算（FD_LIMIT=24，运行时实测为准）

```
stdin/out/err 3 + epoll 1 + listen 1 + 控制FIFO 1 + 状态文件 1 + reserve 0/1
+ 每条设备连接 1 + 每个诊断文件 1
```

诊断文件是接收进程里真实的 `open()` 句柄（`shared/diag/diag-N.log`），用真实连接 +
真实文件把 fd 占满。

> 空闲心跳只调用 `os.utime(STATUS_PATH)`（`utimensat` 路径操作）刷新 mtime，
> **不占用常驻 fd、不打开临时文件**，因此不进入上面的预算；compose healthcheck
> 是每 1s 起一个短命的 `python -m receiver.healthcheck` 进程，检查完即退出，
> 不计入接收进程预算。状态整份写入始终复用启动时预开的那 1 个状态 fd。

## 满额时的 accept 策略（核心）

1. **有空位** → 普通 `accept`，注册为非阻塞长连接，后续读数/回执正常处理。
2. **无空位但持有 reserve fd** → 关闭 reserve 腾出 1 个名额，取出 backlog 里的下一个
   连接，立即回 `busy` 帧后关闭（`pending_reject` 保证腾位名额不会被普通连接吞掉），
   之后在出现 ≥2 个空位（`RESERVE_HEADROOM`）时补回 reserve。
3. **无空位且无 reserve** → **直接门控，不发起 `accept` 系统调用**，排队连接留在
   backlog 等空位（客户端表现为等待/超时）。

这样可预测的 EMFILE 根本不会被发起；只有「spare 检查与 accept 之间名额被抢占」的
罕见竞态才真正返回 EMFILE，计入 `accept_failures` 并指数退避（50ms→250ms 封顶）。
主循环的 `select` 在退避/门控期间真正睡眠，**不会 accept 忙循环**。

> 开发中实测过两个反模式并已修复：① reserve「补开占掉唯一空位 → 再 EMFILE → 再补」
> 的乒乓，会把失败计数刷到每秒数万；② 满额仍反复发起注定 EMFILE 的 accept。
> 现在用「reserve 安全余量 + 满额门控」从源头消除。

## 探针语义（网页可配）

* `wait`：拿到 busy/超时就按间隔重试，直到接通或限时到期。
* `failfast`：拿到 busy/拒绝/超时立即结束。
* 判定：**收到本次读数的 ACK 回执才算 `connected`**；收到 busy 记 `busy`；
  连接错误记 `error`；到期无答复记 `timeout`。页面展示每次尝试、总耗时与
  接收进程实际 `accept_failures`。

## 运行

### Docker Compose（推荐交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`docker-compose.yml` 同时在容器层面给 receiver 设了 `ulimits.nofile`，进程内部再
`setrlimit` 收紧到 24，便于在小预算下真实占满。receiver 的 healthcheck 每秒执行
`python -m receiver.healthcheck`，只有新进程发布完整状态且心跳新鲜、pid 存活才
healthy；web 通过 `depends_on: condition: service_healthy` 等这一门槛。

### 不用 Docker 的本地自测

```bash
# 1) 接收进程端到端（脚本会自行拉起 receiver 子进程，8 项检查含空闲写盘纪律）
python3 -I tests/selftest.py

# 2) 网页 HTTP API 全链路 + 生命周期三场景（脚本内拉起 receiver + web）
bash tests/run_integration.sh
#   = tests/web_api_test.py（9/9 页面 API 序列）
#     + tests/lifecycle_test.py（15/15：空闲写入 / 满额变化 / 强停重启）

# 3) 单独跑生命周期验收（自带独立端口 19010/8011 与临时共享卷，
#    会拉起真实 receiver A/B 两代与真实 Flask 网页，并原样执行 healthcheck.py）
python3 -I tests/lifecycle_test.py
# 可用 LIFECYCLE_RECV_PORT / LIFECYCLE_WEB_PORT 换端口；报告在 test-results/lifecycle.json
```

> 网页依赖 Flask（`pip install -r web/requirements.txt`）；接收进程与所有
> 验收脚本的接收端部分只用 Python 标准库。

## 实测结果（本次改造，本机 Debian 12 / Python 3.11 / FD_LIMIT=24）

本轮在同一环境完整跑通三套自动化验收，并额外用 jsdom 执行真实页面脚本做了
DOM 级时序验证；`docker compose config`（Compose v2.29.7）校验编排文件 rc=0。

* `tests/selftest.py`：**8/8 通过**（原 7 项保留并把第 5 项的「状态 ts 推进」
  改为「mtime 心跳推进」，新增第 7 项空闲写盘纪律）。第 7 项实测：关闭全部测试
  连接并收敛后，2.5s 安静窗口内 `status_writes` 23→23、`status.json` 原始字节
  完全相同，而 mtime 前进约 2.41s。
* `tests/web_api_test.py`（经 `tests/run_integration.sh` 拉起真实 receiver+Flask）：
  **9/9 通过**——10 条样例连接、诊断占满 `open_fds=24/24, spare=0`（diag 成功
  开到 7 个，其余 EMFILE 被接收端容错）、满额批量上报 10/10 ACK、failfast 与
  wait 探针语义不变、8s 连接压力窗口 accept 失败增量 0（总失败仅 1 次罕见竞态）、
  关诊断后恢复接入且旧连接 12/12 上报成功。
* `tests/lifecycle_test.py`：**15/15 通过，且连续两次复跑结果稳定**
  （报告 `test-results/lifecycle.json`，进程日志在脚本打印的临时卷目录）：
  - **空闲写入**：A 启动后首份发布距进程拉起约 **0.05s**，`status_writes=1`；
    随后 4s 纯安静窗口计数保持 1、文件字节 hash 一致，mtime 前进 **4209ms**
    （0.5s 心跳节拍），网页 `/api/status` 始终 `stale=false`、心跳年龄 27~235ms；
    receiver 日志中「状态整份写入」条数（19）与终态 `status_writes`（19）逐条相等，
    原因序列全部是 `startup/device_connect/reserve_closed/busy_reject/
    device_disconnect/diag_open/diag_close` 等真实事件，**没有任何定时写入**
    （日志可见启动后到首次设备接入之间有约 5s 的零写入空隙）。
  - **满额状态变化（24/24）**：13 条真实连接 + 诊断/reserve 动态占满
    `spare_slots=0`（过程中真实触发 1 次 busy）。随后：满额下关闭 1 条旧连接 →
    **20ms** 内观测到整份发布（`reason=device_disconnect`，devices−1）；
    回填诊断重新满额后关闭 1 个诊断文件 → **21ms** 内发布
    （`reason=diag_close`，diag−1）；腾出名额后新设备握手 ACK 并接入 →
    **1ms** 量级内发布（`reason=device_connect`，devices+1）。均远低于 1s 上限，
    且写盘全程复用常驻状态 fd。
  - **强停标过期**：`kill -9` A（无优雅清理、卷上状态保留）后，轮询真实 Flask
    `/api/status` 首次返回 `stale=true` 耗时 **1.10s**（阈值 1500ms + 轮询粒度），
    返回体仍是 A 的最后完整状态（同 `boot_id/pid`、`status_writes=19`、
    open_fds/devices/diag 等字段齐全），磁盘文件字节与强停前完全一致；
    对死进程执行 `receiver/healthcheck.py` 立即 rc=1
    （`pid=... 已不存在`）。
  - **同卷重启就绪与恢复**：用同一临时卷（同 `status.json`/`control.fifo` 路径）
    拉起 B，B 距启动 **0.05s** 发布首份状态（新 `boot_id`、`status_writes` 重新
    从 1 起）；原样执行 compose healthcheck 命令随即 **rc=0**
    （`healthcheck ok: boot=... pid=... writes=1 hb_age=0.04s fds=12/24`）；
    网页 API 在 **2ms** 内恢复 `stale=false` 且返回新代次；B 上再开诊断文件，
    写入 1→2 并同步到网页。
* **真实页面 DOM 时序（jsdom 24 加载 `web/templates/index.html` 并执行其内联
  脚本，fetch 打真实 Flask，脚本 `tests/../` 外的 `/tmp/ups-jsdom/harness2.cjs`）**：
  初始渲染「在线」徽标、`整份状态实际写入 = 1`、`fd 12/24`、运行时长可见；
  kill -9 后首个 stale API 响应在 **1404ms**（心跳年龄 1672ms），DOM 首次出现
  「● 状态已过期」红徽标与横幅在 **1410ms**（≤3s），同时写入次数仍为 1、
  `fd 12/24` 保留、运行时长显示「0 s（最后快照）」；同卷重启后 DOM 在 **502ms**
  内恢复「在线」、代次变化、写入计数归 1。页面内联脚本经 `node --check` 通过，
  脚本引用的全部元素 ID 均存在于模板。

> 与旧基线的差异说明：旧版每 0.3s 无条件 `write_status()`，自测第 5 项靠
> `status.ts` 前进证明进程活着；新版空闲不写 JSON，存活证据改由 mtime 心跳承担，
> 因此旧断言已相应替换为 mtime/写入计数断言。

## 待补项 / 已知边界

* **本环境没有 Docker 引擎/CLI 与 docker.sock，且无 root/用户命名空间，无法实际
  `docker compose up --build`**。已完成的等价核对：用官方 Compose v2.29.7 二进制
  `docker compose config` 解析编排文件 rc=0（healthcheck 模块命令、环境变量、
  `depends_on: service_healthy`、共享卷均正确渲染）；`receiver/healthcheck.py`
  以与 Compose 完全相同的调用方式（`python receiver/healthcheck.py` + 相同环境
  变量）在真实进程上验证了死/活/重启三种返回；`lifecycle_test.py` 按 compose 的
  双容器拓扑（receiver + 同一镜像里的 Flask web + 同一共享卷路径）实跑了全部
  时序。交付到有 Docker 的主机后仍应跑一次 `docker compose up --build` 做最终复核
  （首次构建会 `pip install flask==3.1.3`）。
* 存活判定依赖 `status.json` 的 **mtime 心跳**：Compose 命名卷由同一宿主机内核
  提供时钟与 mtime，两个容器看到的时钟一致；若将来把共享卷换成跨主机网络文件系统
  （NFS/CIFS 等），需确认 mtime 语义与时钟同步，或改为独立 `heartbeat` 文件。
* 状态文件仍用常驻 fd 原地重写（非原子 rename——满额时无法再开临时 fd 做
  rename 双缓冲，这是「满额也能发布」的代价）。已把写序改为「先写新内容再
  ftruncate 截尾」以消除空文件窗口，网页侧 4 次重试 + 最近一份完整状态内存兜底，
  自测中强停均发生在空闲期、文件字节完好；若 SIGKILL 恰好落在一次整份写入的
  极短窗口内，文件可能半包，此时网页会用缓存的最后完整状态标过期展示。
* 过期阈值（`STATUS_STALE_MS=1500`）与页面 500ms 轮询是按 0.5s 心跳留 3 倍余量
  调的，实测 DOM 标过期约 1.4s；在极端过载、主循环长时间得不到调度的主机上可能
  抖动，可经 `STATUS_STALE_MS` 调整，但需保证「阈值 + 一个轮询周期」仍小于 3s
  （必要时把页面 `refreshStatus` 的 500ms 间隔一并调小）。
* backlog 固定为 8；极端高并发且长时间满额时，超出队列的新连接会被内核直接拒连，
  当前由探针 `error` 结果体现，未做自动限流/告警。
* 网页为单进程内存态（样例连接、探针结果存内存），重启即清空，仅用于本地演练；
  页面 DOM 时序用 jsdom 验证而非真实浏览器，建议在交付主机上用浏览器人工点一次
  强停/重启复核徽标动画。
* 未做鉴权/TLS，控制 FIFO 与页面都只面向可信本地环境。
