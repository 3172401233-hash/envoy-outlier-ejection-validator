# envoy-outlier-ejection-validator

这是一个纯 Python 标准库实现的 **Envoy 异常点驱逐、注册代次围栏、健康统计隔离、
重试幂等和控制面对账验证器**。它用确定性逻辑时钟复现题面中的地址复用事故，并同时运行
安全参考实现与故意不做代次/CAS/幂等围栏的朴素负面对照。

本项目不启动真实 Envoy、不发送网络报文、不依赖第三方包。Endpoint 注册代次、健康结果、
失败统计、驱逐记录、代理快照、重试队列、幂等台账、控制面日志和后端执行计数都在进程内
显式建模。开发验证环境为 Python 3.14.4，代码要求 Python 3.10+。

## 一分钟运行

```bash
# 编译、27 个 unittest、完整 13 项验收、内存压力和 canonical demo
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 完整验收，写入 artifacts/ 下 JSON 报告和 JSONL trace
python3 run_validator.py acceptance

# 快速验收（较小基准负载）
python3 run_validator.py acceptance --quick

# 只运行 canonical 事故并打印关键结果
python3 run_validator.py demo

# 运行七类有界状态的溢出压力
python3 run_validator.py pressure

# 运行配对吞吐/P99 基准
python3 run_validator.py benchmark --seed 80337 --requests 4800
```

最近一次 `./run_checks.sh` 的确定性结果：

- `27/27` 个 unittest 通过。
- 完整验收 `13/13` 个门禁通过，总体判定 `PASS`。
- Canonical 故障收敛时间 `1300 ms`，低于 `2000 ms` 上限。
- Canonical 安全不变量违规数 `0`；两次独立运行报告指纹均为 `33eb7371e321fc8d`。
- 三个代理最终快照版本均为 `13`，都路由到复用地址上的 `gen-checkout-80337-2`；
  三个重试队列均为空。
- 关键计费请求 `idem-charge-80337` 在旧实例执行一次后响应丢失；重试命中共享幂等台账，
  外部执行总数保持 `1`，没有第二次外部结果。
- Gamma 的陈旧 `GEN_OLD` 请求在后端代次闸门被拒绝，`executed=false`；刷新后重试到达
  `GEN_NEW` 并成功。
- 未受影响 billing 服务的 `18/18` 个 canonical 请求成功；基准中 billing 也是
  `1200/1200`、`600/600`、`600/600`。
- 三 seed 配对基准的吞吐比最差为 `1.000000`（门禁下限 `0.75`）；整体 P99 比最差为
  `1.000000`，checkout P99 比最差为 `1.083333`（门禁上限 `1.15`）。
- 压力测试让 endpoint slot/generation、驱逐记录、健康统计、重试队列、幂等记录和控制面
  journal 全部真实触顶，并抛出 `CapacityExceeded`。

性能数字来自确定性虚拟服务时间、后端队列记账和配对负载，用于回归协议开销与故障窗口；
它不替代真实 Envoy、网络和硬件压测。

## 题面事故与根因

Canonical 场景使用同一个地址槽 `10.20.0.10:8080`：

| 对象 | 代次/实例 | 说明 |
| --- | --- | --- |
| 旧 endpoint | `gen-checkout-80337-1` / `checkout-old-80337` | 连续 5 次不健康，触发驱逐 |
| 复用地址的新实例 | `gen-checkout-80337-2` / `checkout-new-80337` | 同一 socket 地址，全新注册代次和零失败统计 |
| 健康 checkout 端点 | `.11`–`.14` | 提供容量和轮询候选 |
| 未受影响服务 | `billing` / `10.30.0.10`–`.12` | 全程持续流量 |
| 三个代理 | `proxy-alpha`、`proxy-beta`、`proxy-gamma` | 快照传播时间不同 |
| 旧驱逐记录 | `ej-80337-checkout-gen1` | 绑定 `GEN_OLD`，地址复用时转为 `SUPERSEDED` |

题面中的危险交错被拆成两条实现平面：

- `envoy_outlier_ejection_validator/naive.py` 实现“只按地址寻址、统计/驱逐状态按地址
  复用、控制面 last-write-wins、代理无代次闸门、非幂等 POST 自动重试”的旧行为。
  它稳定复现 10 类违规，包括新实例被旧统计驱逐、重复执行、陈旧代理请求到达新实例、
  控制面震荡和重启后永久 eject。
- `envoy_outlier_ejection_validator/` 安全平面实现代次身份、版本 CAS、代次统计隔离、
  快照单调应用、后端 generation gate、有界重试队列、幂等台账、TTL/对账和 journal 重放。

## 安全协议时间线

所有时间均为场景内整数毫秒。

| 时间 | 事件 | 安全平面行为 |
| ---: | --- | --- |
| 0 | 注册 8 个当前 endpoint | 每个地址槽有当前 generation；代理获得版本 8 快照 |
| 100–210 | 12 个 checkout 正常请求 | 轮询到 5 个 checkout 实例，全部成功 |
| 120–1650 | 18 个 billing 请求 | 跨三个代理持续验证未受影响服务 |
| 420–500 | 旧代次 5 次不健康观测 | 统计只写入 `GEN_OLD` 的 `FailureStatistics` |
| 650 | 带幂等键的 charge 请求到旧实例 | 后端执行 1 次；响应丢失但效果已记录，重试入队 |
| 700 | Outlier 判定连续失败 | 只评估 `GEN_OLD` 统计，创建绑定 `GEN_OLD` 的驱逐记录 |
| 760/820 | Alpha/Beta 收到驱逐快照 | 本地选路排除旧 generation |
| 800 | Beta 的 GET 打到旧地址 | 连接超时且未执行外部效果，重试入队 |
| 850 | Beta 处理 charge 重试 | 命中共享幂等台账，返回原结果，不调用后端 |
| 950 | 同一地址被新实例复用 | 注册 `GEN_NEW`；旧记录 `RETIRED`；旧驱逐 `SUPERSEDED` |
| 960/1050 | Alpha/Beta 收到新快照 | 当前地址只解析到 `GEN_NEW`，新统计从零开始 |
| 980 | 旧代次第 6 条延迟健康结果 | 只更新旧 generation 历史，不修改 `GEN_NEW` 健康状态 |
| 1000 | 旧统计再次触发驱逐 | 因 `generation_id != current` 被拒绝：`STALE_EJECTION_GENERATION` |
| 1020/1120 | 分区备用控制面发送旧版本命令 | 乐观版本 CAS 拒绝：`STALE_STATE_VERSION` |
| 1050 | Beta 的 GET 重试到期 | 通过刷新后的地址槽到达 `GEN_NEW`，成功执行 1 次 |
| 1100 | Gamma 仍使用初始快照发请求 | 尝试携带 `GEN_OLD`，后端地址闸门拒绝且不执行 |
| 1250 | 主控制面重启 | 重放 10 条已接受 journal 命令；恢复幂等/健康历史 |
| 1300 | 全量推送最终快照 | Gamma 从版本 8 追平到恢复后的版本 10 |
| 1320 | Gamma 重试到期 | 刷新后到达 `GEN_NEW`，成功 |
| 1400/1800 | 两次对账 | TTL、generation mismatch 和半摘除指针修复；最终无 active ejection |
| 1800 | 收敛判定 | 距首次故障 `500` 为 `1300 ms`；所有队列清空、代理版本一致 |

## 核心不变量

1. **地址不是身份。** `EndpointKey(service, address)` 只是地址槽；每次复用分配新的
   `generation_id` 和递增 `generation_number`，并绑定唯一 `instance_id`。
2. **状态按代次隔离。** 健康观测、滚动失败统计、驱逐请求和重试目标都携带 generation；
   旧结果可以留在历史中有界保存，但不能修改当前 generation 的健康/路由状态。
3. **命令带代次和版本栅栏。** 驱逐必须匹配地址槽当前 generation；控制面命令可带
   `expected_version`，旧版本 CAS 失败不会覆盖新状态。
4. **快照单调应用。** 代理拒绝更旧的 `MeshSnapshot.version`；应用时复制记录，避免共享可变
   对象造成缓存被后台状态修改。
5. **摘除后无新请求。** 选路只接受 `ACTIVE + HEALTHY + ROUTABLE + 无 ejection` 的当前记录；
   陈旧代理即使仍选到旧快照，也会在后端 generation gate 被拒绝，且 `executed=false`。
6. **重试不产生第二个外部结果。** 安全方法和带 `Idempotency-Key` 的请求可重试；
   无键非幂等请求在已执行/结果不确定时禁止自动重试；共享有界幂等台账保证同一键只执行
   一次，跨地址复用也不重复执行。
7. **恢复是收敛状态而不是最后写入。** 驱逐有 TTL；地址复用会关闭旧驱逐；Reconciler
   清理过期、代次不匹配和半摘除指针；控制面重启重放 journal 后再次对账，不留下永久
   eject 或半摘除状态。
8. **所有关键内存族有硬上限。** `endpoint_slots`、`endpoint_generations`、
   `ejection_records`、`health_statistics`、`health_observations`、每个代理的
   `retry_queue`、`idempotency_records` 和控制面 `journal` 都同时限制条目数和近似字节数；
   超限默认 fail-closed 并计数。
9. **故障域隔离。** checkout 事故不影响 billing；基准单独统计 billing 成功和 P99。

## 模块结构

| 文件 | 职责 |
| --- | --- |
| `envoy_outlier_ejection_validator/models.py` | Endpoint/generation、健康观测、失败统计、驱逐、请求、重试、幂等和快照模型 |
| `envoy_outlier_ejection_validator/bounded.py` | 条目/字节双上限 `BoundedMap`、`BoundedQueue` 和 `MemoryLimits` |
| `envoy_outlier_ejection_validator/state.py` | 权威存储、地址注册表、健康统计隔离、驱逐注册表和幂等台账 |
| `envoy_outlier_ejection_validator/control.py` | 版本化命令、CAS、快照、TTL/代次对账和 journal 重放 |
| `envoy_outlier_ejection_validator/system.py` | 组装控制面、代理、后端舰队、指标和重启恢复 |
| `envoy_outlier_ejection_validator/proxy.py` | 快照应用、代次感知选路、重试策略和有界重试队列 |
| `envoy_outlier_ejection_validator/backend.py` | 后端实例、确定性故障计划和地址 generation gate |
| `envoy_outlier_ejection_validator/outlier.py` | 连续失败/失败率异常点策略 |
| `envoy_outlier_ejection_validator/scenario.py` | Canonical 事故时间线、审计和摘要 |
| `envoy_outlier_ejection_validator/naive.py` | 故意不安全的负面对照 |
| `envoy_outlier_ejection_validator/contracts.py` | 重试/幂等契约检查 |
| `envoy_outlier_ejection_validator/performance.py` | 固定 seed 的配对吞吐/P99 基准 |
| `envoy_outlier_ejection_validator/pressure.py` | 内存上限压力演练 |
| `envoy_outlier_ejection_validator/acceptance.py` | 13 项门禁、指纹和 JSON 报告 |
| `envoy_outlier_ejection_validator/cli.py` | `demo` / `acceptance` / `pressure` / `benchmark` |
| `tests/` | 27 个标准库 `unittest` 测试 |

## 验收产物

- `artifacts/envoy-outlier-acceptance.json`：完整门禁、canonical 摘要、负面对照、
  重试契约、压力结果、多 seed 基准和内存用量。
- `artifacts/envoy-outlier-trace.jsonl`：Canonical 时间线事件流。
- `artifacts/envoy-memory-pressure.json`：各内存族触顶结果。
- `artifacts/workspace.json`：任务工作区元数据。

## 接入真实 Envoy/控制面的映射

该参考模型中的闸门可映射到真实系统：

- `generation_id` → Envoy endpoint 元数据中的注册 incarnation / EDS version、
  控制面资源版本和后端实例唯一 ID；不要只以 IP:port 作为 endpoint 身份。
- `expected_version` / snapshot version → xDS `version_info`、ADS ACK 和
  控制面乐观并发版本。
- 旧健康结果/统计栅栏 → 健康检查和 outlier detection 按 endpoint instance
  （`LocalityLbEndpoints` 内的 endpoint 身份或自定义 metadata）归档，不复用地址键统计。
- 后端 generation gate → 本地 sidecar/网络代理在连接或请求校验当前 endpoint
  incarnation；地址复用后的旧路由请求必须在新业务进程执行前被拒绝。
- 幂等台账 → 业务 `Idempotency-Key`、可靠消息去重表或 mesh 重试过滤器；非幂等操作
  对未知结果默认不自动重试。
- TTL + Reconciler → Envoy outlier `base_ejection_time`/`max_ejection_time` 与控制面
  定期 reconcile；控制面重启后从持久 journal/快照恢复并扫描过期 ejection。
- `BoundedMap`/`BoundedQueue` → Envoy/控制面的 stats、outlier record、retry queue、
  health check cache 和 xDS resource cache 的容量与背压配置。

## 测试覆盖

- 有界 Map/Queue 的条目、字节、LRU 和拒绝计数。
- 地址复用代次切换、陈旧驱逐、陈旧健康结果和快照版本单调。
- 驱逐 TTL、复用取代、半摘除修复和控制面重启 journal 重放。
- 非幂等不确定请求不重试、执行前失败可重试、幂等键跨地址复用只执行一次。
- Canonical 全不变量、收敛时间、billing 隔离和朴素负面对照。
- 配对 SLO、CLI 产物和完整 quick acceptance。
