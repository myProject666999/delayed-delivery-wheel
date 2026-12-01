# delayed-delivery-wheel 设计说明

进程内延迟投递库：调用方给出**编号、绝对截止时刻（毫秒）、负载**，库在到点后由
单一分发协程依次调用注册的处理函数；支持按编号取消；消息先写预写日志（WAL），
进程任意时刻崩溃后可重启恢复。Go 1.27，仅依赖标准库。

- 模块：`delayed-delivery-wheel`，包名 `wheel`（仓库根目录）。
- 刻度固定 **100ms**，边界为时钟毫秒数是 100 整数倍的位置。
- 时间来自注入的 `Clock`；测试用 `FakeClock` 手动推进，库内部不使用 sleep 驱动计时。
- 核心结构为**三层各 64 槽的分层时间轮 + 溢出堆**，没有每消息定时器，也不每刻度
  扫描全部消息。

## 1. 时间与取整语义

记刻度下标 `t`，边界时刻为 `t*100`。截止时刻 `D` 向上取整：

```
d = ceil(D / 100) = D/100 + (D%100 != 0)
```

投递边界为 `d*100`，因此**不早于截止时刻，且相对取整边界最多晚一个刻度**。
题目给出的全部边界用例（`wheel_test` 中的 `TestRounding_*` 与验收测试）：

| 当前时刻 | 截止时刻 | 投递时刻 | 延迟 = 投递−截止 |
|---|---|---|---|
| 0 | 1 / 100 | 100 | 99 / 0 |
| 0 | 101 | 200 | 99 |
| 0 | 6400 | 6400 | 0 |
| 0 | 6401 | 6500 | 99 |
| 0 | 409600 | 409600 | 0 |
| 0 | 409601 | 409700 | 99 |
| 0 | 26214400 | 26214400 | 0 |
| 250 | 260 / 250 | 300 | 40 / 50 |
| 250 | 200（已过期） | 300 | 100 |

调度时还有两条“不能落在过去”的修正（`BatchSchedule.effectiveTick` 逻辑）：

1. 若取整边界 `d*100` 已严格早于当前时钟 `now`（等价于 `d < ceil(now/100)`），
   则目标刻度改为 `floor(now/100)+1`，即下一个边界。所以 `now=250` 时截止 200
   的消息也在 300 投递，且**绝不在调度调用所在协程里立即执行**。
2. 若 `d <= 时间轮已服务到的前沿 `curTick``（驱动可能已扫过该刻度，或时钟回拨后
   新调度），则改为 `curTick+1`。

时钟回拨时，时间轮前沿 `curTick` 不后退：`pumpTo` 发现 `cur >= target` 直接返回，
已投递消息不会因时钟再次越过旧位置而重复投递；新消息按第 2 条修正排到前沿之后。
`TestClockRewind_NoRedelivery` 验证了这一点。

延迟指标统一定义为**逻辑投递边界减去截止时刻**（`Message.Delay = t*100 - Deadline`），
而不是处理函数被调用瞬间读到的时钟值。这样一次跳变与逐刻度推进两条路径的延迟、
顺序、次数完全一致；两条路径唯一允许的差异是处理函数内观察到的时钟时刻
（验收测试 `TestAcceptance_JumpAndStepEquivalence` 同时断言了这一点：跳变路径四次
调用时假时钟都停在 30000000，逐刻度路径四次调用分别发生在 100/6400/409700/26214400）。

## 2. 三层时间轮与溢出区

三层各 64 槽，按消息目标刻度距**当前轮前沿**的刻度数划分（`timingWheel.place`）：

| 层 | 距离 dist = d − cur | 槽下标 | 一个槽覆盖 |
|---|---|---|---|
| 第一层 L1 | `dist < 64` | `d % 64` | 1 个刻度（100ms） |
| 第二层 L2 | `64 <= dist < 4096` | `(d/64) % 64` | 64 个刻度（6.4s） |
| 第三层 L3 | `4096 <= dist < 262144` | `(d/4096) % 64` | 4096 个刻度（409.6s） |
| 溢出区 | `dist >= 262144` | 最小堆，键 `(d, Seq)` | 无限远 |

刻度 `t` 的服务流程（`timingWheel.collectTick`，全部在 `Scheduler.mu` 下）：

1. **溢出下放**：堆顶满足 `d <= t + 262143` 的消息全部弹出，按 `cur=t` 重新分层
   （每条约 O(log 溢出量)，只触碰真正进入范围的消息，空刻度只做一次堆顶窥视）。
2. **L3 级联**：`t % 4096 == 0` 时取 `l3[(t/4096)%64]` 整槽，逐条 `place(m, t)`
   重新落层。目标恰为 `t` 的消息 dist=0，直接进入本刻度的 L1 触发槽。
3. **L2 级联**：`t % 64 == 0` 时取 `l2[(t/64)%64]` 整槽下放。级联顺序自上而下
   （先 L3→L2/L1，再 L2→L1），保证边界刻度当天到期的消息能在**同一个刻度**里
   一路下放到触发槽并被投递。
4. **L1 触发**：取 `l1[t%64]`，盖戳 `DeliveryAt/Delay`，按
   `(Deadline 升序, Seq 升序)` 排序后交分发协程依次调用。

关键不变量：任一时刻每个 L1 槽在其触发刻度持有的消息目标刻度都等于 `t`；上层槽
在旋转边界被整槽清空并重分，因此不存在跨周期残留。消息在层间移动时会更新
`Message.loc`，取消时按所在槽做 O(槽大小) 的摘除；溢出消息用 `container/heap`
的索引做 `heap.Remove`。

复杂度：

- 调度：O(1) 均摊（追加切片 + WAL 追加），百万级调度实测见第 9 节。
- 每个刻度：O(空槽判定) + O(本刻度实际扫描/移动的消息数)。一条消息在每层下放时
  至多被扫描一次，全程 O(总消息数) 的搬移总量；**没有任何刻度扫描全部消息**，
  也没有每条消息一个定时器。
- 统计钩子 `StatsListener.OnTick(TickReport)` 每个被服务的刻度（含空刻度）回调一次，
  其中 `Checked` 是该刻度所有槽扫描实际检查的消息记录数，另有 `L1Fired /
  L2Demoted / L3Demoted / OverflowAdmitted` 分项。百万规模测试
  `TestMillionMessages_StatsHook` 断言：1..20 的空刻度 `Checked==0`；刻度 128
  下放的 L2 槽恰有 5000 条，该刻度 `Checked == 槽内消息数 == 5000`。

## 3. 并发模型与投递顺序

- 一个 `Scheduler` 启动**唯一的驱动/分发协程** `loop`：它负责推进刻度、级联、
  取批次，并在同一协程内依次调用处理函数。处理函数慢只会让后续刻度/消息延后，
  不会丢刻度（`pumpTo` 按 `cur+1..target` 逐刻度服务；一个刻度的批次全部投递完
  才推进前沿并广播 `WaitIdle`）。
- 调用方协程（`Schedule/BatchSchedule/Cancel/Compact`）通过 `s.mu` 与驱动协程
  同步；WAL 另有自己的互斥锁。**处理函数执行期间不持有 `s.mu`**，所以慢处理函数
  不会阻塞取消请求的状态判定（取消与开始的线性化仍由同一把锁 + WAL 追加顺序
  保证，见第 4 节）。
- 驱动等待时钟变化的方式对 `FakeClock` 是频道广播：`FakeClock.Advance/Set`
  关闭当前 wake 频道并换新；`loop` 在每次迭代**先取 wake 频道再读时钟**，
  消除“推进发生在读时钟与取频道之间”的丢唤醒窗口。对普通 `Clock`
  （`SystemClock`）退回 100ms 真实 ticker。测试全程不 sleep 等待库内部时序，
  只用 `WaitIdle()`（基于 `sync.Cond`，等待前沿到达时钟目标刻度且该刻度投递
  完成）和频道栅栏做确定性同步。
- 顺序：刻度按 `t` 递增；同一刻度批次排序键为 `(Deadline, Seq)`，`Seq` 是全局
  递增的调度序号（批量内按请求顺序连续分配）。一次跳一小时时，跨层消息按各自
  目标刻度自然归位到同一条全局顺序。随机化对照测试
  `TestProperty_RandomOrderMatchesOracle`（6 轮、每轮 200–600 条、截止时刻横跨
  三层与溢出区）把库的实际顺序/延迟与独立暴力预言机逐条比对。

## 4. 取消与投递竞争的唯一结果

每条消息实例的状态机严格为：

```
Pending ──► Started ──► Completed
   │
   └────────► Cancelled
```

（处理函数返回错误时实例停在 `Started`：START 已落盘、不写 COMPLETE，进入失败
列表；进程内不重试。）

竞争的唯一线性化点是 **`s.mu` 临界区内“状态检查 + START 记录追加 + 置 Started”
这一段**，CANCEL 同理在同一把锁内“状态检查 + CANCEL 追加 + 置 Cancelled +
摘轮 + 删索引”。于是两种次序必有唯一胜者：

- **取消先**：分发协程已把消息从 L1 槽取出（批次局部持有）但还在 `BeforeStart`
  栅栏处（钩子里阻塞，且不持锁）；`Cancel` 拿到锁，看到 `Pending`，追加
  CANCEL（按默认策略 fsync），置 `Cancelled` 并从索引删除。放行栅栏后，分发
  协程重新拿锁检查 `m.State != Pending`，直接跳过——不写 START、不调用处理函数。
  `Cancel` 返回 `nil`，处理函数调用次数为 0。
- **开始先**：分发协程在锁内追加并持久化 START、置 `Started` 后才释放锁、调用
  `AfterStart` 钩子与处理函数；此后 `Cancel` 看到非 `Pending`，返回
  `ErrAlreadyDelivered`（“已投递错误”），不写 CANCEL；处理函数恰好调用一次，
  成功后写 COMPLETE 并删除索引，编号可复用。

`TestCancel_FenceBothOrders` 用两个栅栏把两种次序都做成确定性测试：`BeforeStart`
栅栏卡在“取出之后、START 写入之前”；`AfterStart` 栅栏在 START 落盘、状态已
Started 之后、处理函数之前挂住分发协程，使 start-first 次序下的 Cancel 必定
观察到 Started。两个子用例分别断言 Cancel 结果与处理函数调用次数吻合
（0 次 / 恰好 1 次），并在 cancel-first 后验证编号可重新调度。
`TestCancel_StressUniqueResult` 再用 300 条消息 + 8 个并发取消协程 + 时钟扫掠，
断言每条编号最终恰好落入“取消成功且 0 次调用”或“投递胜出且恰好 1 次调用”之一，
在 `-race -count=2` 下稳定通过。

## 5. WAL 格式与恢复

文件 `wal.log`：

```
文件头:  "DWAL" (4 字节) | version = 1 (1 字节)
记录帧:  u32 LE bodyLen | u32 LE CRC32-IEEE(body) | body[bodyLen]
```

事件体（整数小端）：

- Schedule(1)：`u8 type | u16 idLen | id | u64 gen | u64 seq | i64 deadline |
  i64 tick | u32 payloadLen | payload`
- Cancel(2)/Start(3)/Complete(4)：`u8 type | u16 idLen | id | u64 gen`

读取规则（`OpenWAL`，均有测试）：

- 魔数不符 → `ErrCorruptLog`，拒绝打开。
- 版本号 **大于 1** → `ErrUnsupportedVersion` 拒绝读取（版本 0/其它非 1 同样按
  不支持处理；题目要求的“更高版本拒绝”由 `TestWAL_HigherVersionRejected` 覆盖）。
- 帧前缀不足 8 字节、body 不足声明长度（**半条记录**）、或 CRC32 不匹配：
  重放停在最后一个完整有效帧；打开时把残缺尾 `Truncate` 掉，使后续追加重新形成
  完整链。`TestWAL_HalfRecordDiscardedAndChainRestored` 验证半条丢弃、截断、
  追加后再次重放能看到新旧两条记录；`TestWAL_CRCFailureStopsReplay` 验证 CRC
  坏帧及其后内容被当作尾丢弃。

重放构造每个 `(id, gen)` 实例并按事件推进状态；结束后：

- `Completed`/`Cancelled` 实例不恢复；
- `Pending`（只有 SCHED）恢复入轮；
- `Started`（有 START 无 COMPLETE/CANCEL）恢复为待投递并置
  `Message.Duplicate = true`，投递时调用方能看到重复标记
  （`TestRecovery_DuplicateMarkerFromStartOnly` 用手工构造的 SCHED+START 日志
  验证标记；`TestRecovery_CrashMidDeliveryMarksDuplicate` 用“原调度器卡在处理
  函数中 + 新调度器同目录重放”的方式做了端到端崩溃模拟）。
- 恢复的消息按其记录中的 `tick`（调度时已算好的有效刻度）用 `cur=0` 重新分层，
  启动扫掠按 `(tick, deadline, seq)` 顺序投递；时钟重启时已在未来的消息照常等待，
  时钟已超前则启动泵一次性追赶到目标刻度。
  `TestRecovery_ExpiredOrderOnRestart` 在重启时钟直接设为 10000 的情况下验证
  过期批次按截止/调度顺序投递。

### 世代号与编号复用

每个编号维护**每 ID 递增的世代号** `genByID`：首次调度 gen=1，旧实例
Completed/Cancelled/Failed 后索引删除，再次调度 gen+1。WAL 的 START/COMPLETE/
CANCEL 都携带 gen；重放按 `(id, gen)` 定位实例，因此旧世代的 COMPLETE 不会抹掉
新世代的同编号调度。题目指定的日志序列
`调度 x(gen1) → 完成 x(gen1) → 再调度 x(gen2)` 后崩溃，由
`TestRecovery_GenerationReuse` 完整复现并断言重启后 gen2 仍待投递、推进后恰好
投递一次且 `Gen==2`、负载为第二次的内容。

## 6. “是否写开始记录”的取舍（已定案：写）

**决定：分发协程在调用处理函数之前，先把 START 记录追加并按所选同步策略落盘；
处理函数成功返回后再写 COMPLETE。** 每条消息因此多一次日志追加（默认
`SyncAlways` 下多一次 fsync）。

理由：

1. 它给“投递是否已经开始”一个**持久化、可重放的分界**。没有 START 时，日志里
   只有 SCHED 与 COMPLETE；重启无法区分一条 SCHED-only 消息是“从未被取出”还是
   “取出后正在投递/已执行完副作用但 COMPLETE 未及落盘”。
2. 题目要求的**重复投递标记**（START 无 COMPLETE → `Duplicate=true`）只有在写
   START 的前提下才能实现；调用方的处理函数可据此做幂等（例如用 `(id,gen)`
   去重），这是至少一次语义下把重复限制在业务可处理范围内的关键信号。
3. 它为第 4 节的取消竞争提供了可持久化的线性化点：START 追加成功即“投递胜出”，
   此后取消只能得到 `ErrAlreadyDelivered`；该结论在崩溃重启后依然成立（START 无
   COMPLETE 的实例会以 Duplicate 身份再次投递，这是至少一次的固有行为）。
4. 代价可控：START 是定长小记录；百万规模测试使用 `SyncWrite` 策略，100 万条
   调度 + 轮结构断言在 race 检测器下约 10 秒完成（见第 9 节）。

**另一种做法（不写 START，只写 SCHED/COMPLETE/CANCEL）在哪个具体崩溃时刻出错：**

考虑时间线：

1. `Schedule("x", ...)` 的 SCHED 记录已落盘；
2. 到点，分发协程从 L1 槽取出 x 并**调用处理函数，处理函数完成了真实业务副作用**
   （例如发送预约提醒、关闭订单、扣款）；
3. 处理函数返回 `nil`；
4. 进程在**随后写 COMPLETE 记录的过程中、或 COMPLETE 的 Write/Sync 完成之前**
   崩溃（`kill -9`、掉电、panic 导致进程消失；若 COMPLETE 帧只写了一半，重放还会
   把半条记录丢弃）。

此时不写 START 的日志里 x 只有 SCHED。重启重放把 x 当作“从未投递”的普通待投递
消息再次交给处理函数，而且**没有任何 Duplicate 标记**——第二次副作用在调用方
看来与首次投递无法区分；若处理函数不是幂等的，就会出现重复提醒/重复关单/重复
扣款，库也无法告知调用方这是重试。写了 START 之后，同一崩溃窗口留下
“START 有、COMPLETE 无”，重启恢复时 `Duplicate=true`，处理函数/幂等层可以识别
并抑制或对账重复。需要诚实说明：START **不把语义变成恰好一次**——处理函数成功
后、COMPLETE 落盘前崩溃，写 START 仍会重投；START 买到的是**可识别的重复标记**
和确定的竞争分界，而不是分布式事务意义上的精确一次。

## 7. 批量调度的原子性

`BatchSchedule` 先在 `s.mu` 下**校验整批**（ID 非空、截止时刻非负、批内无重复
ID、每个 ID 当前不在活动索引中），全部通过后才逐条追加 WAL；全部记录落盘后才
把消息装入 `messages` 索引和时间轮。因此：

- 第二批中某条与待投递消息编号重复 → 整批返回 `ErrDuplicateID`，**任何一条都
  不写日志、任何一条都不进轮**（`TestBatch_AllOrNothing` 还直接扫描 WAL 字节，
  断言被拒批次的 ID 字符串不存在，并断言 `Cancel` 这些 ID 返回 `ErrNotFound`、
  轮内总数仍为 1）。
- 若追加途中发生 I/O 错误，把 WAL 截断回批次起始偏移（批内追加全程持有 `s.mu`，
  没有其它记录穿插），且内存安装发生在全部追加成功之后，同样不留痕迹。
- 成功批次按请求顺序分配连续 `Seq`，同刻度内按 `(Deadline, Seq)` 排序投递。

## 8. 同步策略、大负载与日志压缩

### 同步策略（`Config.Sync`）

- `SyncAlways`（默认）：每帧 `WriteAt` 后立即 `Sync`（fsync）。`Schedule/
  BatchSchedule/Cancel` 返回前记录已落盘，满足“调度调用返回之前日志必须已按所选
  同步策略落盘”；调度在落盘前崩溃则重启后该消息不存在，调用方不会收到成功。
- `SyncWrite`：每帧一次 `WriteAt` 但不 fsync。记录进入内核页缓存，对进程崩溃
  和后续打开可见（测试的“崩溃重启”都是同机文件重开），适合吞吐/规模测试；
  不保证掉电不丢。百万规模测试与部分内部测试使用该策略以控制耗时。

### 大负载（> 4096 字节，阈值可配）

- 调度时 SCHED 帧仍包含完整负载（WAL 既是日志也是负载存储）；内存中的 `Message`
  不持有负载字节，只保留 `PayloadRef{Offset, Length}`（日志中的绝对位置）。
- 投递时在锁内通过 `WAL.ReadPayload` 按位置读回并赋给 `Message.Payload`，再调用
  处理函数。读回失败（短读/IO 错误/位置非法）视为**内部错误**：计入
  `Metrics.InternalErrors`、触发 `Hooks.OnInternalError`，并把该消息写入失败列表
  （`Failure` 含编号/世代/截止/延迟/错误文本，**不含负载**），分发协程继续处理
  后续消息——不丢消息、不退出。`TestLargePayload_ReadFailureEntersFailures`
  注入越界引用验证该路径及后续消息照常投递。

### 压缩（`Compact` / 自动阈值）

日志超过 `CompactThresholdBytes`（默认 64MiB，负数关闭自动压缩；也可显式
`Compact()`）时：

1. 把活动索引中的全部待投递实例（按 `Seq` 排序）写成新文件
   `wal.log.compact.tmp`：先写 `DWAL\x01` 头，再为每条写 SCHED 帧；大负载从旧
   文件按引用读回写入新帧，并把该消息的 `PayloadRef` 更新为**新文件中的偏移**。
2. `fsync` 临时文件、关闭、fsync 父目录；
3. `os.Rename(tmp, wal.log)` 原子替换，再 fsync 目录；
4. 关闭旧句柄并以 `wal.log` 重新打开，更新 WAL 大小；所有大负载引用已指向新位置。

崩溃窗口论证（`TestCompaction_*` 覆盖）：

- **改名前崩溃**： canonical `wal.log` 仍是完整旧日志，重放得到同一批待投递消息；
  残留的 `wal.log.compact.tmp` 在下次 `OpenWAL` 时被删除，绝不作为最新状态读入
  （恢复只打开固定路径 `wal.log`）。`TestCompaction_CrashBeforeRename...` 手工
  放置残缺 temp 验证。
- **改名后崩溃**：`wal.log` 已是压缩后的新文件（头 + 待投递 SCHED），重放得到
  同一批消息；旧 inode 被改名替换，不存在“旧文件被当成最新状态”的路径。
  `TestCompaction_CrashAfterRename...` 验证压缩+关闭+重开后大小负载仍正确读回；
  `TestCompaction_RewritesPendingAndUpdatesPayloadPositions` 验证压缩后在活调度器
  内投递（引用更新）与再次重启（新文件偏移）两条路径的负载内容都正确。

## 9. 关闭、失败列表与可观测性

- `Close`：置 closed、关闭 `stopCh`、取消传给处理函数的 `context`，然后等待驱动
  协程退出（`Done()` 关闭）。驱动在刻度之间检查停止信号；**正在执行的处理函数会
  等其返回**（`TestClose_WaitsForRunningHandler` 用阻塞处理函数 + 100ms 负向断言
  + 放行后返回验证）。不会触发未到刻度的消息（`TestClose_DoesNotFire...`），
  WAL 中待投递记录原样保留，重开后 `PendingIDs` 仍含该消息；退出后无库协程残留
  （`Done` 关闭即可观察）。重复 `Close` 安全。
- 处理函数返回错误（或 panic，被 recover 转成错误）→ `Failures()` 列表，字段只有
  `ID/Gen/Seq/Deadline/DeliveryAt/Delay/Duplicate/Err/AtMillis`，进程内不自动重试；
  分发协程继续。重启时该实例因有 START 无 COMPLETE 会以 Duplicate 重新投递
  （至少一次）。
- 指标/钩子/失败记录/`TickReport` 只含编号、世代号、序号、延迟与计数，**不含负载
  内容**；负载只存在于 WAL 数据帧和投递时的 `Message.Payload` 中。
- 统计钩子：`Config.Stats`（`StatsListener`）每刻度一个 `TickReport`；
  `Config.Hooks` 提供 `BeforeStart/AfterStart/OnComplete/OnFailure/OnCancel/
  OnInternalError` 栅栏与观察点。`Metrics()` 提供累计计数快照，
  `WheelSnapshot()` 提供三层槽占用与当前刻度，`PendingIDs()` 提供待投递编号。

## 10. 验证

```bash
gofmt -l .          # 无输出
go vet ./...
go build ./...
go test ./... -count=1
go test -race ./... -count=1
go test -race -count=2 ./...   # 重复运行查抖动
```

测试全部使用注入的 `FakeClock` 与 `t.TempDir()` 下的真实 WAL 文件，无网络、无
sleep 驱动。覆盖的验收点（测试文件）：

- `acceptance_test.go`：题目四条消息跳变到 30000000 的顺序/次数/延迟
  `[50,0,99,0]`、跳后再走 10 刻度无投递；逐刻度跑到 30000000 与跳变结果逐字段
  一致、调用时刻分别落在边界；全部边界取整表（含 409600/409601/26214400 与
  t=250 过期用例）；空刻度统计为 0。
- `cancel_race_test.go`：栅栏两种次序 + 调用次数吻合；300 条并发取消压力唯一结果；
  未知编号/关闭后错误契约。
- `recovery_test.go`：世代复用指定日志序列；重启过期顺序；崩溃中途标记 Duplicate
  的端到端模拟；多轮重启 50 条不重不漏。
- `wal_internal_test.go`：魔数/版本、高版本拒绝、坏魔数、半条丢弃+截断+链恢复、
  CRC 坏帧停止、手工 START-only 重复标记、大负载读回失败不退出。
- `batch_test.go`：批量失败零痕迹（含 WAL 字节扫描）、批内重复、成功批量顺序。
- `compaction_test.go`：压缩后位置更新（活路径+重启）、改名前后崩溃窗口、
  目录只剩 `wal.log`、阈值自动压缩。
- `lifecycle_test.go`：Close 语义与等待慢处理函数、失败列表与不重试、panic 不杀
  协程、时钟回拨不重复投递。
- `scale_test.go`：**1,000,000 条互不相同截止时刻**（+ 分布构造）下空刻度
  `Checked==0`、L2 下放刻度 `Checked==槽内消息数`；另有 L2/L3 下放计数对照。
  race 下该测试约 10s（调度占主要时间），全套 race 约 17s（单次）。
- `property_test.go`：随机分布对暴力预言机的顺序/延迟对照。

设计上的已知边界：驱动按刻度逐格推进，若时钟一次跳变达到天文数字刻度（远超题目
的 300000 格），追赶成本与刻度数线性；题目与真实使用的跳变（一小时 = 36000 格、
验收 300000 格）下每格 O(1)/O(实扫消息)，无问题。WAL 追加为单文件、单调度器
假设（同一目录同时开两个 Scheduler 不受支持；测试中的双开是刻意的崩溃模拟）。
