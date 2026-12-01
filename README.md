# delayed-delivery-wheel

进程内的延迟投递库（Go 1.27，仅标准库）。调用方以**编号 + 绝对截止时刻（毫秒）+
负载**调度消息，到 100ms 刻度边界后由单一分发协程依次调用处理函数；支持按编号
取消；消息先写带 CRC32 的预写日志（文件头 `DWAL` + 版本 1），进程崩溃后重启重放
恢复。核心是**三层各 64 槽的分层时间轮 + 溢出堆**：没有每消息定时器，也不每刻度
扫描全部消息；统计钩子可观察每个刻度实际检查的消息数。

设计取舍与崩溃分析见 [DESIGN.md](./DESIGN.md)（含“是否写 START 记录”的定案与
另一种做法出错的具体崩溃时刻）。

## 快速开始

```go
package main

import (
	"context"
	"fmt"

	wheel "delayed-delivery-wheel"
)

func main() {
	// 生产用 wheel.SystemClock{}（默认）；测试用 wheel.NewFakeClock(0) 手动推进。
	s, err := wheel.New(wheel.Config{
		DataDir: "/var/lib/delayed-wheel", // 存放 wal.log；也可用 WALPath 指定
		Clock:   wheel.SystemClock{},
		Handler: func(ctx context.Context, m *wheel.Message) error {
			fmt.Printf("deliver %s gen=%d delay=%dms duplicate=%v payload=%q\n",
				m.ID, m.Gen, m.Delay, m.Duplicate, m.Payload)
			return nil
		},
		// Sync: wheel.SyncAlways,       // 默认：每条记录 fsync 后调用才返回
		// CompactThresholdBytes: 64 << 20,
		// LargePayloadThreshold: 4096,
		// Stats: wheel.StatsFunc(func(r wheel.TickReport){ ... }),
		// Hooks: wheel.Hooks{ ... },
	})
	if err != nil {
		panic(err)
	}
	defer s.Close()

	// 截止时刻向上取整到 100ms 边界：deadline=101 -> 200 投递，delay=99。
	if _, err := s.Schedule("order-123", 1_700_000_000_101, []byte(`{"id":123}`)); err != nil {
		panic(err)
	}

	if err := s.Cancel("order-123"); err != nil { // 竞争有唯一结果
		// errors.Is(err, wheel.ErrAlreadyDelivered) 表示 START 已落盘，投递胜出
	}

	// 批量原子调度：任一编号冲突则整批拒绝、日志与内存均不留痕迹。
	_, err = s.BatchSchedule([]wheel.ScheduleRequest{
		{ID: "a", Deadline: 1_700_000_001_000, Payload: []byte("a")},
		{ID: "b", Deadline: 1_700_000_002_000, Payload: []byte("b")},
	})
	if err != nil {
		panic(err)
	}

	_ = s.Failures() // 处理函数错误/负载读回失败的查询列表
}
```

## 测试中的确定性时钟

```go
clock := wheel.NewFakeClock(0)
var got []string
s, _ := wheel.New(wheel.Config{
	DataDir: t.TempDir(),
	Clock:   clock,
	Handler: func(_ context.Context, m *wheel.Message) error { got = append(got, m.ID); return nil },
})
defer s.Close()

s.Schedule("x", 50, nil)        // -> 100 投递，delay=50
clock.Advance(100)              // 推进一个刻度
s.WaitIdle()                    // 等待驱动把该刻度与处理函数跑完，无需 sleep
```

## 关键语义

- 刻度固定 100ms，边界在时钟毫秒数为 100 整数倍处；截止时刻**向上取整**投递，
  不早于截止、不晚于一个刻度。当前时刻已过期的取整边界会顺延到下一边界，且不在
  调度协程内立即执行。
- 三层轮各 64 槽，按距当前刻度的刻度数划分：`<64` 第一层、`<4096` 第二层、
  `<262144` 第三层，更远进溢出堆，进入范围后逐级下放。
- 同一刻度内按 `(截止时刻升序, 调度序号升序)` 投递；处理函数在单一分发协程依次
  调用，慢处理只延后投递、不丢刻度。
- 投递语义至少一次：START 先于处理函数落盘，成功后写 COMPLETE；处理函数报错进
  失败列表不自动重试；重启时 START 无 COMPLETE 的消息恢复并标记 `Duplicate=true`。
- 编号在旧实例完成/取消/失败后可复用；每次调度带递增**世代号**，旧世代的终结记录
  不会抹掉新调度。
- WAL 帧带长度与 CRC32；半条/坏 CRC 尾丢弃并截断；更高版本号拒绝读取。
- 负载 >4KB 时内存只保留 WAL 位置，投递时读回；压缩用临时文件 + 改名原子替换并
  同步更新位置；改名前后崩溃重启得到同一批待投递消息。
- 统计与指标只含编号、世代号、延迟和计数，不含负载内容。

## 运行检查

```bash
gofmt -l .
go vet ./...
go build ./...
go test ./... -count=1
go test -race ./... -count=1
```

测试覆盖题目全部验收场景，包括：四消息一次跳变到 30000000 与逐刻度推进的等价性
（顺序 `50、6400、409601、26214400`，延迟 `50、0、99、0`）、栅栏两种取消次序、
WAL 格式与崩溃恢复、世代复用序列、批量原子性、压缩崩溃窗口、时钟回拨，以及
**一百万条互不相同截止时刻**下的统计钩子断言（空刻度检查数为 0、L2 下放刻度
检查数等于槽内消息数）。
