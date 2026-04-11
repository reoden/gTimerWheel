package gtimerwheel

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// ============================================================================
// 模拟真实游戏服务器场景：N个玩家各自持有一个Timer，每人挂若干长时定时器
// ============================================================================

// measureIdleOverhead 测量一批Timer实例空闲时的CPU和内存开销
func measureIdleOverhead(b *testing.B, playerCount int, timersPerPlayer int, tick time.Duration, useTicker bool) {
	b.Helper()

	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	opts := []Option{WithClock(func() int64 { return time.Now().UnixMilli() })}
	if useTicker {
		opts = append(opts, WithTickerMode())
	}

	timers := make([]*TimerWheel, playerCount)
	for i := range timers {
		timers[i] = NewTimerWheel(tick, 60, opts...)
		timers[i].Start()
		for j := 0; j < timersPerPlayer; j++ {
			timers[i].AfterFunc(durations[j%len(durations)], func() {})
		}
	}

	runtime.GC()
	b.ResetTimer()

	// 让所有Timer空转 b.N 个tick周期，测量开销
	time.Sleep(time.Duration(b.N) * tick)

	b.StopTimer()
	for _, t := range timers {
		t.Stop()
	}
}

// --- 100 玩家 ---

func BenchmarkIdle_100Players_Ticker_1s(b *testing.B) {
	measureIdleOverhead(b, 100, 5, time.Second, true)
}

func BenchmarkIdle_100Players_DelayQueue_1s(b *testing.B) {
	measureIdleOverhead(b, 100, 5, time.Second, false)
}

// --- 1000 玩家 ---

func BenchmarkIdle_1000Players_Ticker_1s(b *testing.B) {
	measureIdleOverhead(b, 1000, 5, time.Second, true)
}

func BenchmarkIdle_1000Players_DelayQueue_1s(b *testing.B) {
	measureIdleOverhead(b, 1000, 5, time.Second, false)
}

// --- 5000 玩家 ---

func BenchmarkIdle_5000Players_Ticker_1s(b *testing.B) {
	measureIdleOverhead(b, 5000, 5, time.Second, true)
}

func BenchmarkIdle_5000Players_DelayQueue_1s(b *testing.B) {
	measureIdleOverhead(b, 5000, 5, time.Second, false)
}

// ============================================================================
// 精确测量：固定观察窗口内的协程调度次数、CPU时间、内存分配
// ============================================================================

func TestQuantify_ServerScale(t *testing.T) {
	playerCounts := []int{100, 1000, 5000}
	timersPerPlayer := 5
	tick := time.Second
	observe := 10 * time.Second

	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	for _, pc := range playerCounts {
		t.Run(fmt.Sprintf("%d_players", pc), func(t *testing.T) {
			// --- Ticker mode ---
			var tkSchedules atomic.Int64
			tkTimers := make([]*TimerWheel, pc)
			for i := range tkTimers {
				tkTimers[i] = NewTimerWheel(tick, 60, WithTickerMode(), WithClock(func() int64 {
					tkSchedules.Add(1)
					return time.Now().UnixMilli()
				}))
				tkTimers[i].Start()
				for j := 0; j < timersPerPlayer; j++ {
					tkTimers[i].AfterFunc(durations[j%len(durations)], func() {})
				}
			}

			var tkMemBefore, tkMemAfter runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&tkMemBefore)
			tkSchedules.Store(0)

			time.Sleep(observe)

			runtime.ReadMemStats(&tkMemAfter)
			tkWakes := tkSchedules.Load()

			for _, tm := range tkTimers {
				tm.Stop()
			}

			// --- DelayQueue mode ---
			var dqSchedules atomic.Int64
			dqTimers := make([]*TimerWheel, pc)
			for i := range dqTimers {
				dqTimers[i] = NewTimerWheel(tick, 60, WithClock(func() int64 {
					dqSchedules.Add(1)
					return time.Now().UnixMilli()
				}))
				dqTimers[i].Start()
				for j := 0; j < timersPerPlayer; j++ {
					dqTimers[i].AfterFunc(durations[j%len(durations)], func() {})
				}
			}

			runtime.GC()
			var dqMemBefore, dqMemAfter runtime.MemStats
			runtime.ReadMemStats(&dqMemBefore)
			dqSchedules.Store(0)

			time.Sleep(observe)

			runtime.ReadMemStats(&dqMemAfter)
			dqWakes := dqSchedules.Load()

			for _, tm := range dqTimers {
				tm.Stop()
			}

			// --- 输出对比 ---
			tkMallocs := tkMemAfter.Mallocs - tkMemBefore.Mallocs
			dqMallocs := dqMemAfter.Mallocs - dqMemBefore.Mallocs
			tkAllocBytes := tkMemAfter.TotalAlloc - tkMemBefore.TotalAlloc
			dqAllocBytes := dqMemAfter.TotalAlloc - dqMemBefore.TotalAlloc

			t.Logf("")
			t.Logf("========== %d 玩家 × %d 定时器/人, tick=%v, 观察 %v ==========", pc, timersPerPlayer, tick, observe)
			t.Logf("")
			t.Logf("                    Ticker          DelayQueue      节省")
			t.Logf("  ─────────────────────────────────────────────────────────")
			t.Logf("  clock()调用次数    %-15d %-15d %.1f%%",
				tkWakes, dqWakes, (1-float64(dqWakes)/float64(tkWakes))*100)
			t.Logf("  内存分配次数       %-15d %-15d %.1f%%",
				tkMallocs, dqMallocs, savePct(tkMallocs, dqMallocs))
			t.Logf("  内存分配量         %-15s %-15s %.1f%%",
				formatBytes(tkAllocBytes), formatBytes(dqAllocBytes), savePct(tkAllocBytes, dqAllocBytes))
			t.Logf("  协程数             %-15d %-15d 相同", pc, pc)
			t.Logf("")

			expectedTickerWakes := int64(pc) * int64(observe/tick)
			t.Logf("  Ticker理论唤醒次数:  %d/人/秒 × %d人 × %ds = %d",
				int64(time.Second/tick), pc, int64(observe/time.Second), expectedTickerWakes)
			t.Logf("  DelayQueue实际唤醒:  %d (仅maxWait重检, 无到期任务)", dqWakes)

			if dqWakes > 0 {
				t.Logf("  唤醒次数降低:        %.0f×", float64(tkWakes)/float64(dqWakes))
			}
		})
	}
}

// ============================================================================
// 场景A: 共享Timer — 时间轮 vs 标准库 time.AfterFunc
// 真实游戏服务器共享一个/少量Timer实例，所有玩家的定时任务挂在上面
// 测量: Goroutine数、堆内存、分配次数、单任务开销
// ============================================================================

func TestQuantify_VsStdlib_SharedTimer(t *testing.T) {
	taskCounts := []int{500, 5000, 25000, 100000}
	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	for _, n := range taskCounts {
		t.Run(fmt.Sprintf("%d_tasks", n), func(t *testing.T) {
			// ---- 标准库 time.AfterFunc ----
			runtime.GC()
			time.Sleep(50 * time.Millisecond) // 等GC完成
			var stdMemBefore runtime.MemStats
			runtime.ReadMemStats(&stdMemBefore)
			stdGoroutinesBefore := runtime.NumGoroutine()

			stdTimers := make([]*time.Timer, 0, n)
			for i := 0; i < n; i++ {
				tm := time.AfterFunc(durations[i%len(durations)], func() {})
				stdTimers = append(stdTimers, tm)
			}

			var stdMemAfter runtime.MemStats
			runtime.ReadMemStats(&stdMemAfter)
			stdGoroutinesAfter := runtime.NumGoroutine()

			for _, tm := range stdTimers {
				tm.Stop()
			}
			stdTimers = nil

			// ---- 时间轮 (共享1个Timer) ----
			runtime.GC()
			time.Sleep(50 * time.Millisecond)
			var twMemBefore runtime.MemStats
			runtime.ReadMemStats(&twMemBefore)
			twGoroutinesBefore := runtime.NumGoroutine()

			tw := NewTimerWheel(time.Second, 60)
			tw.Start()
			twTasks := make([]*TimerTask, 0, n)
			for i := 0; i < n; i++ {
				task := tw.AfterFunc(durations[i%len(durations)], func() {})
				twTasks = append(twTasks, task)
			}

			var twMemAfter runtime.MemStats
			runtime.ReadMemStats(&twMemAfter)
			twGoroutinesAfter := runtime.NumGoroutine()

			for _, task := range twTasks {
				task.Cancel()
			}
			tw.Stop()

			// ---- 计算 ----
			stdMallocs := stdMemAfter.Mallocs - stdMemBefore.Mallocs
			twMallocs := twMemAfter.Mallocs - twMemBefore.Mallocs
			stdAlloc := stdMemAfter.TotalAlloc - stdMemBefore.TotalAlloc
			twAlloc := twMemAfter.TotalAlloc - twMemBefore.TotalAlloc
			stdHeap := stdMemAfter.HeapInuse - stdMemBefore.HeapInuse
			twHeap := twMemAfter.HeapInuse - twMemBefore.HeapInuse
			stdGoroutines := stdGoroutinesAfter - stdGoroutinesBefore
			twGoroutines := twGoroutinesAfter - twGoroutinesBefore

			stdPerTask := float64(stdAlloc) / float64(n)
			twPerTask := float64(twAlloc) / float64(n)

			t.Logf("")
			t.Logf("========== 共享Timer, %d 个定时任务 ==========", n)
			t.Logf("")
			t.Logf("                        time.AfterFunc      TimingWheel         节省")
			t.Logf("  ───────────────────────────────────────────────────────────────────")
			t.Logf("  Goroutine增量          %-19d %-19d %.0f%%",
				stdGoroutines, twGoroutines, savePct(uint64(max(stdGoroutines, 1)), uint64(max(twGoroutines, 1))))
			t.Logf("  分配次数(Mallocs)       %-19d %-19d %.1f%%",
				stdMallocs, twMallocs, savePct(stdMallocs, twMallocs))
			t.Logf("  累计分配(TotalAlloc)    %-19s %-19s %.1f%%",
				formatBytes(stdAlloc), formatBytes(twAlloc), savePct(stdAlloc, twAlloc))
			t.Logf("  堆占用(HeapInuse)       %-19s %-19s %.1f%%",
				formatBytes(stdHeap), formatBytes(twHeap), savePct(stdHeap, twHeap))
			t.Logf("  单任务分配开销          %-19s %-19s %.1f%%",
				fmt.Sprintf("%.0f B/task", stdPerTask), fmt.Sprintf("%.0f B/task", twPerTask),
				(1-twPerTask/stdPerTask)*100)
			t.Logf("")
		})
	}
}

// ============================================================================
// 场景B: 高频创建/销毁 — 模拟玩家不断登录登出, sync.Pool效果测量
// ============================================================================

func TestQuantify_VsStdlib_ChurnCycles(t *testing.T) {
	const cycles = 5000
	const timersPerCycle = 5
	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	// ---- 标准库 ----
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	var stdMemBefore runtime.MemStats
	runtime.ReadMemStats(&stdMemBefore)

	for c := 0; c < cycles; c++ {
		timers := make([]*time.Timer, timersPerCycle)
		for j := 0; j < timersPerCycle; j++ {
			timers[j] = time.AfterFunc(durations[j], func() {})
		}
		for _, tm := range timers {
			tm.Stop()
		}
	}

	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	var stdMemAfter runtime.MemStats
	runtime.ReadMemStats(&stdMemAfter)

	// ---- 时间轮 ----
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	var twMemBefore runtime.MemStats
	runtime.ReadMemStats(&twMemBefore)

	tw := NewTimerWheel(time.Second, 60)
	tw.Start()

	for c := 0; c < cycles; c++ {
		tasks := make([]*TimerTask, timersPerCycle)
		for j := 0; j < timersPerCycle; j++ {
			tasks[j] = tw.AfterFunc(durations[j], func() {})
		}
		for _, task := range tasks {
			task.Cancel()
		}
	}

	tw.Stop()
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	var twMemAfter runtime.MemStats
	runtime.ReadMemStats(&twMemAfter)

	totalOps := cycles * timersPerCycle
	stdMallocs := stdMemAfter.Mallocs - stdMemBefore.Mallocs
	twMallocs := twMemAfter.Mallocs - twMemBefore.Mallocs
	stdAlloc := stdMemAfter.TotalAlloc - stdMemBefore.TotalAlloc
	twAlloc := twMemAfter.TotalAlloc - twMemBefore.TotalAlloc

	t.Logf("")
	t.Logf("========== 高频创建/销毁: %d轮 × %d任务 = %d次操作 ==========", cycles, timersPerCycle, totalOps)
	t.Logf("")
	t.Logf("                        time.AfterFunc      TimingWheel(Pool)   节省")
	t.Logf("  ───────────────────────────────────────────────────────────────────")
	t.Logf("  分配次数(Mallocs)       %-19d %-19d %.1f%%",
		stdMallocs, twMallocs, savePct(stdMallocs, twMallocs))
	t.Logf("  累计分配(TotalAlloc)    %-19s %-19s %.1f%%",
		formatBytes(stdAlloc), formatBytes(twAlloc), savePct(stdAlloc, twAlloc))
	t.Logf("  单次操作分配开销        %-19s %-19s %.1f%%",
		fmt.Sprintf("%.0f B/op", float64(stdAlloc)/float64(totalOps)),
		fmt.Sprintf("%.0f B/op", float64(twAlloc)/float64(totalOps)),
		(1-float64(twAlloc)/float64(stdAlloc))*100)
	t.Logf("")
}

// ============================================================================
// Benchmark: 时间轮 vs 标准库 单次 Add+Cancel 开销
// ============================================================================

func BenchmarkAddCancel_Stdlib(b *testing.B) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		t := time.AfterFunc(12*time.Hour, func() {})
		t.Stop()
	}
}

func savePct(a, b uint64) float64 {
	if a == 0 {
		return 0
	}
	return (1 - float64(b)/float64(a)) * 100
}

func formatBytes(b uint64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(b)/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(b)/(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
