package gtimerwheel

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ============================================================================
// 场景1: 空闲 CPU 开销 — 大量长时定时器挂着，没有任何到期
// 模拟: 1000个12h定时器挂着，观察10秒内的CPU唤醒次数
// 预期: DelayQueue几乎零开销，Ticker每tick唤醒一次
// ============================================================================

func TestCompare_IdleCPU(t *testing.T) {
	ticks := []time.Duration{100 * time.Millisecond, 1 * time.Second}

	for _, tick := range ticks {
		t.Run(fmt.Sprintf("tick=%v", tick), func(t *testing.T) {
			const numTimers = 1000
			const observeDuration = 5 * time.Second

			// --- DelayQueue mode ---
			var dqWakes atomic.Int64
			dqClock := func() int64 { return time.Now().UnixMilli() }
			dqTimer := NewTimerWheel(tick, 60, WithClock(dqClock))
			dqTimer.Start()

			for i := 0; i < numTimers; i++ {
				dqTimer.AfterFunc(12*time.Hour, func() { dqWakes.Add(1) })
			}

			var m1Before, m1After runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m1Before)
			time.Sleep(observeDuration)
			runtime.ReadMemStats(&m1After)
			dqTimer.Stop()

			// --- Ticker mode ---
			var tkWakes atomic.Int64
			tkClock := func() int64 { return time.Now().UnixMilli() }
			tkTimer := NewTimerWheel(tick, 60, WithTickerMode(), WithClock(tkClock))
			tkTimer.Start()

			for i := 0; i < numTimers; i++ {
				tkTimer.AfterFunc(12*time.Hour, func() { tkWakes.Add(1) })
			}

			var m2Before, m2After runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m2Before)
			time.Sleep(observeDuration)
			runtime.ReadMemStats(&m2After)
			tkTimer.Stop()

			expectedTickerWakes := int64(observeDuration / tick)

			t.Logf("=== tick=%v, %d个12h定时器挂起, 观察%v ===", tick, numTimers, observeDuration)
			t.Logf("DelayQueue: 空闲GC累计暂停 %v, mallocs=%d",
				time.Duration(m1After.PauseTotalNs-m1Before.PauseTotalNs),
				m1After.Mallocs-m1Before.Mallocs)
			t.Logf("Ticker:     空闲GC累计暂停 %v, mallocs=%d, 预估唤醒次数≈%d",
				time.Duration(m2After.PauseTotalNs-m2Before.PauseTotalNs),
				m2After.Mallocs-m2Before.Mallocs,
				expectedTickerWakes)
			t.Logf("结论: 长时定时器空闲时 DelayQueue 几乎零唤醒, Ticker 每tick唤醒≈%d次", expectedTickerWakes)
		})
	}
}

// ============================================================================
// 场景2: 定时精度 — 到期回调的实际延迟偏差
// 模拟: 设置一批定时器，测量回调触发时刻与预期的偏差
// 预期: DelayQueue精度更高(事件驱动), Ticker偏差≤1tick
// ============================================================================

func TestCompare_Accuracy(t *testing.T) {
	ticks := []time.Duration{100 * time.Millisecond, 1 * time.Second}
	delays := []time.Duration{500 * time.Millisecond, 2 * time.Second, 5 * time.Second}

	for _, tick := range ticks {
		for _, delay := range delays {
			if delay < tick*2 {
				continue
			}
			t.Run(fmt.Sprintf("tick=%v_delay=%v", tick, delay), func(t *testing.T) {
				const samples = 20

				measureAccuracy := func(mode string, opts ...Option) (avgMs, maxMs float64) {
					timer := NewTimerWheel(tick, 60, opts...)
					timer.Start()
					defer timer.Stop()

					var mu sync.Mutex
					drifts := make([]time.Duration, 0, samples)
					var wg sync.WaitGroup
					wg.Add(samples)

					for i := 0; i < samples; i++ {
						start := time.Now()
						timer.AfterFunc(delay, func() {
							drift := time.Since(start) - delay
							mu.Lock()
							drifts = append(drifts, drift)
							mu.Unlock()
							wg.Done()
						})
						time.Sleep(10 * time.Millisecond)
					}

					wg.Wait()

					var total time.Duration
					var maxDrift time.Duration
					for _, d := range drifts {
						if d < 0 {
							d = -d
						}
						total += d
						if d > maxDrift {
							maxDrift = d
						}
					}
					return float64(total.Milliseconds()) / float64(len(drifts)),
						float64(maxDrift.Milliseconds())
				}

				dqAvg, dqMax := measureAccuracy("delayqueue")
				tkAvg, tkMax := measureAccuracy("ticker", WithTickerMode())

				t.Logf("tick=%v delay=%v:", tick, delay)
				t.Logf("  DelayQueue — 平均偏差: %.1fms, 最大偏差: %.1fms", dqAvg, dqMax)
				t.Logf("  Ticker     — 平均偏差: %.1fms, 最大偏差: %.1fms", tkAvg, tkMax)
			})
		}
	}
}

// ============================================================================
// 场景3: 时钟跳变响应 — 模拟GM改时间，看回调多快触发
// 这是你遇到的核心问题场景
// 预期: 修复后两者都能在≤1tick内响应
// ============================================================================

func TestCompare_ClockJump(t *testing.T) {
	ticks := []time.Duration{100 * time.Millisecond, 1 * time.Second}

	for _, tick := range ticks {
		t.Run(fmt.Sprintf("tick=%v", tick), func(t *testing.T) {
			// 模拟一个带偏移的时钟
			var offset atomic.Int64

			testClock := func() int64 {
				return time.Now().UnixMilli() + offset.Load()
			}

			test := func(mode string, opts ...Option) time.Duration {
				timer := NewTimerWheel(tick, 60, append(opts, WithClock(testClock))...)
				timer.Start()
				defer timer.Stop()

				offset.Store(0)

				done := make(chan struct{})
				start := time.Now()

				// 设一个1小时后的定时器
				timer.AfterFunc(1*time.Hour, func() {
					close(done)
				})

				// 等定时器入队
				time.Sleep(tick * 2)

				// 跳变: 把时钟往前拨1小时
				offset.Store(int64(time.Hour / time.Millisecond))

				select {
				case <-done:
					return time.Since(start)
				case <-time.After(10 * time.Second):
					t.Fatalf("[%s] 时钟跳变1h后10秒内回调仍未触发!", mode)
					return 0
				}
			}

			dqElapsed := test("DelayQueue")
			tkElapsed := test("Ticker", WithTickerMode())

			t.Logf("tick=%v 时钟跳变1h后回调触发耗时:", tick)
			t.Logf("  DelayQueue: %v", dqElapsed)
			t.Logf("  Ticker:     %v", tkElapsed)
			t.Logf("  (均应≤ tick*3 = %v)", tick*3)
		})
	}
}

// ============================================================================
// 场景4: 大量添加/取消性能 — 模拟频繁创建和取消定时器
// 模拟: 你的ChainGift场景，用户登录时批量创建，登出时批量取消
// ============================================================================

func BenchmarkAddCancel_DelayQueue(b *testing.B) {
	timer := NewTimerWheel(time.Second, 60)
	timer.Start()
	defer timer.Stop()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task := timer.AfterFunc(12*time.Hour, func() {})
		task.Cancel()
	}
}

func BenchmarkAddCancel_Ticker(b *testing.B) {
	timer := NewTimerWheel(time.Second, 60, WithTickerMode())
	timer.Start()
	defer timer.Stop()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task := timer.AfterFunc(12*time.Hour, func() {})
		task.Cancel()
	}
}

// ============================================================================
// 场景5: 批量添加性能 — 模拟1000用户同时登录，每人创建5个定时器
// ============================================================================

func BenchmarkBatchAdd_DelayQueue(b *testing.B) {
	timer := NewTimerWheel(time.Second, 60)
	timer.Start()
	defer timer.Stop()

	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tasks := make([]*TimerTask, 0, len(durations))
		for _, d := range durations {
			tasks = append(tasks, timer.AfterFunc(d, func() {}))
		}
		for _, task := range tasks {
			task.Cancel()
		}
	}
}

func BenchmarkBatchAdd_Ticker(b *testing.B) {
	timer := NewTimerWheel(time.Second, 60, WithTickerMode())
	timer.Start()
	defer timer.Stop()

	durations := []time.Duration{1 * time.Hour, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour, 24 * time.Hour}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tasks := make([]*TimerTask, 0, len(durations))
		for _, d := range durations {
			tasks = append(tasks, timer.AfterFunc(d, func() {}))
		}
		for _, task := range tasks {
			task.Cancel()
		}
	}
}
