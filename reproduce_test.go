package gtimerwheel

import (
	"sync/atomic"
	"testing"
	"time"
)

// 精确复现游戏服务器场景：自定义时钟 + DelayQueue + 短倒计时
func TestDelayQueue_GameClockShortTimer(t *testing.T) {
	// 模拟 gameutil.NowTime() * 1000
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	// 和 user.go 一样的参数，去掉 WithTickerMode
	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	done := make(chan struct{})
	start := time.Now()

	// 模拟登录时剩余20s → 用3s加速测试
	timer.AfterFunc(3*time.Second, func() {
		close(done)
	})

	select {
	case <-done:
		t.Logf("回调在 %v 后触发 (预期 ~3s)", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("回调未触发!")
	}
}

// 测试多个不同时长的定时器
func TestDelayQueue_GameClockMultipleTimers(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	results := make(chan int, 3)
	start := time.Now()

	timer.AfterFunc(2*time.Second, func() { results <- 1 })
	timer.AfterFunc(4*time.Second, func() { results <- 2 })
	timer.AfterFunc(6*time.Second, func() { results <- 3 })

	for i := 1; i <= 3; i++ {
		select {
		case id := <-results:
			t.Logf("定时器 %d 在 %v 后触发", id, time.Since(start))
			if id != i {
				t.Errorf("触发顺序错误: 期望 %d, 实际 %d", i, id)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("第 %d 个定时器未触发!", i)
		}
	}
}

// 精确复现：先创建一个长时定时器，再创建一个短时定时器
// 模拟玩家有一个12h活动和一个即将到期的20s活动
func TestDelayQueue_LongThenShortTimer(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	shortDone := make(chan struct{})
	start := time.Now()

	// 先添加12h长时定时器
	timer.AfterFunc(12*time.Hour, func() {
		t.Log("12h定时器不应该触发")
	})

	// 再添加3s短时定时器
	timer.AfterFunc(3*time.Second, func() {
		close(shortDone)
	})

	select {
	case <-shortDone:
		t.Logf("短时定时器在 %v 后触发 ✓", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("短时定时器未触发! 可能被长时定时器阻塞")
	}
}

// 精确模拟 createTimer 的 Post + IsConnected 回调模式
func TestDelayQueue_PostCallbackPattern(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	done := make(chan struct{})
	start := time.Now()
	isConnected := atomic.Bool{}
	isConnected.Store(true)

	// 模拟 createTimer 中的 Post + IsConnected 模式
	timer.AfterFunc(3*time.Second, func() {
		// 模拟 user.Post(func() { ... })
		go func() {
			if isConnected.Load() {
				close(done)
			}
		}()
	})

	select {
	case <-done:
		t.Logf("Post回调模式: 在 %v 后触发 ✓", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("Post回调模式: 回调未触发!")
	}
}

// 模拟真实登录场景：Timer早已Start，过了一段时间后onLogin创建定时器
func TestDelayQueue_TimerAlreadyRunning(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	// Timer在NewUser时创建并Start
	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	// 模拟Timer Start后过了一段时间（比如玩家初始化、拉取数据等）
	time.Sleep(2 * time.Second)

	done := make(chan struct{})
	start := time.Now()

	// 这时才在onLogin中创建定时器（剩余20s → 用3s测试）
	timer.AfterFunc(3*time.Second, func() {
		close(done)
	})

	select {
	case <-done:
		t.Logf("延迟创建: 在 %v 后触发 ✓", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("延迟创建: 回调未触发!")
	}
}

// 精确复现用户场景：创建12h定时器 → 取消(登出) → GM改时间 → 重新登录创建短时定时器
func TestDelayQueue_CancelThenClockJump(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	// 1. 创建12h定时器（模拟活动开始）
	task := timer.AfterFunc(12*time.Hour, func() {
		t.Log("12h定时器不应该触发")
	})

	// 等待定时器入队到delay queue
	time.Sleep(2 * time.Second)

	// 2. 取消定时器（模拟登出 stopAllTimers）
	task.Cancel()

	// 3. GM改时间: 跳到距离活动结束前5秒（模拟跳到12h后-5s）
	offset.Store(12*3600 - 5)

	// 4. 登录, 创建剩余时间的定时器（剩余5s）
	done := make(chan struct{})
	start := time.Now()
	timer.AfterFunc(5*time.Second, func() {
		close(done)
	})

	select {
	case <-done:
		t.Logf("回调在 %v 后触发 ✓", time.Since(start))
	case <-time.After(15 * time.Second):
		t.Fatal("回调未触发! 被已取消的旧bucket阻塞了")
	}
}

// 模拟：Timer已空跑很久（队列为空），然后突然添加定时器
func TestDelayQueue_AddAfterLongIdle(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	// 空跑5秒
	time.Sleep(5 * time.Second)

	done := make(chan struct{})
	start := time.Now()

	timer.AfterFunc(3*time.Second, func() {
		close(done)
	})

	select {
	case <-done:
		t.Logf("长时空跑后: 在 %v 后触发 ✓", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("长时空跑后: 回调未触发!")
	}
}

// 反过来：先短后长
func TestDelayQueue_ShortThenLongTimer(t *testing.T) {
	var offset atomic.Int64
	gameClock := func() int64 {
		return (time.Now().Unix() + offset.Load()) * 1000
	}

	timer := NewTimerWheel(time.Second, 60, WithClock(gameClock))
	timer.Start()
	defer timer.Stop()

	shortDone := make(chan struct{})
	start := time.Now()

	// 先添加3s短时定时器
	timer.AfterFunc(3*time.Second, func() {
		close(shortDone)
	})

	// 再添加12h长时定时器
	timer.AfterFunc(12*time.Hour, func() {
		t.Log("12h定时器不应该触发")
	})

	select {
	case <-shortDone:
		t.Logf("短时定时器在 %v 后触发 ✓", time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatal("短时定时器未触发!")
	}
}
