package timewheel_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kordar/timewheel"
)

// fakeStore 用于测试的内存 Store。
type fakeStore struct {
	mu    sync.Mutex
	tasks map[string]*timewheel.Task
	fail  error
}

func newFakeStore() *fakeStore {
	return &fakeStore{tasks: make(map[string]*timewheel.Task)}
}

func (f *fakeStore) Save(_ context.Context, task *timewheel.Task) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	c := *task
	f.tasks[task.Key] = &c
	return nil
}

func (f *fakeStore) Remove(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tasks, key)
	return nil
}

func (f *fakeStore) Load(_ context.Context) ([]*timewheel.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	out := make([]*timewheel.Task, 0, len(f.tasks))
	for _, t := range f.tasks {
		c := *t
		out = append(out, &c)
	}
	return out, nil
}

func (f *fakeStore) get(key string) (timewheel.Task, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[key]
	if !ok {
		return timewheel.Task{}, false
	}
	return *t, true
}

func (f *fakeStore) len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}

func collector() (func(string, any), chan string) {
	ch := make(chan string, 128)
	return func(key string, _ any) { ch <- key }, ch
}

func expectFire(t *testing.T, ch chan string, key string, within time.Duration) {
	t.Helper()
	select {
	case got := <-ch:
		if got != key {
			t.Fatalf("expected fire %q, got %q", key, got)
		}
	case <-time.After(within):
		t.Fatalf("expected fire %q within %v", key, within)
	}
}

func expectNoFire(t *testing.T, ch chan string, within time.Duration) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("unexpected fire %q within %v", got, within)
	case <-time.After(within):
	}
}

func waitFor(t *testing.T, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", within)
}

func TestOnceDelay(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.Set("once", 1, 80*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "once", time.Second)
	expectNoFire(t, ch, 300*time.Millisecond)
	if tw.Len() != 0 {
		t.Fatalf("expected empty wheel, got %d", tw.Len())
	}
}

func TestSetAt(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.SetAt("at", 1, time.Now().Add(80*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "at", time.Second)
	expectNoFire(t, ch, 300*time.Millisecond)
}

func TestSetAtPast(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.SetAt("past", 1, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "past", 200*time.Millisecond)
}

func TestSetZeroDelayFiresImmediately(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.Set("now", 1, 0); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "now", 100*time.Millisecond)
}

func TestPeriodicInfinite(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))

	if err := tw.SetEvery("loop", 1, 30*time.Millisecond, 0); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(350 * time.Millisecond)
	n := 0
	for done := false; !done; {
		select {
		case <-ch:
			n++
		case <-deadline:
			done = true
		}
	}
	tw.Stop()
	// 350ms / 30ms ≈ 11 次，留足调度余量
	if n < 4 || n > 15 {
		t.Fatalf("unexpected fire count %d in 350ms", n)
	}
	if tw.Len() != 0 {
		t.Fatalf("expected wheel drained on stop, got %d", tw.Len())
	}
}

func TestPeriodicFixedCount(t *testing.T) {
	store := newFakeStore()
	fn, ch := collector()
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(fn),
		timewheel.WithStore(store),
	)
	defer tw.Stop()

	if err := tw.SetEvery("fixed", 1, 30*time.Millisecond, 3); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		expectFire(t, ch, "fixed", time.Second)
	}
	expectNoFire(t, ch, 300*time.Millisecond)
	// 触发完成后任务应从持久化后端移除
	waitFor(t, time.Second, func() bool { return store.len() == 0 })
}

func TestSetAsUpdate(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.Set("upd", 1, 250*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	// 重新 Set：更新为更短延迟，且只触发一次
	if err := tw.Set("upd", 2, 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "upd", time.Second)
	expectNoFire(t, ch, 400*time.Millisecond)
}

func TestMove(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	if err := tw.Set("mv", 1, 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := tw.Move("mv", 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "mv", time.Second)
	expectNoFire(t, ch, 400*time.Millisecond)
}

func TestMoveAtNotFound(t *testing.T) {
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60))
	defer tw.Stop()
	if err := tw.MoveAt("missing", time.Now().Add(time.Second)); err == nil {
		t.Fatal("expected error for missing task")
	}
}

func TestRemove(t *testing.T) {
	store := newFakeStore()
	fn, ch := collector()
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(fn),
		timewheel.WithStore(store),
	)
	defer tw.Stop()

	if err := tw.Set("rm", 1, 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := tw.Remove("rm"); err != nil {
		t.Fatal(err)
	}
	expectNoFire(t, ch, 300*time.Millisecond)
	if tw.Len() != 0 {
		t.Fatalf("expected empty wheel, got %d", tw.Len())
	}
	waitFor(t, time.Second, func() bool { return store.len() == 0 })
}

func TestFlushAll(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60), timewheel.WithCallback(fn))
	defer tw.Stop()

	for i := 0; i < 5; i++ {
		if err := tw.Set("k", i, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if tw.Len() != 1 {
		t.Fatalf("expected 1 task (same key upsert), got %d", tw.Len())
	}
	tw.FlushAll()
	if tw.Len() != 0 {
		t.Fatalf("expected empty wheel after FlushAll, got %d", tw.Len())
	}
	expectNoFire(t, ch, 200*time.Millisecond)
}

func TestStopIdempotent(t *testing.T) {
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60))
	tw.Stop()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tw.Stop() // 二次/并发 Stop 不应 panic
		}()
	}
	wg.Wait()
	if err := tw.Set("x", 1, time.Second); !errors.Is(err, timewheel.ErrStopped) {
		t.Fatalf("expected ErrStopped, got %v", err)
	}
}

func TestPauseThenStartRecoversFromStore(t *testing.T) {
	store := newFakeStore()
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithStore(store),
		timewheel.WithAutoStart(false),
	)
	defer tw.Stop()
	if tw.Running() {
		t.Fatal("idle wheel should not run before Start")
	}
	if err := tw.Set("later", 1, time.Hour); !errors.Is(err, timewheel.ErrStopped) {
		t.Fatalf("idle Set should fail, got %v", err)
	}
	if err := tw.Start(); err != nil {
		t.Fatal(err)
	}
	if err := tw.Set("later", 1, time.Hour); err != nil {
		t.Fatal(err)
	}
	tw.Pause()
	if tw.Running() || tw.Len() != 0 {
		t.Fatalf("pause should drop memory tasks, running=%v len=%d", tw.Running(), tw.Len())
	}
	if err := tw.Start(); err != nil {
		t.Fatal(err)
	}
	if tw.Len() != 1 {
		t.Fatalf("restart should recover store task, len=%d", tw.Len())
	}
}

func TestRecover(t *testing.T) {
	store := newFakeStore()
	now := time.Now()
	seed := []*timewheel.Task{
		{Key: "past-once", Value: 1, Type: timewheel.TaskOnce, Deadline: now.Add(-100 * time.Millisecond), CreatedAt: now, UpdatedAt: now},
		{Key: "future-once", Value: 2, Type: timewheel.TaskOnce, Deadline: now.Add(80 * time.Millisecond), CreatedAt: now, UpdatedAt: now},
		{Key: "past-loop", Value: 3, Type: timewheel.TaskPeriodic, Interval: 50 * time.Millisecond, Count: 0, Deadline: now.Add(-30 * time.Millisecond), Fired: 2, CreatedAt: now, UpdatedAt: now},
		{Key: "done-loop", Value: 4, Type: timewheel.TaskPeriodic, Interval: 50 * time.Millisecond, Count: 2, Fired: 2, Deadline: now.Add(-time.Hour), CreatedAt: now, UpdatedAt: now},
	}
	for _, task := range seed {
		if err := store.Save(context.Background(), task); err != nil {
			t.Fatal(err)
		}
	}

	fn, ch := collector()
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(fn),
		timewheel.WithStore(store),
	)
	defer tw.Stop()

	// 过期一次性任务恢复时补触发
	expectFire(t, ch, "past-once", 200*time.Millisecond)
	// 未到期一次性任务与快进后的周期任务都会触发；两者相对顺序不保证
	seen := map[string]bool{}
	deadline := time.After(time.Second)
	for len(seen) < 2 {
		select {
		case got := <-ch:
			seen[got] = true
		case <-deadline:
			t.Fatalf("expected future-once and past-loop, got %v", seen)
		}
	}
	if !seen["future-once"] || !seen["past-loop"] {
		t.Fatalf("expected future-once and past-loop, got %v", seen)
	}
	// 已完成的周期任务应被清理
	waitFor(t, time.Second, func() bool {
		_, ok := store.get("done-loop")
		return !ok
	})
	// past-loop 的进度应被持久化更新（Fired > 2）
	waitFor(t, time.Second, func() bool {
		task, ok := store.get("past-loop")
		return ok && task.Fired > 2
	})
}

func TestPersistErrorReported(t *testing.T) {
	store := newFakeStore()
	errC := make(chan error, 16)
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithStore(store),
		timewheel.WithErrorHandler(func(err error) { errC <- err }),
	)
	defer tw.Stop()

	store.fail = errors.New("boom")
	if err := tw.Set("bad", 1, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errC:
		if err == nil {
			t.Fatal("expected error")
		}
	case <-time.After(time.Second):
		t.Fatal("expected persist error via error handler")
	}
}

func TestNewTimeWheelCompatible(t *testing.T) {
	fn, ch := collector()
	tw := timewheel.NewTimeWheel(10*time.Millisecond, 60, fn)
	if err := tw.Set("legacy", 1, 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	expectFire(t, ch, "legacy", time.Second)
	tw.Stop()
}

func TestGet(t *testing.T) {
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60))
	defer tw.Stop()

	if err := tw.SetEvery("g", 1, time.Minute, 5); err != nil {
		t.Fatal(err)
	}
	task, ok := tw.Get("g")
	if !ok {
		t.Fatal("expected task")
	}
	if task.Type != timewheel.TaskPeriodic || task.Interval != time.Minute || task.Count != 5 {
		t.Fatalf("unexpected task: %+v", task)
	}
	if _, ok := tw.Get("none"); ok {
		t.Fatal("unexpected task")
	}
}

type dispatchResult struct {
	key  string
	data any
}

// TestNamedCallbackDispatch 验证：全局回调中通过 value 获取 tw 注册的具名回调，
// 将实际数据提交执行后结束全局回调；未路由的任务走兜底分支。
func TestNamedCallbackDispatch(t *testing.T) {
	var tw *timewheel.TimeWheel
	dispatched := make(chan dispatchResult, 16)
	fallback := make(chan string, 16)
	tw = timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(func(key string, value any) {
			if !tw.Dispatch(key, value) {
				fallback <- key
			}
		}),
	)
	defer tw.Stop()

	if err := tw.SetCallbackFunc("order:close", func(key string, value any) {
		dispatched <- dispatchResult{key: key, data: value}
	}); err != nil {
		t.Fatal(err)
	}

	// NamedValue 任务 → 分发到具名回调，全局回调结束
	if err := tw.Set("k1", timewheel.NamedValue{Name: "order:close", Data: 1001}, 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-dispatched:
		if r.key != "k1" || r.data.(int) != 1001 {
			t.Fatalf("unexpected dispatch result: %+v", r)
		}
	case <-fallback:
		t.Fatal("expected named dispatch, got fallback")
	case <-time.After(time.Second):
		t.Fatal("expected named callback dispatch")
	}

	// 普通值 → Dispatch 返回 false，走全局回调兜底
	if err := tw.Set("k2", 42, 60*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	select {
	case k := <-fallback:
		if k != "k2" {
			t.Fatalf("expected fallback for k2, got %q", k)
		}
	case <-dispatched:
		t.Fatal("plain value should not dispatch")
	case <-time.After(time.Second):
		t.Fatal("expected fallback")
	}
}

// TestDispatchUnknownName 验证：value 实现了 CallbackValue 但回调未注册时走兜底。
func TestDispatchUnknownName(t *testing.T) {
	var tw *timewheel.TimeWheel
	fallback := make(chan string, 16)
	tw = timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(func(key string, value any) {
			if !tw.Dispatch(key, value) {
				fallback <- key
			}
		}),
	)
	defer tw.Stop()

	if err := tw.Set("k", timewheel.NamedValue{Name: "missing", Data: 1}, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	select {
	case k := <-fallback:
		if k != "k" {
			t.Fatalf("expected fallback for k, got %q", k)
		}
	case <-time.After(time.Second):
		t.Fatal("expected fallback for unregistered callback name")
	}
}

// customCallback 验证自定义 Callback 接口实现。
type customCallback struct {
	calls chan dispatchResult
}

func (c *customCallback) Call(key string, value any) {
	c.calls <- dispatchResult{key: key, data: value}
}

func TestCallbackRegistry(t *testing.T) {
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60))
	defer tw.Stop()

	if err := tw.SetCallback("", nil); err == nil {
		t.Fatal("expected error for empty name")
	}
	if err := tw.SetCallback("x", nil); err == nil {
		t.Fatal("expected error for nil callback")
	}
	if err := tw.SetCallbackFunc("x", nil); err == nil {
		t.Fatal("expected error for nil callback func")
	}

	cc := &customCallback{calls: make(chan dispatchResult, 16)}
	if err := tw.SetCallback("custom", cc); err != nil {
		t.Fatal(err)
	}
	if tw.CallbackOf("custom") != timewheel.Callback(cc) {
		t.Fatal("expected registered callback")
	}

	// 同名覆盖注册
	if err := tw.SetCallbackFunc("custom", func(key string, value any) {}); err != nil {
		t.Fatal(err)
	}
	if _, ok := tw.CallbackOf("custom").(timewheel.CallbackFunc); !ok {
		t.Fatalf("expected overridden CallbackFunc, got %T", tw.CallbackOf("custom"))
	}

	tw.RemoveCallback("custom")
	if tw.CallbackOf("custom") != nil {
		t.Fatal("expected nil after remove")
	}
	tw.RemoveCallback("missing") // 未注册时为空操作
}

// TestCallbackOfOnNewWheel 验证未注册任何回调时的初始状态。
func TestCallbackOfOnNewWheel(t *testing.T) {
	tw := timewheel.New(timewheel.WithInterval(10*time.Millisecond), timewheel.WithSlots(60))
	defer tw.Stop()
	if tw.CallbackOf("anything") != nil {
		t.Fatal("expected nil for unregistered callback")
	}
}
