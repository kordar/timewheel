package timewheel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ErrStopped 表示时间轮已停止。
var ErrStopped = errors.New("timewheel: stopped")

var (
	errEmptyKey    = errors.New("timewheel: empty key")
	errZeroTime    = errors.New("timewheel: zero time")
	errBadInterval = errors.New("timewheel: interval must be positive")
	errBadCount    = errors.New("timewheel: count must not be negative")
	// ErrTaskNotFound 表示指定 key 的任务不存在（Move/MoveAt）。
	ErrTaskNotFound = errors.New("timewheel: task not found")
)

// TimeWheel 是并发安全的层级时间轮调度器。
type TimeWheel struct {
	// 运行参数（构造期确定）
	baseInterval  time.Duration
	slotsPerLayer int
	layersCount   int

	layers []*layer
	mu     sync.Mutex
	keyMap map[string]*taskEntry

	callback     func(key string, value any)
	store        Store
	errorHandler func(err error)
	persistCh    chan persistOp
	persistLock  sync.Mutex // 保护 persistCh 的发送/关闭
	stopped      atomic.Bool
	running      atomic.Bool
	autoStart    bool

	// 具名回调注册表，配合 Callback/CallbackValue/Dispatch 使用
	cbMu      sync.RWMutex
	callbacks map[string]Callback

	persistTimeout time.Duration

	ticker    *time.Ticker
	quit      chan struct{}
	wg        sync.WaitGroup // ticker/run
	persistWG sync.WaitGroup
	lastTick  time.Time
}

type layer struct {
	interval   time.Duration
	slots      int
	currentPos int
	buckets    []map[string]*taskEntry
}

type taskEntry struct {
	task       *Task
	layerIndex int
	bucketPos  int
	rounds     int
}

// New 创建并启动时间轮。配置了 Store 时会先从 Store 恢复任务再开始调度：
// 已过期的一次性任务立即补触发；错过的周期触发不补发，快进到下一个未来时间点。
func New(opts ...Option) *TimeWheel {
	tw := &TimeWheel{
		baseInterval:   time.Second,
		slotsPerLayer:  60,
		layersCount:    3,
		keyMap:         make(map[string]*taskEntry),
		persistTimeout: defaultPersistTimeout,
		errorHandler:   func(error) {},
		quit:           make(chan struct{}),
		lastTick:       time.Now(),
		autoStart:      true,
	}
	for _, opt := range opts {
		opt(tw)
	}
	interval := tw.baseInterval
	for i := 0; i < tw.layersCount; i++ {
		tw.addLayer(interval)
		interval *= time.Duration(tw.slotsPerLayer)
	}
	if tw.store != nil {
		tw.persistCh = make(chan persistOp, defaultPersistQueueSize)
		tw.persistWG.Add(1)
		go tw.runPersist()
	}
	if tw.autoStart {
		_ = tw.Start()
	}
	return tw
}

// Start 启动调度。已在运行时为 no-op；Stop 之后不可再 Start。
// 配置 Store 时会先 Recover。
func (tw *TimeWheel) Start() error {
	if tw.stopped.Load() {
		return ErrStopped
	}
	if !tw.running.CompareAndSwap(false, true) {
		return nil
	}
	if tw.store != nil {
		tw.Recover(context.Background())
	}
	tw.quit = make(chan struct{})
	tw.ticker = time.NewTicker(tw.baseInterval)
	tw.lastTick = time.Now()
	tw.wg.Add(1)
	go tw.run()
	return nil
}

// Running 表示调度循环是否在跑。Pause/Stop 后为 false。
func (tw *TimeWheel) Running() bool {
	return tw.running.Load() && !tw.stopped.Load()
}

// Pause 暂停调度，保留持久化后端。可再次 Start 做主备切换。
// 内存中未触发的任务被丢弃，Store 中的记录保留。
func (tw *TimeWheel) Pause() {
	if tw.stopped.Load() {
		return
	}
	tw.pauseLocked()
}

func (tw *TimeWheel) pauseLocked() {
	if !tw.running.CompareAndSwap(true, false) {
		return
	}
	close(tw.quit)
	tw.wg.Wait()
	tw.persistFlush()
	tw.mu.Lock()
	tw.keyMap = make(map[string]*taskEntry)
	for _, l := range tw.layers {
		for i := range l.buckets {
			l.buckets[i] = make(map[string]*taskEntry)
		}
	}
	tw.mu.Unlock()
}

// NewTimeWheel 兼容 nzai/timewheel 的构造方式：指定基础刻度、每层槽位数与触发回调。
func NewTimeWheel(baseInterval time.Duration, slotsPerLayer int, callback func(key string, value any)) *TimeWheel {
	return New(WithInterval(baseInterval), WithSlots(slotsPerLayer), WithCallback(callback))
}

func (tw *TimeWheel) addLayer(interval time.Duration) {
	l := &layer{
		interval:   interval,
		slots:      tw.slotsPerLayer,
		currentPos: 0,
		buckets:    make([]map[string]*taskEntry, tw.slotsPerLayer),
	}
	for i := 0; i < l.slots; i++ {
		l.buckets[i] = make(map[string]*taskEntry)
	}
	tw.layers = append(tw.layers, l)
}

// ---------------------------------------------------------------------------
// 对外 API
// ---------------------------------------------------------------------------

// Set 新增或更新一个延迟执行一次的任务（等价于 nzai/timewheel 的 Set）。
// delay <= 0 时立即触发并移除旧任务。
func (tw *TimeWheel) Set(key string, value any, delay time.Duration) error {
	if key == "" {
		return errEmptyKey
	}
	now := time.Now()
	if delay <= 0 {
		if err := tw.prepareReplace(key); err != nil {
			return err
		}
		tw.invoke(key, value)
		tw.persistRemove(key)
		return nil
	}
	return tw.schedule(&Task{
		Key:       key,
		Value:     value,
		Type:      TaskOnce,
		Deadline:  now.Add(delay),
		CreatedAt: now,
		UpdatedAt: now,
	})
}

// SetAt 新增或更新一个在绝对时间点执行一次的任务。
// at 为过去时间时在下一个刻度补触发。
func (tw *TimeWheel) SetAt(key string, value any, at time.Time) error {
	if key == "" {
		return errEmptyKey
	}
	if at.IsZero() {
		return errZeroTime
	}
	now := time.Now()
	return tw.schedule(&Task{
		Key:       key,
		Value:     value,
		Type:      TaskOnce,
		Deadline:  at,
		CreatedAt: now,
		UpdatedAt: now,
	})
}

// SetEvery 新增或更新一个周期执行的任务。count 为总执行次数，0 表示无限执行。
// 周期任务基于上次触发时间顺延，错过（休眠/重启）不补发。
func (tw *TimeWheel) SetEvery(key string, value any, interval time.Duration, count int) error {
	if key == "" {
		return errEmptyKey
	}
	if interval <= 0 {
		return errBadInterval
	}
	if count < 0 {
		return errBadCount
	}
	now := time.Now()
	return tw.schedule(&Task{
		Key:       key,
		Value:     value,
		Type:      TaskPeriodic,
		Deadline:  now.Add(interval),
		Interval:  interval,
		Count:     count,
		CreatedAt: now,
		UpdatedAt: now,
	})
}

// Move 重新调整任务的下一次触发时间（保持原调度策略不变），等价于
// nzai/timewheel 的 Move。delay <= 0 时立即触发并移除任务。
func (tw *TimeWheel) Move(key string, delay time.Duration) error {
	if key == "" {
		return errEmptyKey
	}
	return tw.move(key, time.Now().Add(delay))
}

// MoveAt 以绝对时间点重新调整任务的下一次触发时间。
func (tw *TimeWheel) MoveAt(key string, at time.Time) error {
	if key == "" {
		return errEmptyKey
	}
	if at.IsZero() {
		return errZeroTime
	}
	return tw.move(key, at)
}

func (tw *TimeWheel) move(key string, deadline time.Time) error {
	if !deadline.After(time.Now()) {
		// 已过期：立即触发并移除
		tw.mu.Lock()
		if tw.notRunnable() {
			tw.mu.Unlock()
			return ErrStopped
		}
		entry, ok := tw.keyMap[key]
		if !ok {
			tw.mu.Unlock()
			return fmt.Errorf("%w: %q", ErrTaskNotFound, key)
		}
		tw.removeEntryLocked(key)
		tw.mu.Unlock()
		tw.invoke(key, entry.task.Value)
		tw.persistRemove(key)
		return nil
	}
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.notRunnable() {
		return ErrStopped
	}
	entry, ok := tw.keyMap[key]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTaskNotFound, key)
	}
	task := entry.task
	tw.removeEntryLocked(key)
	task.Deadline = deadline
	task.UpdatedAt = time.Now()
	newEntry := &taskEntry{task: task}
	tw.placeLocked(newEntry, task.Deadline.Sub(time.Now()))
	tw.keyMap[key] = newEntry
	tw.persistSave(task)
	return nil
}

// Remove 移除任务，任务不存在时不报错。
func (tw *TimeWheel) Remove(key string) error {
	tw.mu.Lock()
	if tw.notRunnable() {
		tw.mu.Unlock()
		return ErrStopped
	}
	tw.removeEntryLocked(key)
	tw.mu.Unlock()
	tw.persistRemove(key)
	return nil
}

// Delete 是 Remove 的兼容别名（nzai/timewheel 的 Delete）。
func (tw *TimeWheel) Delete(key string) {
	_ = tw.Remove(key)
}

// Get 返回任务快照。
func (tw *TimeWheel) Get(key string) (Task, bool) {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	entry, ok := tw.keyMap[key]
	if !ok {
		return Task{}, false
	}
	return *entry.task, true
}

// Len 返回当前任务数。
func (tw *TimeWheel) Len() int {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	return len(tw.keyMap)
}

// Keys 返回当前内存中全部任务 key（无序）。
func (tw *TimeWheel) Keys() []string {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	keys := make([]string, 0, len(tw.keyMap))
	for key := range tw.keyMap {
		keys = append(keys, key)
	}
	return keys
}

// Range 遍历内存任务快照。fn 返回 false 时提前结束。
// 回调期间不持有时间轮锁；拿到的是调用瞬间的 Clone 快照。
func (tw *TimeWheel) Range(fn func(task Task) bool) {
	if fn == nil {
		return
	}
	tw.mu.Lock()
	tasks := make([]Task, 0, len(tw.keyMap))
	for _, entry := range tw.keyMap {
		tasks = append(tasks, *entry.task)
	}
	tw.mu.Unlock()
	for _, task := range tasks {
		if !fn(task) {
			return
		}
	}
}

// Stats 返回运行时快照（监控用）。
func (tw *TimeWheel) Stats() Stats {
	tw.mu.Lock()
	taskCount := len(tw.keyMap)
	tw.mu.Unlock()
	queueLen, queueCap := 0, 0
	if tw.persistCh != nil {
		queueLen = len(tw.persistCh)
		queueCap = cap(tw.persistCh)
	}
	return Stats{
		TaskCount:       taskCount,
		PersistQueueLen: queueLen,
		PersistQueueCap: queueCap,
		HasStore:        tw.store != nil,
		Stopped:         tw.stopped.Load() || !tw.running.Load(),
		Interval:        tw.baseInterval,
		Slots:           tw.slotsPerLayer,
		Layers:          tw.layersCount,
	}
}

// Store 返回已配置的持久化后端（可能为 nil）。只应用于只读审计；
// 写操作必须走 Set/Move/Remove，以保证内存轮与 Store 同步。
func (tw *TimeWheel) Store() Store {
	return tw.store
}

// FlushAll 清空所有任务（同时从持久化后端移除）。
func (tw *TimeWheel) FlushAll() {
	tw.mu.Lock()
	keys := make([]string, 0, len(tw.keyMap))
	for key := range tw.keyMap {
		keys = append(keys, key)
	}
	tw.keyMap = make(map[string]*taskEntry)
	for _, l := range tw.layers {
		for i := range l.buckets {
			l.buckets[i] = make(map[string]*taskEntry)
		}
	}
	tw.mu.Unlock()
	for _, key := range keys {
		tw.persistRemove(key)
	}
}

// Stop 停止时间轮。幂等，可安全并发调用；会等待持久化队列排空。
// 停止后新增任务返回 ErrStopped，已入队未触发（内存中）的任务被丢弃。
func (tw *TimeWheel) Stop() {
	if !tw.stopped.CompareAndSwap(false, true) {
		return
	}
	tw.pauseLocked()
	if tw.persistCh != nil {
		tw.persistLock.Lock()
		close(tw.persistCh)
		tw.persistLock.Unlock()
		tw.persistWG.Wait() // 等 persist worker 排空退出
	}
}

// Recover 从持久化后端恢复任务（配置 Store 后 New 时自动调用）。
func (tw *TimeWheel) Recover(ctx context.Context) {
	if tw.store == nil {
		return
	}
	tasks, err := tw.store.Load(ctx)
	if err != nil {
		tw.reportError(fmt.Errorf("timewheel: recover load: %w", err))
		return
	}
	now := time.Now()
	tw.mu.Lock()
	defer tw.mu.Unlock()
	for _, task := range tasks {
		if task == nil || task.Key == "" {
			continue
		}
		if task.Type != TaskOnce && task.Type != TaskPeriodic {
			task.Type = TaskOnce
		}
		if task.Type == TaskPeriodic && task.Interval <= 0 {
			// 脏数据兜底：无间隔的周期任务按一次性任务处理
			task.Type = TaskOnce
		}
		switch {
		case task.Deadline.After(now):
			// 未来任务：直接重新入轮
			entry := &taskEntry{task: task}
			tw.placeLocked(entry, task.Deadline.Sub(now))
			tw.keyMap[task.Key] = entry
		case task.Type == TaskPeriodic && !task.finished():
			// 错过的周期触发不补发，快进到下一个未来时间点
			task.Deadline = task.periodicNext(now)
			task.UpdatedAt = now
			entry := &taskEntry{task: task}
			tw.placeLocked(entry, task.Deadline.Sub(now))
			tw.keyMap[task.Key] = entry
			tw.persistSave(task)
		case task.Type == TaskPeriodic:
			// 已完成/失效的周期任务：清理存储
			tw.persistRemove(task.Key)
		default:
			// 已过期的一次性任务：补触发一次（at-least-once 语义）
			tw.invoke(task.Key, task.Value)
			tw.persistRemove(task.Key)
		}
	}
}

// ---------------------------------------------------------------------------
// 内部调度
// ---------------------------------------------------------------------------

// schedule 将任务放入时间轮（upsert 语义）并持久化。
func (tw *TimeWheel) schedule(task *Task) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.notRunnable() {
		return ErrStopped
	}
	tw.removeEntryLocked(task.Key)
	entry := &taskEntry{task: task}
	tw.placeLocked(entry, task.Deadline.Sub(time.Now()))
	tw.keyMap[task.Key] = entry
	tw.persistSave(task)
	return nil
}

// prepareReplace 处理 Set(key, value, <=0) 场景：移除旧任务（若存在）。
func (tw *TimeWheel) prepareReplace(key string) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.notRunnable() {
		return ErrStopped
	}
	tw.removeEntryLocked(key)
	return nil
}

func (tw *TimeWheel) notRunnable() bool {
	return tw.stopped.Load() || !tw.running.Load()
}

func (tw *TimeWheel) invoke(key string, value any) {
	if tw.callback != nil {
		go tw.callback(key, value)
	}
}

func (tw *TimeWheel) run() {
	defer tw.wg.Done()
	for {
		select {
		case <-tw.ticker.C:
			tw.tick()
		case <-tw.quit:
			tw.ticker.Stop()
			return
		}
	}
}

// tick 推进所有自上次 tick 以来流逝的刻度，保证系统休眠等丢 tick
// 场景不会延迟任务（一次性任务触发一次，周期任务快进）。
func (tw *TimeWheel) tick() {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(tw.lastTick)
	slots := int(elapsed / tw.baseInterval)
	if slots < 1 {
		slots = 1
	}
	for i := 0; i < slots; i++ {
		tw.advance(tw.lastTick.Add(tw.baseInterval * time.Duration(i+1)))
	}
	tw.lastTick = now
}

// advance 将各层指针前移一格并处理经过槽位中的任务。
func (tw *TimeWheel) advance(now time.Time) {
	prevPositions := make([]int, len(tw.layers))
	for i, l := range tw.layers {
		prevPositions[i] = l.currentPos
	}
	baseLayer := tw.layers[0]
	baseLayer.currentPos = (baseLayer.currentPos + 1) % baseLayer.slots
	tw.processLayer(baseLayer, now)
	for i := 1; i < len(tw.layers); i++ {
		prevLayer := tw.layers[i-1]
		currentLayer := tw.layers[i]
		if prevPositions[i-1] == prevLayer.slots-1 {
			currentLayer.currentPos = (currentLayer.currentPos + 1) % currentLayer.slots
			tw.processLayer(currentLayer, now)
		}
	}
}

// processLayer 处理某一层当前槽位内的任务：降级重定位或触发。
func (tw *TimeWheel) processLayer(l *layer, now time.Time) {
	bucket := l.buckets[l.currentPos]
	for key, entry := range bucket {
		if entry.rounds > 0 {
			entry.rounds--
			continue
		}
		if entry.task.Deadline.After(now) {
			d := entry.task.Deadline.Sub(now)
			targetLayer, targetPos, rounds := tw.findPosition(d)
			if targetLayer == nil {
				// 剩余时长不足一个基础刻度：放入下一格，下个刻度再检查
				tw.scheduleNextSlot(key, entry, bucket)
				continue
			}
			delete(bucket, key)
			entry.layerIndex = tw.getLayerIndex(targetLayer)
			entry.bucketPos = targetPos
			entry.rounds = rounds
			targetLayer.buckets[targetPos][key] = entry
		} else {
			delete(bucket, key)
			delete(tw.keyMap, key)
			tw.fire(entry.task, now)
		}
	}
}

// scheduleNextSlot 将任务移到基础层的下一格，在下一个刻度重新检查。
func (tw *TimeWheel) scheduleNextSlot(key string, entry *taskEntry, bucket map[string]*taskEntry) {
	baseLayer := tw.layers[0]
	nextPos := (baseLayer.currentPos + 1) % baseLayer.slots
	if bucket != nil {
		delete(bucket, key)
	}
	entry.layerIndex = 0
	entry.bucketPos = nextPos
	entry.rounds = 0
	baseLayer.buckets[nextPos][key] = entry
}

// fire 触发任务，并根据策略决定重排或移除。调用方需持有 tw.mu。
func (tw *TimeWheel) fire(task *Task, now time.Time) {
	tw.invoke(task.Key, task.Value)
	task.Fired++
	task.UpdatedAt = now
	if task.Type == TaskPeriodic && !task.finished() {
		// 周期任务：内部重排并持久化进度
		task.Deadline = task.periodicNext(now)
		entry := &taskEntry{task: task}
		tw.placeLocked(entry, task.Deadline.Sub(now))
		tw.keyMap[task.Key] = entry
		tw.persistSave(task)
		return
	}
	tw.persistRemove(task.Key)
}

// placeLocked 将任务放置到合适层级/槽位。调用方需持有 tw.mu，
// 且调用前需保证任务已不在任何槽位与 keyMap 中（新增）或已被移除（重排）。
func (tw *TimeWheel) placeLocked(entry *taskEntry, d time.Duration) {
	key := entry.task.Key
	baseLayer := tw.layers[0]
	if d < tw.baseInterval {
		// 已过期或不足一个基础刻度：放入下一格，下个刻度处理
		pos := (baseLayer.currentPos + 1) % baseLayer.slots
		entry.layerIndex, entry.bucketPos, entry.rounds = 0, pos, 0
		baseLayer.buckets[pos][key] = entry
		return
	}
	targetLayer, pos, rounds := tw.findPosition(d)
	entry.layerIndex = tw.getLayerIndex(targetLayer)
	entry.bucketPos = pos
	entry.rounds = rounds
	targetLayer.buckets[pos][key] = entry
}

// findPosition 计算时长 d 应放置的层级、槽位与圈数。
func (tw *TimeWheel) findPosition(d time.Duration) (*layer, int, int) {
	for i := len(tw.layers) - 1; i >= 0; i-- {
		l := tw.layers[i]
		if l.interval <= d {
			slots := int(d / l.interval)
			rounds := slots / l.slots
			pos := (l.currentPos + slots) % l.slots
			return l, pos, rounds
		}
	}
	return tw.layers[0], (tw.layers[0].currentPos + 1) % tw.layers[0].slots, 0
}

func (tw *TimeWheel) getLayerIndex(target *layer) int {
	for i, l := range tw.layers {
		if l == target {
			return i
		}
	}
	return 0
}

// removeEntryLocked 将任务从时间轮与索引中移除。调用方需持有 tw.mu。
func (tw *TimeWheel) removeEntryLocked(key string) {
	entry, ok := tw.keyMap[key]
	if !ok {
		return
	}
	delete(tw.keyMap, key)
	if entry.layerIndex >= 0 && entry.layerIndex < len(tw.layers) {
		delete(tw.layers[entry.layerIndex].buckets[entry.bucketPos], key)
	}
}
