package timewheel

import "time"

// Option 配置时间轮。
type Option func(*TimeWheel)

// WithInterval 设置基础刻度，默认 1s。建议 10ms~1m。
func WithInterval(baseInterval time.Duration) Option {
	return func(tw *TimeWheel) {
		if baseInterval > 0 {
			tw.baseInterval = baseInterval
		}
	}
}

// WithSlots 设置每层轮盘的槽位数，默认 60。取值范围 [2, +∞)。
// 层级覆盖范围为 baseInterval × slots^layer。
func WithSlots(slotsPerLayer int) Option {
	return func(tw *TimeWheel) {
		if slotsPerLayer >= 2 {
			tw.slotsPerLayer = slotsPerLayer
		}
	}
}

// WithLayers 设置层级数量，默认 3（如 1s×60 → 秒/分/时三层）。
// 任务时长超过层级覆盖范围时通过 rounds 顺延，理论上可表达任意时长。
func WithLayers(layers int) Option {
	return func(tw *TimeWheel) {
		if layers >= 1 {
			tw.layersCount = layers
		}
	}
}

// WithCallback 设置任务触发回调。回调在独立 goroutine 中异步执行，
// 请自行处理业务侧的并发与限流。
func WithCallback(fn func(key string, value any)) Option {
	return func(tw *TimeWheel) {
		if fn != nil {
			tw.callback = fn
		}
	}
}

// WithStore 设置持久化后端。设置后：
//   - 新增/更新/移除任务会异步落库；
//   - 启动时自动从 Store 恢复任务（Recover）。
func WithStore(store Store) Option {
	return func(tw *TimeWheel) {
		if store != nil {
			tw.store = store
		}
	}
}

// WithErrorHandler 设置持久化错误回调，默认忽略错误。
func WithErrorHandler(fn func(err error)) Option {
	return func(tw *TimeWheel) {
		if fn != nil {
			tw.errorHandler = fn
		}
	}
}

// WithPersistTimeout 设置单次持久化操作的超时，默认 3s。
func WithPersistTimeout(d time.Duration) Option {
	return func(tw *TimeWheel) {
		if d > 0 {
			tw.persistTimeout = d
		}
	}
}

// WithAutoStart 控制 New 是否立即启动调度。默认 true。
// 集群 standby 可先 New(WithAutoStart(false))，拿到领导权后再 Start。
func WithAutoStart(autoStart bool) Option {
	return func(tw *TimeWheel) {
		tw.autoStart = autoStart
	}
}
