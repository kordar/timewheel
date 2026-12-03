package timewheel

import (
	"errors"
)

var (
	errEmptyCallbackName = errors.New("timewheel: empty callback name")
	errNilCallback       = errors.New("timewheel: nil callback")
)

// Callback 是任务回调的统一接口。具名回调通过 SetCallback/SetCallbackFunc
// 注册到 TimeWheel，由外部全局回调（WithCallback 设置）根据 value 中
// 携带的回调名分发执行。
type Callback interface {
	// Call 执行任务回调，key 为任务标识，value 为实际数据。
	Call(key string, value any)
}

// CallbackFunc 让普通函数满足 Callback 接口。
type CallbackFunc func(key string, value any)

// Call 实现 Callback。
func (f CallbackFunc) Call(key string, value any) { f(key, value) }

var _ Callback = CallbackFunc(nil)

// CallbackValue 是可路由的任务负载接口。value 实现该接口后，
// 外部全局回调可从中获取当前 tw 注册的具名回调名与实际数据：
//
//	timewheel.WithCallback(func(key string, value any) {
//	    if tw.Dispatch(key, value) {
//	        return // 已分发给具名回调，结束全局回调
//	    }
//	    // 未实现 CallbackValue 或回调未注册：兜底处理
//	})
type CallbackValue interface {
	// CallbackName 返回要执行的具名回调名。
	CallbackName() string
	// CallbackData 返回提交给回调执行的实际数据。
	CallbackData() any
}

// NamedValue 是 CallbackValue 的默认实现：Name 为具名回调名，Data 为实际数据。
type NamedValue struct {
	Name string
	Data any
}

// CallbackName 实现 CallbackValue。
func (v NamedValue) CallbackName() string { return v.Name }

// CallbackData 实现 CallbackValue。
func (v NamedValue) CallbackData() any { return v.Data }

var _ CallbackValue = NamedValue{}

// SetCallback 注册或更新具名回调，同名覆盖。
func (tw *TimeWheel) SetCallback(name string, cb Callback) error {
	if name == "" {
		return errEmptyCallbackName
	}
	if cb == nil {
		return errNilCallback
	}
	tw.cbMu.Lock()
	defer tw.cbMu.Unlock()
	if tw.callbacks == nil {
		tw.callbacks = make(map[string]Callback)
	}
	tw.callbacks[name] = cb
	return nil
}

// SetCallbackFunc 以函数形式注册或更新具名回调，同名覆盖。
func (tw *TimeWheel) SetCallbackFunc(name string, fn func(key string, value any)) error {
	if fn == nil {
		return errNilCallback
	}
	return tw.SetCallback(name, CallbackFunc(fn))
}

// RemoveCallback 移除具名回调，未注册时为空操作。
func (tw *TimeWheel) RemoveCallback(name string) {
	tw.cbMu.Lock()
	defer tw.cbMu.Unlock()
	delete(tw.callbacks, name)
}

// CallbackOf 返回当前 tw 注册的具名回调，未注册返回 nil。
func (tw *TimeWheel) CallbackOf(name string) Callback {
	tw.cbMu.RLock()
	defer tw.cbMu.RUnlock()
	return tw.callbacks[name]
}

// Dispatch 是推荐的具名回调分发器，可在全局回调中调用：
// 通过 value 获取当前 tw 注册的具名回调，将 value 中的实际数据
// 提交给该回调执行后返回 true，全局回调即可结束；value 未实现
// CallbackValue 或回调未注册时返回 false，由调用方兜底。
//
// Dispatch 在全局回调的 goroutine 内同步执行，不额外创建 goroutine。
func (tw *TimeWheel) Dispatch(key string, value any) bool {
	cv, ok := value.(CallbackValue)
	if !ok {
		return false
	}
	cb := tw.CallbackOf(cv.CallbackName())
	if cb == nil {
		return false
	}
	cb.Call(key, cv.CallbackData())
	return true
}
