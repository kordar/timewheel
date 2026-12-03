// Package timewheel 提供层级时间轮调度，支持延迟执行一次、绝对时间点执行一次、
// 周期执行（无限或固定次数），并可通过 Store 接口接入可插拔的持久化后端
// （redisstore / gormstore 等），进程重启后自动恢复任务。
//
// 本包在 github.com/nzai/timewheel 的层级时间轮设计基础上扩展而来：
// 三层轮盘 + rounds 级联可表达任意时长的延迟，tick 补偿机制可处理系统休眠等
// 丢 tick 场景。
package timewheel

import (
	"time"
)

// TaskType 调度策略。
type TaskType int

const (
	// TaskOnce 延迟或绝对时间点执行一次。
	TaskOnce TaskType = iota
	// TaskPeriodic 周期执行，可通过 Count 限制总次数（0 表示无限）。
	TaskPeriodic
)

// String 返回任务类型描述。
func (t TaskType) String() string {
	switch t {
	case TaskOnce:
		return "once"
	case TaskPeriodic:
		return "periodic"
	default:
		return "unknown"
	}
}

// Task 是时间轮任务模型，也是持久化的数据单元。
// Value 需要可被 JSON 序列化，持久化后端会以 JSON 形式存取。
type Task struct {
	// Key 任务唯一标识，同 Key 新增视为更新。
	Key string `json:"key"`
	// Value 业务负载。
	Value any `json:"value,omitempty"`
	// Type 调度策略。
	Type TaskType `json:"type"`
	// Deadline 下一次触发的绝对时间。
	Deadline time.Time `json:"deadline"`
	// Interval 周期任务的间隔，仅 TaskPeriodic 有效。
	Interval time.Duration `json:"interval"`
	// Count 周期任务的总执行次数，0 表示无限。
	Count int `json:"count"`
	// Fired 已执行次数。
	Fired int `json:"fired"`
	// CreatedAt 创建时间。
	CreatedAt time.Time `json:"created_at"`
	// UpdatedAt 最近更新时间。
	UpdatedAt time.Time `json:"updated_at"`
}

// Clone 返回任务浅拷贝（Value 共享引用）。
func (t *Task) Clone() *Task {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

// finished 判断任务是否已经完成（一次性任务触发即完成；周期任务受 Count 限制）。
func (t *Task) finished() bool {
	if t.Type != TaskPeriodic || t.Interval <= 0 {
		return true
	}
	return t.Count > 0 && t.Fired >= t.Count
}

// periodicNext 周期任务在触发后计算下一次触发时间：以上次 Deadline 为基准顺延，
// 落后过多时（系统休眠、进程重启）直接快进到未来，不补发错过的次数。
func (t *Task) periodicNext(now time.Time) time.Time {
	next := t.Deadline.Add(t.Interval)
	for !next.After(now) {
		next = next.Add(t.Interval)
	}
	return next
}
