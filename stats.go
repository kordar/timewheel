package timewheel

import "time"

// Stats 是 TimeWheel 运行时快照，供监控面使用。
type Stats struct {
	TaskCount       int           `json:"task_count"`
	PersistQueueLen int           `json:"persist_queue_len"`
	PersistQueueCap int           `json:"persist_queue_cap"`
	HasStore        bool          `json:"has_store"`
	Stopped         bool          `json:"stopped"`
	Interval        time.Duration `json:"interval"`
	Slots           int           `json:"slots"`
	Layers          int           `json:"layers"`
}
