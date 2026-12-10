package timewheel

import (
	"context"
	"time"
)

// Store 是可插拔的持久化接口。实现方负责任务数据的存取与隔离：
//
//   - timewheel-redis：通过 key 前缀划分命名空间，天然实现数据隔离；
//   - timewheel-gorm：通过 task_key 哈希分表，将任务分散到多张物理表。
//
// Save 为 upsert 语义；Load 在时间轮启动恢复时调用一次。
// 实现应保证并发安全（时间轮侧会由单一 worker 串行调用，但实现方
// 不应假设自己是唯一调用方）。
type Store interface {
	// Save 保存或更新任务。
	Save(ctx context.Context, task *Task) error
	// Remove 删除任务，任务不存在时不应报错。
	Remove(ctx context.Context, key string) error
	// Load 加载全部任务，用于重启恢复。
	Load(ctx context.Context) ([]*Task, error)
}

// QueryFilter 描述 Store 只读查询条件（管理面用）。
// 写操作仍应走 TimeWheel.Set/Move/Remove，禁止只改 Store。
type QueryFilter struct {
	Prefix       string
	KeyContains  string
	DeadlineFrom time.Time
	DeadlineTo   time.Time
	Offset       int
	Limit        int // 0 表示默认 50；上限由实现方裁剪
}

// QueryResult 是 Query 的分页结果。
type QueryResult struct {
	Tasks []*Task
	Total int // 匹配总数；无法廉价计数时可为 -1
}

// Querier 是可选的 Store 查询能力（admin 监控 / 审计对照）。
type Querier interface {
	Get(ctx context.Context, key string) (*Task, bool, error)
	Query(ctx context.Context, filter QueryFilter) (QueryResult, error)
}

// NoopStore 是不落盘的空实现，也是不配置 Store 时的默认行为。
type NoopStore struct{}

var _ Store = NoopStore{}
var _ Querier = NoopStore{}

// Save 什么都不做。
func (NoopStore) Save(context.Context, *Task) error { return nil }

// Remove 什么都不做。
func (NoopStore) Remove(context.Context, string) error { return nil }

// Load 返回空列表。
func (NoopStore) Load(context.Context) ([]*Task, error) { return nil, nil }

// Get 始终未命中。
func (NoopStore) Get(context.Context, string) (*Task, bool, error) { return nil, false, nil }

// Query 返回空结果。
func (NoopStore) Query(context.Context, QueryFilter) (QueryResult, error) {
	return QueryResult{Tasks: nil, Total: 0}, nil
}

// NormalizeQueryLimit 将 Limit 规范到 [1, max]。
func NormalizeQueryLimit(limit, max int) int {
	if max <= 0 {
		max = 500
	}
	if limit <= 0 {
		return 50
	}
	if limit > max {
		return max
	}
	return limit
}
