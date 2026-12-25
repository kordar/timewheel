package timewheel

import (
	"context"
	"fmt"
	"time"
)

const (
	defaultPersistQueueSize = 4096
	defaultPersistTimeout   = 3 * time.Second
)

// persistOp 描述一次持久化操作。
type persistOp struct {
	remove bool
	task   *Task
	done   chan struct{}
}

// enqueue 以非阻塞方式将操作放入持久化队列。
// 通过 persistLock 与 Stop 串行化，避免向已关闭的 channel 发送。
// 队列满时阻塞调用方（背压），保证不静默丢弃持久化事件。
// 调用方需持有 tw.mu（或保证任务状态不再变化），入队的是任务快照。
func (tw *TimeWheel) enqueue(op persistOp) {
	if tw.store == nil {
		return
	}
	tw.persistLock.Lock()
	defer tw.persistLock.Unlock()
	if tw.stopped.Load() {
		return
	}
	tw.persistCh <- op
}

// persistSave 入队一次任务保存（快照）。
func (tw *TimeWheel) persistSave(task *Task) {
	if tw.store == nil {
		return
	}
	tw.enqueue(persistOp{task: task.Clone()})
}

// persistRemove 入队一次任务删除。
func (tw *TimeWheel) persistRemove(key string) {
	if tw.store == nil {
		return
	}
	tw.enqueue(persistOp{remove: true, task: &Task{Key: key}})
}

// persistFlush 等待已入队的持久化操作写完。Pause 后 Start/Recover 依赖 Store 里仍有任务。
func (tw *TimeWheel) persistFlush() {
	if tw.store == nil || tw.persistCh == nil {
		return
	}
	done := make(chan struct{})
	tw.persistLock.Lock()
	if tw.stopped.Load() {
		tw.persistLock.Unlock()
		return
	}
	tw.persistCh <- persistOp{done: done}
	tw.persistLock.Unlock()
	<-done
}

// runPersist 是持久化 worker：串行消费队列，将任务写入 Store。
// Stop 时由 Close 逻辑关闭 persistCh，worker 排空队列后退出。
func (tw *TimeWheel) runPersist() {
	defer tw.persistWG.Done()
	for op := range tw.persistCh {
		if op.done != nil {
			close(op.done)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), tw.persistTimeout)
		var err error
		if op.remove {
			err = tw.store.Remove(ctx, op.task.Key)
		} else {
			err = tw.store.Save(ctx, op.task)
		}
		cancel()
		if err != nil {
			tw.reportError(fmt.Errorf("timewheel: persist %s key %q: %w", opLabel(op), op.task.Key, err))
		}
	}
}

func opLabel(op persistOp) string {
	if op.remove {
		return "remove"
	}
	if op.done != nil {
		return "flush"
	}
	return "save"
}

func (tw *TimeWheel) reportError(err error) {
	if tw.errorHandler != nil {
		tw.errorHandler(err)
	}
}
