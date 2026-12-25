# timewheel

并发安全的层级时间轮任务调度库，在 [nzai/timewheel](https://github.com/nzai/timewheel) 的三层时间轮设计（秒/分/时自动级联、rounds 顺延、丢 tick 补偿）基础上扩展，支持：

- **延迟执行一次**：`Set(key, value, delay)`
- **绝对时间点执行一次**：`SetAt(key, value, at)`
- **周期执行**：`SetEvery(key, value, interval, count)`，`count=0` 无限执行、`count>0` 固定次数
- **任务管理**：新增/更新（同 key 覆盖）、`Move/MoveAt` 调整触发时间、`Remove/Delete` 移除
- **可插拔持久化**：实现 `Store` 接口即可接入；官方后端拆为独立模块 [timewheel-redis](https://github.com/kordar/timewheel-redis)（key 前缀隔离）与 [timewheel-gorm](https://github.com/kordar/timewheel-gorm)（key 哈希分表）；进程重启自动恢复任务。配置多实例见 [timewheel-starter](https://github.com/kordar/timewheel-starter)

## 安装

```bash
go get github.com/kordar/timewheel
```

## 快速开始

```go
package main

import (
    "fmt"
    "time"

    "github.com/kordar/timewheel"
)

func main() {
    // 基础刻度 1s，每层 60 槽，默认 3 层（秒/分/时）
    tw := timewheel.New(
        timewheel.WithInterval(time.Second),
        timewheel.WithSlots(60),
        timewheel.WithCallback(func(key string, value any) {
            fmt.Printf("triggered: %s -> %v\n", key, value)
        }),
    )
    defer tw.Stop()

    // 延迟 30 秒执行一次
    _ = tw.Set("order:1001", "close", 30*time.Second)

    // 明天 09:00 执行一次
    _ = tw.SetAt("report:daily", "summary", time.Now().AddDate(0, 0, 1).Truncate(24*time.Hour))

    // 每 10 秒执行一次，无限循环
    _ = tw.SetEvery("metrics:flush", "flush", 10*time.Second, 0)

    // 每 30 秒执行一次，最多 5 次
    _ = tw.SetEvery("retry:2001", "send", 30*time.Second, 5)

    select {}
}
```

## 使用教程

### 1. 延迟执行一次

```go
// 30s 后触发一次，之后自动结束
_ = tw.Set("key", value, 30*time.Second)

// 同 key 再次 Set 即为更新：覆盖旧任务，按新延迟重新调度
_ = tw.Set("key", newValue, 60*time.Second)

// delay <= 0 时立即触发并移除旧任务（兼容 nzai/timewheel 语义）
_ = tw.Set("key", value, 0)
```

### 2. 绝对时间点执行一次

```go
at := time.Date(2026, 12, 25, 0, 0, 0, 0, time.Local)
_ = tw.SetAt("gift:open", value, at)
// at 为过去时间或不足一个基础刻度时，在下一个刻度触发
```

### 3. 周期执行（无限或固定次数）

```go
// 无限周期：每 10s 触发一次，直到 Remove/Stop
_ = tw.SetEvery("poll", value, 10*time.Second, 0)

// 固定次数：每 30s 一次，共执行 3 次后自动结束并从存储中清理
_ = tw.SetEvery("retry", value, 30*time.Second, 3)
```

周期任务由引擎在触发后**内部重排**（基于上次触发时间 + interval 顺延），无需在回调里重新注册；系统休眠或进程重启期间错过的次数**不补发**，直接快进到下一个未来时间点。

### 4. 更新触发时间

```go
_ = tw.Set("task", value, 10*time.Minute)

// 保持任务策略不变，仅调整下一次触发时间
_ = tw.Move("task", 5*time.Minute)                        // 相对时间
_ = tw.MoveAt("task", time.Now().Add(2*time.Hour))       // 绝对时间点
// delay <= 0 时立即触发并移除任务；任务不存在返回错误
```

### 5. 移除与查询

```go
_ = tw.Remove("task")     // 移除（含持久化后端）
tw.Delete("task")         // 兼容 nzai/timewheel 的别名，忽略错误

// 监控只读
_ = tw.Keys()
tw.Range(func(task timewheel.Task) bool { return true })
stats := tw.Stats() // TaskCount / PersistQueueLen / HasStore ...
_ = tw.Store()      // 只读审计；写操作仍须走 Set/Move/Remove

task, ok := tw.Get("task") // 查询任务快照
n := tw.Len()              // 当前任务数

tw.FlushAll()              // 清空全部任务（含持久化后端）
```

### 6. 停止

```go
tw.Stop() // 幂等，可并发安全调用；停止前排空持久化队列
tw.Pause() // 暂停调度，可再次 Start；用于集群主备切换
tw.Start() // WithAutoStart(false) 或 Pause 之后启动 / 恢复
```

停止后新增任务返回 `timewheel.ErrStopped`，内存中未触发的任务被丢弃（持久化后端中的记录保留，供下次启动恢复）。`New` 默认立即启动；`WithAutoStart(false)` 只构造不调度。

### 7. 回调（Callback）

通过 `WithCallback(fn func(key string, value any))` 设置统一触发回调，每个任务到期时各调用一次：

```go
tw := timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(func(key string, value any) {
        defer func() {
            if r := recover(); r != nil {
                log.Printf("timewheel callback panic: key=%s err=%v", key, r)
            }
        }()
        handle(key, value)
    }),
)
```

回调的执行语义：

| 特性 | 说明 |
|---|---|
| **异步执行** | 回调在**独立 goroutine** 中执行，不阻塞时间轮调度；回调耗时长不会延迟其他任务的触发 |
| **并发无序** | 多个任务（含同一周期任务的连续多次触发）的回调**并发执行、无顺序保证**，回调内部需自行保证线程安全 |
| **不影响调度** | 周期任务的下一次调度由引擎**内部重排**，与回调是否执行完成、是否成功无关；回调失败不会重试 |
| **panic 隔离需自理** | 回调 panic 会**直接终止进程**，建议如示例在回调内 `defer recover()`，或只做轻量投递 |
| **持久化错误不进回调** | 持久化失败不会调用回调，请用 `WithErrorHandler` 单独上报；两者职责分离 |
| **可不设置** | 未设置回调时任务照常调度、照常持久化并在到期后移除，只是触发时无业务动作 |

最佳实践：回调应保持**轻量、幂等**（恢复场景下过期一次性任务会补触发一次，属 at-least-once 语义），耗时业务建议在回调内投递到队列/线程池异步处理，避免高峰期 goroutine 无界增长。

#### value 与 callback 的关系

`value` 与 `callback` 是任务触发的"**数据**"与"**行为**"两端，二者**解耦**：

- **value 是随任务存储的数据**：`Set/SetAt/SetEvery` 时与 key、deadline 一起写入时间轮（配置 Store 时同步落库），时间轮本身不解释其内容，只负责在到期时**原样交给** callback。
- **callback 是统一入口**：整个时间轮只有**一个**全局回调（`WithCallback` 设置），所有任务到期都调用它，签名为 `func(key string, value any)`。时间轮不做按 key/类型的分发，**在回调内根据 key 或 value 的类型自行分发**到具体业务逻辑：

  ```go
  timewheel.WithCallback(func(key string, value any) {
      switch v := value.(type) {
      case CloseOrder: // value 就是 Set 时传入的负载
          closeOrder(v)
      default:
          // 简单值 / 恢复后的通用 JSON（map[string]any 等）
          log.Printf("triggered %s -> %v", key, v)
      }
  })

  tw.Set("order:1001", CloseOrder{ID: 1001}, 30*time.Second)
  ```

- **每次触发的传参规则**：
  - 纯内存运行时，callback 收到的就是 `Set` 时传入的**同一个引用**（未做任何拷贝/编码）；
  - 配置 Store 且经历**重启恢复**后，value 经过了 JSON 序列化/反序列化，callback 收到的是**通用 JSON 类型**（结构体变为 `map[string]any`，数字变为 `float64`），需要强类型请在回调内断言或按 key 自行解码；
  - 周期任务每次触发传入的是**同一个 value**（同一引用或同一份恢复后的数据），不会随触发次数变化。
- **生命周期独立**：value 的存取由时间轮与 Store 负责，callback 只在到期瞬间拿到它；callback 是否执行、是否成功，不影响 value 的存储与任务的后续调度。

#### 具名回调与分发（Named Callbacks）

除全局回调外，可为 tw 注册**具名回调**，并通过 value 携带路由信息，在全局回调中分发执行：

```go
// 1. 统一回调接口（含函数适配器）
//    type Callback interface { Call(key string, value any) }
//    type CallbackFunc func(key string, value any)

var tw *timewheel.TimeWheel
tw = timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(func(key string, value any) {
        // 3. 全局回调中分发：通过 value 获取当前 tw 注册的具名回调，
        //    将 value 中的实际数据提交给该回调执行，之后结束全局回调
        if tw.Dispatch(key, value) {
            return // 已分发给具名回调，结束外部的全局 callback
        }
        // value 未实现 CallbackValue 或回调未注册：兜底处理
        log.Printf("unhandled task: %s -> %v", key, value)
    }),
)
defer tw.Stop()

// 2. 在 tw 上注册具名回调（同名覆盖）
_ = tw.SetCallbackFunc("order:close", func(key string, value any) {
    closeOrder(value.(int)) // value 为实际数据 1001
})
// 或实现 Callback 接口：tw.SetCallback("order:close", myCallback)

// 4. value 使用 NamedValue 包装：Name=回调名，Data=实际数据
_ = tw.Set("order:1001", timewheel.NamedValue{Name: "order:close", Data: 1001}, 30*time.Second)
```

相关 API：

| API | 说明 |
|---|---|
| `tw.SetCallback(name, cb Callback)` | 注册/更新具名回调，同名覆盖；空名/nil 报错 |
| `tw.SetCallbackFunc(name, fn)` | 函数形式注册 |
| `tw.RemoveCallback(name)` | 移除具名回调，未注册为空操作 |
| `tw.CallbackOf(name)` | 查询具名回调，未注册返回 nil |
| `tw.Dispatch(key, value)` | 分发器：value 实现 `CallbackValue` 且回调已注册时执行并返回 `true`，否则返回 `false` |

路由约定：value 实现 `CallbackValue` 接口（`CallbackName() string` + `CallbackData() any`），库提供默认实现 `NamedValue{Name, Data}`。`Dispatch` 在全局回调的 goroutine 内**同步执行**，不额外创建 goroutine。

> **持久化注意**：`NamedValue` 经持久化恢复后会退化为通用 JSON（`map[string]any`），不再满足 `CallbackValue` 接口，恢复的任务触发时会走全局回调兜底分支。需要恢复后仍可分发时，请在全局回调兜底分支中按 key 前缀自行路由，或恢复时重建任务。

## 持久化

实现 `timewheel.Store` 接口即可插拔接入任意后端：

```go
type Store interface {
    Save(ctx context.Context, task *Task) error   // upsert
    Remove(ctx context.Context, key string) error
    Load(ctx context.Context) ([]*Task, error)    // 启动恢复时调用
}

// 可选查询面（管理/审计）：redis / gorm 实现
type Querier interface {
    Get(ctx context.Context, key string) (*Task, bool, error)
    Query(ctx context.Context, filter QueryFilter) (QueryResult, error)
}
```

配置 Store 后：任务的增删改与周期任务的执行进度会**异步落库**（不阻塞调度，错误经 `WithErrorHandler` 上报），`New` 时自动从 Store 恢复：

- 已过期的一次性任务：立即补触发一次（at-least-once）
- 未到期任务：重新入轮
- 周期任务：快进到下一个未来时间点继续执行
- 已完成的周期任务：清理存储

> 注意：`Task.Value` 需可 JSON 序列化；从存储恢复后 `Value` 为 JSON 反序列化结果（如原结构体会变为 `map[string]any`），需要强类型请在业务侧断言或用 JSON 编解码。

### Redis 后端

通过 **key 前缀划分命名空间**，不同业务/实例天然隔离，`Load` 只扫描本前缀：

```go
import (
    "github.com/kordar/timewheel"
    timewheelredis "github.com/kordar/timewheel-redis"
    "github.com/redis/go-redis/v9"
)

rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
store, err := timewheelredis.New(rdb, timewheelredis.WithPrefix("timewheel:orders:"))
if err != nil {
    panic(err)
}

tw := timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(onFire),
    timewheel.WithStore(store),                      // 配置后自动持久化 + 启动恢复
    timewheel.WithErrorHandler(func(err error) {     // 持久化错误上报
        log.Printf("timewheel persist: %v", err)
    }),
)
defer tw.Stop()
```

数据形态：`SET timewheel:orders:{taskKey} <task JSON>`，任务结束后自动删除。

### GORM 后端（分表）

按 `task_key` 的 **FNV-1a 哈希取模**分表，将任务分散到 `timewheel_task_0 ~ timewheel_task_{n-1}` 多张物理表：单 key 读写只命中一张表，`Load` 时合并全部分表。

```go
import (
    "github.com/kordar/timewheel"
    timewheelgorm "github.com/kordar/timewheel-gorm"
    "gorm.io/driver/mysql"
    "gorm.io/gorm"
)

db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})

store, err := timewheelgorm.New(db,
    timewheelgorm.WithTable("timewheel_task"), // 分表前缀，默认 timewheel_task
    timewheelgorm.WithShards(16),               // 分表数量，默认 8；shards=1 时不分表
)
if err != nil {
    panic(err)
}
if err := store.AutoMigrate(); err != nil { // 创建/更新全部分表
    panic(err)
}

tw := timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(onFire),
    timewheel.WithStore(store),
)
defer tw.Stop()

// 运维排查：查看某个 key 落在哪张分表
table := store.ShardTable("order:1001") // e.g. timewheel_task_7
```

> 注意：分表数量建表后**不可变更**（路由由 `hash(key) % shards` 决定），扩缩分表需先迁移数据。

表结构（每张分表相同）：

| 列 | 类型 | 说明 |
|---|---|---|
| `task_key` | varchar(128) PK | 任务标识 |
| `type` | int | 0=once, 1=periodic |
| `value` | mediumtext | 业务负载 JSON |
| `deadline` | datetime (index) | 下次触发时间 |
| `interval` | bigint | 周期（纳秒） |
| `count` / `fired` | int | 总次数 / 已执行次数 |
| `created_at` / `updated_at` | datetime | 时间戳 |

## 配置项

| Option | 默认值 | 说明 |
|---|---|---|
| `WithInterval` | `1s` | 基础刻度（精度）与 tick 间隔 |
| `WithSlots` | `60` | 每层槽位，层级覆盖范围 = interval × slots^layer |
| `WithLayers` | `3` | 层数（如 1s×60 → 秒/分/时） |
| `WithCallback` | 无 | 触发回调，独立 goroutine 异步执行 |
| `WithStore` | `NoopStore` | 持久化后端，配置后启动时自动恢复 |
| `WithErrorHandler` | 忽略 | 持久化错误回调 |
| `WithPersistTimeout` | `3s` | 单次持久化操作超时 |

## 稳定性（v0.1）

当前为 **0.x 早期发布**，适合：

- 单进程内存调度（短延迟、幂等回调）
- 可选 Redis/GORM 持久化作为**尽力恢复**，需保证同一前缀/表组仅一个写者

尚不承诺：多副本 HA、持久化 SLA、精确外层长延迟上界、Stop 时回调排空。

## 注意事项

1. **精度**：触发精度为基础刻度（`WithInterval`），`SetAt` 的绝对时间点会对齐到下一个刻度。
2. **回调并发**：回调在独立 goroutine 中执行，高吞吐场景请在业务侧做限流/排队；`Stop` 不等待进行中的回调结束。
3. **单实例调度**：同一任务的调度发生在单个 `TimeWheel` 实例内；多实例部署时请确保同一批任务（同一前缀/同一组分表）只由一个实例调度，否则会重复触发。
4. **周期不补发**：休眠/重启错过的周期次数不补发，恢复后快进到下一个未来时间点。
5. **持久化**：异步落库失败仅经 `WithErrorHandler` 上报（默认忽略），无内置重试；一次性任务崩溃后恢复可能再触发一次（at-least-once）。
6. **兼容性**：`NewTimeWheel(interval, slots, callback)` + `Set/Delete/Move/FlushAll/Stop` 保持与 nzai/timewheel 相同的语义，可作为直接替换（新增方法签名返回 `error`）。

## 致谢

核心时间轮算法（层级级联、rounds、丢 tick 补偿）源自 [nzai/timewheel](https://github.com/nzai/timewheel)。

## License

MIT
