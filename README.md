# RabbitMQ Go 示例项目

基于 Go 的 RabbitMQ 客户端实现，支持多种消息模式。

## 消息模式

RabbitMQ 支持四种主要消息模式：

| 模式 | 交换机类型 | 说明 | 路由键匹配 |
|------|-----------|------|-----------|
| **Direct** | direct | 点对点，精确匹配 | 精确匹配一个路由键 |
| **Fanout** | fanout | 发布订阅，广播 | 忽略路由键，发送给所有队列 |
| **Topic** | topic | 主题路由，模式匹配 | `*` 匹配一个词，`#` 匹配零个或多个词 |
| **Delay** | direct + DLX | 延迟消息 | TTL + 死信队列实现延迟 |

## 项目结构

```
rabbitmq/
├── cmd/
│   ├── direct/                  # Direct 模式示例
│   │   ├── publisher/           # 生产者
│   │   └── consumer/            # 消费者
│   ├── fanout/                  # Fanout 模式示例 (发布订阅)
│   │   ├── publisher/           # 发布者
│   │   ├── subscriber1/         # 订阅者 1
│   │   └── subscriber2/         # 订阅者 2
│   ├── topic/                   # Topic 模式示例
│   │   ├── publisher/           # 生产者
│   │   └── subscriber/          # 消费者
│   └── delay/                   # 延迟消息示例
│       ├── publisher/           # 生产者
│       └── consumer/            # 消费者
├── patterns/                    # 各模式的核心实现
│   ├── direct.go                # Direct 模式
│   ├── fanout.go                # Fanout 模式
│   ├── topic.go                 # Topic 模式
│   └── delay.go                 # 延迟消息模式
├── rmq/
│   └── connection.go            # RabbitMQ 连接管理
├── config/
│   └── config.go                # 配置加载
├── config.yaml                  # 配置文件
└── go.mod
```

## 模式详解

### 1. Direct 模式

**特点**：点对点通信，精确匹配路由键。一个消息只能被一个队列接收。

**架构**：
```
┌──────────┐                    ┌──────────┐
│ Producer │── routingKey ───► │ direct.  │──► direct.demo.queue
└──────────┘                    │ demo.    │
                                │ exchange │
                                └──────────┘
```

**使用场景**：任务分配、单一消费者场景

**配置**：
- 交换机：`direct.demo.exchange` (direct)
- 队列：`direct.demo.queue`
- 路由键：`direct.routing.key`

**运行**：
```bash
# 终端 1 - 启动消费者
go run cmd/direct/consumer/main.go

# 终端 2 - 启动生产者
go run cmd/direct/publisher/main.go
```

### 2. Fanout 模式 (发布订阅)

**特点**：广播模式，忽略路由键。消息发送给所有绑定的队列，每个订阅者都能收到完整的消息。

**架构**：
```
┌──────────┐                    ┌─────────────┐
│Producer │─── (无路由键) ───► │  fanout.    │
└──────────┘                    │  exchange   │
                                └─────────────┘
                                      │
                    ┌─────────────────┼─────────────────┐
                    ▼                                    ▼
           ┌────────────────┐                  ┌────────────────┐
           │ subscriber1    │                  │ subscriber2    │
           │ queue          │                  │ queue          │
           └────────────────┘                  └────────────────┘
```

**使用场景**：通知系统、事件广播、多消费者并行处理

**配置**：
- 交换机：`fanout.demo.exchange` (fanout)

**运行**：
```bash
# 终端 1 - 启动订阅者 1
go run cmd/fanout/subscriber1/main.go

# 终端 2 - 启动订阅者 2
go run cmd/fanout/subscriber2/main.go

# 终端 3 - 启动发布者
go run cmd/fanout/publisher/main.go
```

### 3. Topic 模式

**特点**：主题路由，根据路由键模式匹配发送消息。

**路由键规则**：
- `*` (星号)：匹配一个单词（用 `.` 分隔）
- `#` (井号)：匹配零个或多个单词

**例如**：
- `user.*` 匹配 `user.create`、`user.update`、`user.delete`
- `#.order` 匹配 `order.create`、`user.order.create`

**架构**：
```
┌──────────┐                    ┌──────────┐
│ Producer │── user.create ──► │ lhb.     │
└──────────┘                    │ topic    │
                                └──────────┘
                                      │
                                      ▼
                              ┌────────────┐
                              │ topic.     │
                              │ queue      │
                              │ routing:   │
                              │ user.*     │
                              └────────────┘
```

**使用场景**：灵活的消息路由、日志分类处理

**配置**：
- 交换机：`topic.demo.exchange` (topic)
- 队列：`topic.demo.queue`
- 路由键：`user.*`

**运行**：
```bash
# 终端 1 - 启动消费者
go run cmd/topic/subscriber/main.go

# 终端 2 - 启动生产者
go run cmd/topic/publisher/main.go
```

### 4. Delay 模式

**特点**：消息发送后等待指定时间才被消费。通过 TTL + 死信交换机实现。

**架构**：
```
┌──────────┐                    ┌──────────┐
│ Producer │ ── delayMs ─────► │ delay.    │
└──────────┘                    │ entry.    │
                                │ direct    │
                                └──────────┘
                                      │
                                      ▼ (TTL 倒计时)
                                ┌──────────┐
                                │ delay.    │
                                │ wait.     │ (x-dead-letter-exchange
                                │ queue     │  = delay.dead.direct)
                                └──────────┘
                                      │
                                      ▼ (TTL 过期)
                                ┌──────────┐
                                │ delay.    │
                                │ dead.     │
                                │ direct    │
                                └──────────┘
                                      │
                                      ▼
                                ┌──────────┐
                                │ delay.   │──► 消费者处理
                                │ do.      │
                                │ queue    │
                                └──────────┘
```

**使用场景**：延迟任务、定时任务、延时调度

**配置**：
- 延时入口交换机：`delay.entry.exchange` (direct)
- 延时队列：`delay.wait.queue` (带 TTL)
- 死信交换机：`delay.dlx.exchange` (direct)
- 延时处理队列：`delay.process.queue`

**运行**：
```bash
# 终端 1 - 启动消费者
go run cmd/delay/consumer/main.go

# 终端 2 - 启动生产者
go run cmd/delay/publisher/main.go
```

## 配置说明

所有配置在 `config.yaml` 中管理，按模式分类：

```yaml
RabbitMQ:
  url: "amqp://lhb:123456@172.28.47.233:5672/"

  direct:
    exchange: "direct.demo.exchange"
    queue: "direct.demo.queue"
    routingKey: "direct.routing.key"

  fanout:
    exchange: "fanout.demo.exchange"

  topic:
    exchange: "topic.demo.exchange"
    routingKey: "user.*"

  delay:
    exchange: "delay.entry.exchange"
    queue: "delay.wait.queue"
    routingKey: "delay.entry.routing"
    dlxExchange: "delay.dlx.exchange"
    dlxQueue: "delay.process.queue"
    dlxRoutingKey: "delay.dlx.routing"
```

## 快速开始

### 1. 安装依赖

```bash
cd rabbitmq
go mod tidy
```

### 2. 配置 RabbitMQ

修改 `config.yaml` 中的连接信息。

### 3. 运行示例

```bash
# Direct 模式
go run cmd/direct/publisher/main.go &
go run cmd/direct/consumer/main.go

# Fanout 模式 (发布订阅)
go run cmd/fanout/publisher/main.go &
go run cmd/fanout/subscriber1/main.go &
go run cmd/fanout/subscriber2/main.go

# Topic 模式
go run cmd/topic/publisher/main.go &
go run cmd/topic/subscriber/main.go

# Delay 模式
go run cmd/delay/publisher/main.go &
go run cmd/delay/consumer/main.go
```

## 面试要点

1. **Direct vs Fanout vs Topic**：
   - Direct：精确匹配，最简单
   - Fanout：广播，所有消费者都能收到
   - Topic：模式匹配，最灵活

2. **消息确认机制**：生产者使用 `publisher confirms` 确认消息是否成功持久化

3. **消息持久化**：三要素 - Exchange durable、Queue durable、Message Persistent

4. **延迟消息**：TTL + 死信交换机实现（无需插件）
