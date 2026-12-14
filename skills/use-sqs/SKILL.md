---
name: use-sqs
description: "当需要用 use-sqs 收发 AWS SQS 消息、监听队列、发布 SNS/FIFO 消息，或排查消息格式、确认删除、重试与兼容端点问题时使用；覆盖 SQSStore、SQSListener、SNSPublisher、useSQS、useSQSListener 和 useSNS 的真实 API 与常见坑。"
---

<!-- 可复用模板：保留下面 10 个二级标题，替换包名、版本、API 事实与示例即可。 -->

# use-sqs

基准版本：**use-sqs 0.2.1**（发布 commit `88b5ff7`，tag `0.2.1`，2026-12-14）。Python 下限 **3.11**。
本文件以仓库 `src/`、`pyproject.toml`、README 和 `tests/` 为准；仓库 README 只包含包名，没有完整用法。示例只构造客户端、校验参数或注入测试替身，不访问真实云服务。

## When to use / When not to use

**适合使用：**

- 需要向 AWS SQS 标准或 FIFO 队列发送字符串、字节或可 JSON 序列化的 dict。
- 需要在后台线程持续消费队列，并把 `boto3` Message 对象交给业务回调。
- 需要向 AWS SNS 主题发布消息，包括 `.fifo` 主题的 group/deduplication 参数。
- 希望同一构造参数同时适配 SQS 和 SNS，并支持 `endpoint_url` 指向本地或兼容服务。

**不适合使用：**

- 需要异步 API、事件循环友好的消费者或并发 worker 池：当前实现全部同步，消费者运行在 `threading.Thread`。
- 需要内置死信队列配置、消息反序列化、幂等业务处理或 exactly-once 语义：库只封装 `boto3` 基础操作。
- 需要原生阿里云 MNS/云消息队列：包运行时是 `boto3`，配置项使用 AWS 名称；只有暴露 AWS SQS/SNS 兼容 API 的 `endpoint_url` 才可能工作，包本身没有阿里云适配层。
- 需要批量发送、批量接收便捷 API 或消费指标：当前只直接透传单次 `send_message`/`receive_messages`，没有高层批量封装。

## Install & prerequisites

```bash
pip install use-sqs
```

运行时依赖：

| 依赖 | 用途 |
| --- | --- |
| `boto3>=1.37.38` | 创建 SQS resource 和 SNS client，执行云 API |
| `typing-extensions>=4.1.0` | 类型支持 |
| Python | 仓库当前要求 `>=3.11` |

前置条件：

- SQS 凭据可显式传 `aws_access_key_id` / `aws_secret_access_key`，或使用 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 环境变量；region 默认依次来自参数、`AWS_REGION`、`us-east-1`。
- 队列自动创建需要账号有 `GetQueueUrl`、`CreateQueue` 等权限；FIFO 队列名必须以 `.fifo` 结尾。
- 本地验证可用 `endpoint_url` 指向兼容服务；本技能的网络行为均用 `unittest.mock` 测试替身验证，不要求真实云账号。

## Quick start

```python
# file: quickstart.py
from unittest.mock import MagicMock, patch

from use_sqs import SQSStore


test_secret = "test" + "-secret"


def main() -> None:
    store = SQSStore(
        region_name="us-east-1",
        aws_access_key_id="test-key",
        aws_secret_access_key=test_secret,
        endpoint_url="http://127.0.0.1:4566",
    )

    fake_resource = MagicMock()
    fake_queue = fake_resource.get_queue_by_name.return_value
    with patch("use_sqs.use_sqs.boto3.resource", return_value=fake_resource):
        store.declare_queue("orders", auto_create=True)
        result = store.send("orders", {"id": 1, "event": "created"})

    print(result)
    print(fake_queue.send_message.call_args.kwargs["MessageBody"])


main()
```

预期输出：

- 第一行是 `{'id': 1, 'event': 'created'}`；`send()` 返回原始入参。
- 第二行是 `{"id": 1, "event": "created"}`；dict 会被 `json.dumps` 成 JSON 字符串。

`SQSStore` 构造是同步且懒连接；`boto3.resource("sqs", ...)` 在首次访问 `store.client` 或 `declare_queue()` 时才创建。示例里的 patch 只替代当前进程中的 `boto3.resource`，不会发起网络请求。

## Decorator

本包的装饰器语义是**监听器注册**，注册后会立刻启动后台线程。两种入口等价：

```python
store.listener(queue_name, no_ack=False, **kwargs)
useSQSListener(store, queue_name=..., no_ack=False, **kwargs)
```

- 被装饰函数不能继续当普通函数调用；装饰表达式返回一个 daemon `threading.Thread`。
- 线程进入 `start_consuming(queue_name, callback, prefetch=1, wait_time=20, no_ack=False, **kwargs)`。
- 回调参数是 `boto3` SQS Message 对象。`start_consuming` 内部会尝试解析 body，但解析结果没有传给回调。
- `no_ack=True` 表示回调正常返回后自动 `message.delete()`；默认 `False` 不自动删除，可由回调显式调用 `message.delete()`。
- 回调抛异常会被记录，消息不会被自动删除；消费循环继续。
- `SQSStore.shutdown()` 设置停止标记并清空客户端/队列缓存；当前调用不会返回或 join 线程。

```python
# file: listener_registration.py
from unittest.mock import patch

from use_sqs import SQSStore, useSQSListener

store = SQSStore(region_name="us-east-1")

with patch.object(store, "start_consuming") as start_consuming:
    @useSQSListener(store, queue_name="orders.fifo", no_ack=True)
    def handle_message(message):
        return message

    worker = handle_message
    worker.join(timeout=2)

print(type(worker).__name__, worker.daemon)
print(start_consuming.call_args)
```

预期输出：

- 第一行是 `Thread True`。
- 第二行是 `call('orders.fifo', <function handle_message ...>, no_ack=True)`；说明注册时已开始消费且 `no_ack=True`。

这个示例 patch 掉消费循环，因此只验证注册协议和线程生命周期，不访问 SQS。

## FastAPI

use-sqs 没有 FastAPI 集成层。应用集成要自己管理后台线程生命周期：启动时注册 listener，退出时 `shutdown()` 并 join 线程。不要在模块导入时无条件启动消费者，否则导入应用也会启动线程。

```python
# file: application_lifecycle.py
import asyncio
from contextlib import asynccontextmanager
from unittest.mock import patch

from use_sqs import SQSStore, useSQSListener


store = SQSStore(region_name="us-east-1")


@asynccontextmanager
async def lifespan(app):
    @useSQSListener(store, queue_name="orders", no_ack=False)
    def handle_message(message):
        message.delete()

    worker = handle_message
    try:
        yield
    finally:
        store.shutdown()
        worker.join(timeout=25)


class FakeApp:
    pass


async def check_lifecycle() -> None:
    with patch.object(store, "start_consuming") as start_consuming:
        async with lifespan(FakeApp()):
            pass


asyncio.run(check_lifecycle())
```

真实 FastAPI 用法是把 `FastAPI(lifespan=lifespan)` 换成上面示例里的 `FakeApp`，并删掉 `patch.object`。`wait_time` 默认 20 秒，`shutdown()` 后线程最多再消费一次并空轮询一秒；`join(timeout=25)` 给它退出窗口。把 `store.send(...)` 放进路由即可发布任务；路由返回不表示消息已被后台回调成功处理。

## Backend choices

use-sqs 不是可替换的多后端缓存/队列框架；这里的 resource choice 是“SQS 还是 SNS”。

| 场景 | 选择 | 行为 |
| --- | --- | --- |
| 任务队列、一次或多次消费、重试可见性控制 | `SQSStore` / `useSQS` | `send()` 返回原始消息；`receive_messages()` 返回 Message 列表。 |
| 按业务顺序消费 | SQS FIFO 队列，名称以 `.fifo` 结尾 | 自动创建时加 `FifoQueue=true` 和 `ContentBasedDeduplication=true`；同一 group 顺序由 SQS 保证。 |
| 事件广播、一个发布方通知多个订阅方 | `SNSPublisher` / `useSNS` | `publish()` 返回 AWS 响应 dict，不做队列消费。 |
| FIFO 事件去重 | SNS `.fifo` ARN | 未传 `message_deduplication_id` 时每次生成随机 UUID，因此相同 payload 不会因内容相同而被去重。 |
| 本地/私有兼容服务 | 两个类都传 `endpoint_url` | 参数原样传给 `boto3`；包不会校验该服务兼容性。 |

不要把 SQS queue name 与 SNS topic ARN 混用：`SQSStore.send()` 的队列名决定 FIFO 参数，`SNSPublisher.publish()` 的 topic ARN 决定 FIFO 参数。

```python
# file: sns_fifo_format.py
from unittest.mock import MagicMock, patch

from use_sqs import useSNS


test_secret = "test" + "-secret"
publisher = useSNS(
    region_name="us-east-1",
    aws_access_key_id="test-key",
    aws_secret_access_key=test_secret,
)
fake_client = MagicMock()
fake_client.publish.return_value = {"MessageId": "test-id"}

with patch("use_sqs.use_sns.boto3.client", return_value=fake_client):
    response = publisher.publish(
        "arn:aws:sns:us-east-1:123456789012:orders.fifo",
        {"id": 1, "event": "created"},
        message_group_id="group-1",
    )

call_kwargs = fake_client.publish.call_args.kwargs
print(response)
print(call_kwargs["Message"])
print(call_kwargs["MessageGroupId"], call_kwargs["MessageDeduplicationId"])
```

预期输出：

- 第一行是 `{'MessageId': 'test-id'}`；真实 `publish()` 返回 AWS 响应 dict。
- 第二行是 `{"id": 1, "event": "created"}`。
- 第三行的 group id 是 `group-1`；deduplication id 是随机 UUID，每次运行不同。

## Configuration matrix

| 入口 | 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `SQSStore(...)` / `SNSPublisher(...)` | `region_name` | `AWS_REGION`，否则 `"us-east-1"` | 显式参数优先。 |
| 同上 | `aws_access_key_id` | `AWS_ACCESS_KEY_ID` | 可为 `None`，交给 boto3 默认凭据链。 |
| 同上 | `aws_secret_access_key` | `AWS_SECRET_ACCESS_KEY` | 可为 `None`，交给 boto3 默认凭据链。 |
| 同上 | `endpoint_url` | `None` | 不传时使用 AWS SDK 默认 endpoint；传入时原样传给 boto3。 |
| 同上 | 其余 `**kwargs` | 空 | 原样合并进 boto3 参数，可覆盖前面同名值。 |
| `store.declare_queue()` | `queue_name` / `attributes` / `auto_create` | 无 / `None` / `True` | 同名队列缓存在实例内；`False` 且队列不存在时抛异常。 |
| `store.send()` | `message` | 必填 | `str` 原样；`bytes` 按 UTF-8 解码；`dict` 转 JSON；其他类型 `str()`。 |
| `store.send()` | `message_attributes` | `None` | 映射为 `MessageAttributes`；每个属性必须含 `DataType`。 |
| `store.send()` | `message_system_attributes` | `None` | 映射为 `MessageSystemAttributes`；每个属性必须含 `DataType`。 |
| `store.send()` | `message_group_id` / `message_deduplication_id` | `None` | 仅 `.fifo` 队列保留；标准队列移除并 warning。 |
| `store.send()` | `delay_seconds` / `DelaySeconds` | `None` | 忽略并 warning；当前包不支持单条消息延迟。 |
| `store.start_consuming()` | `prefetch` / `wait_time` / `no_ack` | `1` / `20` / `False` | 映射为 `MaxNumberOfMessages` 和 `WaitTimeSeconds`。 |
| `store.receive_messages()` | `max_number_of_messages` / `wait_time_seconds` / `no_ack` | `1` / `0` / `False` | `no_ack` 接收但没有实际效果，删除仍由调用方处理。 |
| `store.get_message_counts()` | `queue_name` | 必填 | 读取 `ApproximateNumberOfMessages`；异常记录后返回 `0`。 |
| `store.flush_queue()` | `queue_name` | 必填 | 反复接收并删除消息，直到本次接收不到；不配置等待时间。 |
| `store.delete_queue()` | `queue_name` | 必填 | 用 `auto_create=False` 获取现有队列后删除；失败记录并重新抛出。 |
| `SNSPublisher.publish()` | `message` | 必填 | 编码规则与 `SQSStore.send()` 相同；SNS 限制由服务端判断。 |
| `SNSPublisher.publish()` | `message_group_id` / `message_deduplication_id` | `None` | 仅 ARN 含 `.fifo` 时保留；否则移除并 warning。 |

额外规则：

- SQS FIFO 检测只看队列名是否以 `.fifo` 结尾（大小写不敏感）；未传 group id 时自动使用队列名去掉最后一个 `.suffix` 后的部分，长度必须不超过 128。
- SNS FIFO 检测只看 topic ARN 是否含 `.fifo`；未传 group id 或 deduplication id 时分别生成 UUID。
- `send()` 预检查消息 UTF-8 大小，上限是 262,144 字节；超过抛 `ValueError`。
- `send()`、`declare_queue()` 和 `publish()` 最多重试 5 次，指数退避从 1 秒到最多 32 秒；这些 sleep 会阻塞调用线程。`start_consuming()` 对接收异常会记录、重建 client 并持续重连。

## Common pitfalls

1. **别名就是类**：`useSQS is SQSStore`、`useSNS is SNSPublisher`；构造都必须用关键字参数。
2. **构造不等于连接**：SQS/SNS client 都是懒创建；配置错误或网络问题通常在首次调用时出现。
3. **回调拿到的是 Message，不是 dict**：即使 body 是 JSON，`start_consuming` 也不会把解析后的对象传入回调；需要在回调里自行 `json.loads(message.body)`。
4. **`no_ack` 是删除语义**：`True` 在回调成功后删除；`False` 不删除。默认消息会在 visibility timeout 后重新可见，业务处理必须幂等。
5. **listener 立刻启动**：装饰后函数对象变成了 daemon Thread。保存返回值才能 `join()`；不要把它继续当回调调用。
6. **shutdown 不等待**：`store.shutdown()` 只设置标记并清缓存。若当前正处于 20 秒 long polling，需要外部自己 join 线程。
7. **回调异常不会删除消息**：异常会被 logger 记录，循环继续；不要假设消费一次就一定成功。
8. **标准队列会丢 FIFO 参数**：`message_group_id` 和 `message_deduplication_id` 传给标准队列会被移除并 warning，不会报错。
9. **FIFO 默认 ID 规则不同**：SQS 未传 group id 用队列名基础部分；SNS 未传 group/dedup id 用 UUID。
10. **SNS 自动 UUID 影响去重**：每次 publish 生成不同 deduplication id，重复发布相同 payload 不会被内容去重。
11. **大小不是服务端才发现**：SQS body 在发送前做 UTF-8 编码检查；超过 256 KiB 直接 `ValueError`。
12. **`get_message_counts()` 失败返回 0**：异常被记录而不是抛出，不要把 0 当作“队列确定无消息”。
13. **重试会阻塞**：普通异常和 `RequestThrottled` 会指数退避；不适合直接在 async 事件循环线程里调用。
14. **`receive_messages()` 的 `no_ack` 没有作用**：该显式形参被忽略，不会删除消息；真正的 `no_ack` 逻辑在 `start_consuming()`。
15. **队列对象按实例缓存**：外部删队列或重建同名队列后，旧 `SQSStore` 实例可能仍使用缓存；`shutdown()` 会清空缓存。
16. **包没有原生阿里云配置**：`pyproject.toml` 里的 `aliyun` 只是 uv PyPI mirror 名，不是云 provider。运行时配置名是 `aws_*`；阿里云服务必须另行提供 AWS-compatible SQS/SNS API，兼容性需自行验证。

## Validation

仓库自身基线：

```bash
# shell：在仓库根目录执行
uv sync --extra test
uv run pytest -q
```

预期：`11 passed`；可能出现一条 pytest-asyncio 配置 warning 和测试文件里的 invalid escape sequence DeprecationWarning。

隔离环境安装仓库源码并验证公开 API：

```bash
# shell：不要复用仓库 .venv
uv venv /tmp/use-sqs-skill-venv --python 3.11
uv pip install --python /tmp/use-sqs-skill-venv/bin/python -e ".[test]"
/tmp/use-sqs-skill-venv/bin/python check_public_api.py
```

```python
# file: check_public_api.py
import inspect
import use_sqs

REQUIRED = [
    "SQSStore",
    "SQSListener",
    "SNSPublisher",
    "useSQS",
    "useSQSListener",
    "useSNS",
]

assert use_sqs.__version__ == "0.2.1"
assert use_sqs.useSQS is use_sqs.SQSStore
assert use_sqs.useSNS is use_sqs.SNSPublisher
for name in REQUIRED:
    assert callable(getattr(use_sqs, name)), name

store = use_sqs.useSQS(region_name="us-east-1")
publisher = use_sqs.useSNS(endpoint_url="http://127.0.0.1:4566")
assert store.parameters["region_name"] == "us-east-1"
assert publisher.parameters["endpoint_url"] == "http://127.0.0.1:4566"
print(f"public API OK: {len(REQUIRED)} names")
```

接入后的离线行为验收：

- `declare_queue()` 首次访问时 patch `boto3.resource`，确认没有真实网络请求且队列对象被缓存。
- `send("orders", {"id": 1})` 用 fake queue 断言 `MessageBody == '{"id": 1}'`，且返回值仍是原 dict。
- `.fifo` 队列不传 `message_group_id` 时，fake queue 收到队列基础名；标准队列传 FIFO 参数时不会收到这两个字段。
- `useSQSListener` 用 `patch.object(store, "start_consuming")` 注册，确认返回 daemon Thread 且调用参数正确；真实云轮询必须另行用 LocalStack 或测试环境验收。
- `publish()` 用 fake SNS client 验证 JSON body、FIFO 参数和返回响应；真实 SNS 订阅/投递不在离线范围内。

**边界**：本技能没有真实 AWS、阿里云或 LocalStack 网络验收；SQS 权限、可见性超时、死信队列、SNS 订阅投递和兼容 endpoint 都必须由使用方在目标服务上测试。

## Version & compatibility

- **基准**：`use-sqs 0.2.1`（发布 commit `88b5ff7`，tag `0.2.1`，2026-12-14）。0.2.1 起 `__version__` 读自已安装包的 `importlib.metadata`，与安装元数据一致；包未安装时会回退为 `0.0.0+unknown`。
- **Python 边界**：仓库当前 `requires-python >=3.11`，CI 覆盖 Python 3.11 和 3.12。
- **发布边界**：PyPI 上 0.2.1 的元数据与 `pyproject.toml` 一致：`Requires-Python >=3.11`、License MIT；运行时依赖声明仍是 `boto3>=1.37.38` 和 `typing-extensions>=4.1.0`。
- **推荐约束**：项目仍是 0.x，建议使用 `use-sqs>=0.2.1,<0.3`；需要保证本文件对应的仓库当前行为时，直接从 commit 或本地 wheel 安装。
- **异步兼容**：没有 async 方法。asyncio 应用应通过 `asyncio.to_thread()` 调用短操作，或让后台消费线程独立运行；不要在事件循环线程里直接等待重试。
- **打包边界**：`skills/use-sqs/SKILL.md` 只存在于仓库，不会进入 wheel；构建产物只包含 `use_sqs/` 包。
