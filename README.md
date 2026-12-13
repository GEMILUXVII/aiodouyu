<h1 align="center">aiodouyu</h1>

<div align="center">
  <strong>斗鱼弹幕与直播状态 asyncio 客户端</strong>
</div>

<br>

<div align="center">
  <a href="https://pypi.org/project/aiodouyu/"><img src="https://img.shields.io/pypi/v/aiodouyu?style=for-the-badge&color=9644F4" alt="PyPI Version"></a>
  <a href="https://github.com/GEMILUXVII/aiodouyu/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-E53935?style=for-the-badge" alt="License"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"></a>
  <a href="https://github.com/GEMILUXVII/aiodouyu/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/GEMILUXVII/aiodouyu/ci.yml?branch=master&style=for-the-badge&label=CI&logo=github" alt="CI Status"></a>
</div>

<div align="center">
  <a href="https://www.douyu.com/"><img src="https://img.shields.io/badge/Douyu-Live-FF9800?style=for-the-badge&logo=livejournal&logoColor=white" alt="Douyu"></a>
  <a href="#功能特性"><img src="https://img.shields.io/badge/dependencies-0-00BFA5?style=for-the-badge" alt="Zero Dependencies"></a>
  <a href="https://pypi.org/project/aiodouyu/"><img src="https://img.shields.io/pypi/dm/aiodouyu?style=for-the-badge&label=downloads&color=2196F3" alt="PyPI Downloads"></a>
  <a href="https://github.com/GEMILUXVII/aiodouyu/commits/master"><img src="https://img.shields.io/badge/updated-2026--12--14-0097A7?style=for-the-badge&logo=calendar&logoColor=white" alt="Last Updated"></a>
</div>

<br>

<div align="center">
  <a href="#项目简介">项目简介</a> •
  <a href="#功能特性">功能特性</a> •
  <a href="#安装">安装</a> •
  <a href="#快速开始">快速开始</a> •
  <a href="#直播状态判定">状态判定</a> •
  <a href="CHANGELOG.md">更新日志</a> •
  <a href="#english">English</a>
</div>

## 项目简介

aiodouyu 是面向 Python 3.10+ 的斗鱼异步客户端库，提供弹幕消息流、房间信息查询和低延迟直播状态监控。它基于标准库实现，无运行时依赖，适合机器人通知、多直播间监控、弹幕采集与协议调试。

Python 生态中较早的斗鱼弹幕库大多已停止维护，例如 [pydouyu](https://github.com/Kexiii/pydouyu)、[danmu](https://github.com/littlecodersh/danmu) 和已归档的 [danmaku](https://github.com/IsoaSFlus/danmaku)。aiodouyu 在保留轻量特性的同时，补齐了 asyncio、自动重连、状态对账和可测试性。

## 功能特性

- **asyncio 原生**：使用异步迭代或同步/异步回调消费消息
- **零运行时依赖**：TCP、WebSocket 与 HTTP 能力均由 Python 标准库实现
- **自动重连**：指数退避与抖动，并通过空闲超时识别半开连接
- **干净停止**：`close()` / `stop()` 及时结束内部任务，不遗留后台线程
- **完整消息流**：透出 `rss`、`chatmsg`、`dgb`、`uenter` 等原始消息
- **直播状态监控**：实时 `rss` 优先，HTTP 对账补偿断连或事件丢失
- **轮播识别**：区分真实开播与视频轮播，避免将 `ss=1, ivl=1` 误报为开播
- **多房间管理**：`DanmakuHub` 负责并发、异常隔离、聚合队列与优雅关停
- **录制与回放**：将真实消息流保存为 JSONL，供测试、复现和离线分析
- **类型化模型**：可选 dataclass 模型，同时保留完整原始消息
- **可测试**：包含协议、传输、监控器与假服务器测试基建

## 安装

```bash
pip install aiodouyu
```

要求 Python >= 3.10。

## 快速开始

### 异步迭代（推荐）

```python
import asyncio
from aiodouyu import DanmakuClient

async def main():
    async with DanmakuClient(room_id=9999) as client:
        async for msg in client:
            if msg["type"] == "chatmsg":
                print(f'{msg.get("nn")}: {msg.get("txt")}')
            elif msg["type"] == "rss":
                # ivl is optional; only the explicit value "1" means video loop.
                is_live = msg.get("ss") == "1" and msg.get("ivl") != "1"
                print("开播" if is_live else "下播")

asyncio.run(main())
```

### 回调注册

```python
client = DanmakuClient(room_id=9999)

@client.on("rss")
def on_status(msg):
    print("直播状态变化:", msg)

@client.on("*")          # 通配符匹配所有消息
async def on_any(msg):   # 同步/异步回调均可
    ...

await client.run()       # 运行直到 client.close()
```

### 只订阅关心的消息类型

```python
# 只做开播提醒？只要 rss，其他消息在解码后直接丢弃
client = DanmakuClient(room_id=9999, types={"rss"})
```

### 感知断连窗口

```python
from aiodouyu import EVENT_CONNECTED, EVENT_DISCONNECTED

client = DanmakuClient(room_id=9999, emit_connection_events=True)
async for msg in client:
    if msg["type"] == EVENT_DISCONNECTED:
        ...  # 断连期间可能错过状态变化，可在重连后主动校准
```

> 斗鱼只在状态**变化**时推送 rss。断连窗口内的变化不会补发，
> 建议消费方在收到 `EVENT_CONNECTED` 后通过 `fetch_room()` 校准一次当前状态。

### 命令行冒烟测试

```bash
python -m aiodouyu 9999 --types rss,chatmsg --duration 30
python -m aiodouyu 9999 --info    # 查询房间信息后退出
```

## 直播状态判定

斗鱼 `rss` 消息需要同时读取 `ss` 和 `ivl`。`ss` 表示直播流状态，`ivl`
表示视频轮播；只判断 `ss` 会把轮播误认为主播开播。

| `ss` | `ivl` | 含义 | 是否真实开播 |
| --- | --- | --- | --- |
| `"1"` | `"0"` 或字段缺失 | 正常直播 | 是 |
| `"1"` | `"1"` | 录像/视频轮播 | 否 |
| `"0"` | 任意值 | 直播流关闭 | 否 |

```python
is_live = msg.get("ss") == "1" and msg.get("ivl") != "1"
```

原始字段值是字符串，而且斗鱼可能在状态切换期间连续发送不同快照。仅需
读取协议流时可以使用上面的表达式；需要稳定的开播/下播通知时，建议使用
[`LiveStatusMonitor`](#低延迟开播与已确认下播监控)，由它处理实时事件、
视频轮播保护、下播确认和 HTTP 对账。

## 房间信息（HTTP）

`web` 模块提供房间信息拉取，同样零依赖。典型用途：重连后校准直播状态、
获取标题/主播名/分类/封面用于通知富化。

```python
from aiodouyu import fetch_room, RoomNotFound

info = await fetch_room(9999)
print(info.title, info.owner, info.category)   # 标题 / 主播名 / 分类
print(info.is_live)      # 是否真实开播（视频轮播不算，见 is_loop）
print(info.started_at)   # 本场开播 epoch 秒；未开播为 None
print(info.cover_url)    # 直播间封面
```

两个数据源，`source` 参数选择：

| source | 端点 | 特点 |
|---|---|---|
| `"betard"`（默认优先） | `www.douyu.com/betard/{rid}` | 字段最全，`videoLoop` 可识别视频轮播 |
| `"open"` | `open.douyucdn.cn/api/RoomApi/room/{rid}` | 公开 API 更稳定，但无法识别轮播 |
| `"auto"`（默认） | 先 betard，传输失败回退 open | 房间不存在（`RoomNotFound`）不回退 |

> open 源无法判定视频轮播：其 `is_loop` 为 `None`，轮播房会被报告为开播。
> 做开播状态校准时建议显式 `source="betard"`（失败则跳过本轮校准），
> 或在 `is_loop is None` 时自行决定是否信任 `is_live`。

配合弹幕客户端做状态校准：

```python
from aiodouyu import EVENT_CONNECTED, DanmakuClient, fetch_room

client = DanmakuClient(room_id=9999, types={"rss"}, emit_connection_events=True)
async for msg in client:
    if msg["type"] == EVENT_CONNECTED:
        info = await fetch_room(9999)     # 断连窗口内的变化在这里补上
        print("当前状态:", info.is_live)
    elif msg["type"] == "rss":
        print("状态变化:", msg.get("ss") == "1" and msg.get("ivl") != "1")
```

### 低延迟开播与已确认下播监控

若业务需要通知而不是原始协议流，优先使用 `LiveStatusMonitor`。明确的
开播 `rss` 会立即触发回调，HTTP 快照在后台确认。通过 HTTP 发现开播时，
若场次开始不足 5 秒，监控器会等到满 5 秒再查询一次，给轮播标记留出更新时间。
已确认轮播的同一场次不会因后续 HTTP 快照而触发开播。下播按配置复查，
连接对账或定时轮询会补偿漏掉的状态事件。

```python
from aiodouyu import LiveStatusMonitor

monitor = LiveStatusMonitor(
    9999,
    live_callback=lambda room_id, msg: print("开播", room_id),
    offline_callback=lambda room_id, duration: print("下播", room_id, duration),
    offline_confirmation=90,  # 下播稳定确认秒数；设为 0 可关闭
    periodic_resync_interval=30,  # 可选:每 30 秒做一次 HTTP 兜底对账
)
monitor.start()

# 退出时
await monitor.stop()
```

监控器还会在弹幕连接建立和自动重连后主动对账，并对 HTTP 失败进行退避
重试。`periodic_resync_interval` 默认是 `0`（关闭）；设置为正数后，即使
弹幕连接尚未建立或某次 `rss` 未到达，也会定期以 HTTP 当前状态校准。
可用 `export_state()` 保存状态，在创建新实例时通过 `inherit_state` 回灌，
避免干净重启后重复播报。

## 多房间（DanmakuHub）

监控 N 个主播的应用不必手写任务编排、异常隔离、聚合队列、优雅关停
这套样板——Hub 把它们上移进库:

```python
from aiodouyu import DanmakuHub

hub = DanmakuHub(types={"rss"}, emit_connection_events=True)
await hub.add(9999)          # 运行中可动态增删,幂等
await hub.add(288016)
async for room_id, msg in hub:   # 统一聚合流,库负责打房间号
    ...
await hub.close()            # 关停全部房间,不遗留任务
```

**消费速度与背压**:聚合队列有界(默认 1024)。`overflow="block"`
(默认)时慢消费者会反压到各房间的 TCP 接收——不丢消息,代价是消费
时效;只关心最新状态的场景用 `overflow="drop_oldest"` 丢旧保新。
单客户端场景同理:`async for` 不取消息时 TCP 缓冲会积压,长期不消费
可能被服务端判定僵尸连接断开(库会自动重连)。

## 类型化模型（可选）

不想记 `nn`/`txt`/`gfid` 这些协议字段名？`models.parse()` 把常见消息
转成带类型字段的 dataclass（可选层，默认行为不变；字段缺失/畸形得
`None` 永不抛异常，原始字典始终在 `.raw`）：

```python
from aiodouyu import models

async for msg in client:
    parsed = models.parse(msg)          # 未识别类型返回 None
    match parsed:
        case models.ChatMsg():
            print(parsed.nickname, parsed.text)
        case models.Gift():
            print(parsed.nickname, "送出", parsed.gift_name, "x", parsed.count)
        case models.RoomStatus():
            print("开播" if parsed.is_live else "下播/轮播")
```

> 粉丝牌是三元组 `badge_name/badge_level/badge_room_id`——实测跨房
> 粉丝牌是常态（`badge_room_id` 常 ≠ 当前房间），展示时请一起判断。

## 录制与回放

把真实消息流录成 JSONL,离线回放给完全相同的消费代码——测试夹具、
issue 复现(协议漂移报告请附 dump)、弹幕数据分析都用它:

```bash
python -m aiodouyu 9999 --record dump.jsonl --duration 60
```

> `--record` 录制**完整**消息流(`--types` 只影响控制台打印),
> 语料才不会系统性缺字段。文件首行是版本化 header,其后每行
> `{"ts": ..., "msg": {...}}`。

```python
from aiodouyu import replay

# 即刻回放(默认,测试主场景)
async for msg in replay("dump.jsonl"):
    ...  # msg 与 DanmakuClient 产出完全同构

# 按原速回放,但单次空窗最多睡 1 秒(真实语料含 45s+ 心跳空窗)
async for msg in replay("dump.jsonl", speed=1.0, max_gap=1.0):
    ...

# types 过滤与连接伪事件豁免的语义与 DanmakuClient 一致
async for msg in replay("dump.jsonl", types={"rss"}):
    ...
```

## 传输方式（TCP / WebSocket）

默认走明文 TCP(`danmuproxy.douyu.com:8601`)。受限网络可切到网页端同款的
WebSocket 端点:

```python
DanmakuClient(9999, transport="ws")     # wss://danmuproxy.douyu.com:8506
DanmakuClient(9999, transport="auto")   # 先 ws,失败回退 tcp
```

WebSocket 客户端是手写的最小 RFC 6455 实现(仅客户端角色、二进制帧、
零扩展协商),**零依赖不变**;弹幕协议在两种传输上完全一致,ping/pong
在传输层透明处理。

> **ws 的真实收益**是 TLS 包裹让 DPI/协议指纹识别失效,以及对冲非官方
> TCP 端点再次迁移——但 8506 仍是非标高端口,只放行 80/443 出站的
> 端口白名单防火墙会同样拦它。
>
> 实测细节:斗鱼 wss 端点只提供 `AES256-GCM-SHA384`(RSA 密钥交换),
> 现代 OpenSSL 默认 SECLEVEL=2 会直接拒绝握手。库内置 TLS 上下文把
> 安全级别降到 1——注意这**同时**放宽了可接受的证书签名算法与密钥
> 强度(不只密码套件),但证书链与主机名校验仍开启;需要更严格时传
> `ssl_context`。

多房间同样可以走 WebSocket(参数透传给每个客户端):

```python
DanmakuHub(types={"rss"}, transport="auto")
```

## 协议说明

连接 `danmuproxy.douyu.com:8601`（TCP），STT 序列化（`@=` 键值、`/` 分隔、
`@A`/`@S` 转义），小端长度前缀成帧（发 689 / 收 690），`loginreq` + `joingroup`
握手，每 45 秒 `mrkl` 心跳。

**注意**：弹幕协议是斗鱼的非官方公开接口，端点与字段可能随时变更
（历史上已发生过一次域名迁移）。本库不隶属于斗鱼，请合理使用、避免滥用。

## 局限与路线图

当前局限：

- STT 嵌套结构（如 ranklist 的分组数据）不展开，值以原始字符串返回
- `web` 模块的 betard 数据源是网页端内部接口，字段可能随时变更
  （`auto` 模式会自动回退到公开 API）

路线图：核心能力已完备,后续按 issue 与实际需求演进。
欢迎 issue / PR（贡献指南见 [CONTRIBUTING.md](CONTRIBUTING.md)）。

## 版本与稳定性

本库处于 0.x 阶段，遵循如下承诺（自 0.2 起生效）：

- **补丁版本（0.y.Z）永不破坏 API**；破坏性变更只出现在次版本（0.Y.0）。
  下游建议以 `aiodouyu~=0.y.z` 钉住次版本
- **公共 API 面** = 包根与 `packet`/`stt`/`web`/`replay` 各自的 `__all__`、
  `EVENT_*` 常量值及"连接伪事件不受 types 过滤"的行为、异常继承关系
  （`RoomNotFound ⊂ ApiError ⊂ AiodouyuError`）、`DanmakuClient`/`fetch_room`/
  `replay` 的关键字签名
- **不承诺**：斗鱼协议的 dict 字段与服务端行为（协议漂移出适配性次版本，
  不视为库的破坏）；未来 typed models 的字段**增补**视为兼容
- 弃用流程：先在某个 0.Y 版本标记 `DeprecationWarning`，至少隔一个次
  版本后才移除

> 下游示例：[astrbot_plugin_douyu_live](https://github.com/GEMILUXVII/astrbot_plugin_douyu_live)
> 以 `aiodouyu>=0.4.12,<0.5` 依赖本库。

## English

Asyncio client for Douyu (斗鱼) live-stream danmaku and room-status events.
**Zero runtime dependencies**, automatic reconnection with exponential
backoff, idle-timeout detection for half-open connections, and clean
shutdown. Consume messages via `async for` or callback registration. A
zero-dependency `web` module (`fetch_room`) retrieves room metadata and live
status over HTTP for state calibration after reconnects, and `replay()`
replays JSONL dumps recorded with `python -m aiodouyu <rid> --record` as a
stream identical in shape to the live client — ideal for tests and issue
reproduction. Patch releases never break the API (see 版本与稳定性). The
barrage protocol is an unofficial Douyu interface and may change without
notice.

`LiveStatusMonitor` delivers live RSS events immediately. When HTTP alone
reports a stream less than five seconds old, the monitor checks again at the
five-second mark so a delayed video-loop flag can arrive. A stale snapshot of
the same loop cannot start a new live session after the guard expires.

```python
async with DanmakuClient(room_id=9999) as client:
    async for msg in client:
        print(msg)

info = await fetch_room(9999)   # title / owner / category / is_live ...
```

## 相关链接

- [PyPI](https://pypi.org/project/aiodouyu/)
- [GitHub Releases](https://github.com/GEMILUXVII/aiodouyu/releases)
- [更新日志](CHANGELOG.md)
- [贡献指南](CONTRIBUTING.md)
- [问题反馈](https://github.com/GEMILUXVII/aiodouyu/issues)
- [AstrBot 斗鱼直播通知插件](https://github.com/GEMILUXVII/astrbot_plugin_douyu_live)

## 许可证

[MIT](https://github.com/GEMILUXVII/aiodouyu/blob/master/LICENSE)

## 致谢

协议实现参考了 [pydouyu](https://github.com/Kexiii/pydouyu)（MIT）与社区对
斗鱼弹幕协议的公开分析文章。
