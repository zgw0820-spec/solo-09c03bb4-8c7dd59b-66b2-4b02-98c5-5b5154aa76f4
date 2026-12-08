# 现场录音分段接收与双声道点播

现场录音的左（L）、右（R）两轨分开上传。服务端用 FastAPI 接收**同规格、定长**的 PCM 片段（段号从 1 起，可乱序），写入 WAL 并 fsync 落盘后才回执。网页上选起始段即可把"此刻连续齐备"的片段合成双声道 WAV 点播，并标出下一段缺哪个声道。断电重启后丢弃半写尾记录、找回全部已确认片段，未配对的单轨可继续补齐。

误存到临时场次的一整段（同号 L+R）可以在网页上**整段搬到正确场次**，段号不变，搬成后目标场两轨一起可播，原场按缺段处理；搬移中途强制退出，重启后两场都收敛到同一个结果（整段留在原场或整段在目标场）。

## 规格与配置

默认：16000 Hz / 16-bit 小端 / 单声道每轨 / 每段 1 秒 = 32000 字节。可用环境变量调整：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SAMPLE_RATE` | 16000 | 采样率（两轨一致） |
| `SEGMENT_SECONDS` | 1 | 每段时长（定长） |
| `DATA_DIR` | ./data（容器内 /data） | 数据目录，每会话一个子目录 |
| `ENABLE_DEBUG_CRASH` | 0（compose 里为 1） | 开启断电/搬移中途退出复现接口 |

## 启动

```bash
docker compose up -d --build
# 打开 http://localhost:8000  （网页：选起始段 → 合成并播放；状态表每 2 秒刷新；
#                              填源场 / 目标场 / 段号即可整段搬移）
```

不用 Docker 时：`cd app && pip install -r requirements.txt && DATA_DIR=./data python -m uvicorn main:app --port 8000`

## 样音与发送

仓库已备好两路样音 `samples/L/000001..000012.pcm`、`samples/R/...`（L 旋律、R 低四度和声带颤音，各 12 段）。重新生成：`python3 scripts/make_samples.py`。

```bash
# 顺序全发
python3 scripts/send_segments.py
# 乱序 + 慢发（演示边收边听）
python3 scripts/send_segments.py --session live --shuffle --delay 0.3
# 留一个声道不发（演示缺声道标注）
python3 scripts/send_segments.py --session demo --skip R:7
# 幂等重送（200 duplicate）与内容冲突（409）
python3 scripts/send_segments.py --duplicate 3 --conflict 5
```

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /sessions/{s}/segments/{L\|R}/{seq}` | 上传一段（body 为原始 PCM，须正好 32000 字节）。新片 `201`，同内容重送 `200 duplicate`，内容冲突 `409`；已整段搬走后的迟到同号上传也回 `409`（`X-Segment-Status: moved`），长度/段号非法 `422` |
| `POST /sessions/{s}/move` | body `{"target": "场次", "seq": N}`，把源场该号整段（L+R）搬到目标场，段号不变。成功 `200`（重试同一搬移为 `already_moved`/`duplicate`，不再写盘）；目标场已收到同号任一轨（无论内容是否相同）→ `409` 且两场都不动 |
| `GET /sessions/{s}/mix?start=N` | 从第 N 段起把连续双轨齐备的片段合成 stereo WAV。响应头 `X-Mix-Start/End-Segment`、`X-Mix-Next-Segment`、`X-Mix-Next-Missing-Channels`（`L`/`R`/`L,R`）。无可播段时 `404` 且同样带缺失声道头 |
| `GET /sessions/{s}/status` | 各轨已到段号、连续齐备前缀、已搬走段（`moved`）、WAL 恢复统计 |
| `GET /` | 点播网页（含搬移表单） |

## 整段搬移

- **整段、同号**：一次只搬同一段号的 L+R，要求源场该段两轨齐备且内容未变；目标场只要已有该号的 L 或 R（哪怕内容相同）就 `409`，源场保持原样。
- **搬成后**：目标场立刻可按双声道点播；原场该段从收片状态与点播中消失（按缺段处理，`X-Mix-Next-Missing-Channels` 会标出）。
- **重传**：目标场沿用原判重规则——同轨同号同内容 `200 duplicate`，不同内容 `409`；原场迟到同号上传回 `409 moved`（提示已移到哪一场）。
- **强制退出**：搬移按 源场意图（fsync）→ 目标场单条"整对"记录（fsync）→ 源场墓碑（fsync）三步落盘。任一时刻断电，重启后启动扫描逐场回放 WAL：目标场有匹配的整对导入记录就把源场意图补成墓碑（整段在目标场），否则把意图回滚（整段留原场）。两场各自读到的结论一致，不会出现"两边都有"或"只搬走一半"。已回执成功的搬移重启后依然生效。

## 断电复现（写到一半退出）

确定性复现（推荐）：

```bash
docker compose up -d --build
python3 scripts/send_segments.py --end 3                 # 先存几段
curl -X POST "http://localhost:8000/debug/crash?session=default&track=R&seq=4&cut=30"
# 进程在 WAL 追加 30 字节（半条记录）并 fsync 后直接 os._exit，容器退出
docker compose ps                                        # restart 策略会自动拉起
docker compose logs app | grep recovered                 # 丢弃 30 字节半写尾记录
curl -s localhost:8000/sessions/default/status           # 1–3 段完好，R:4 不存在
python3 scripts/send_segments.py --tracks R --start 4 --end 4   # 补片成功
```

手动复现：`python3 scripts/send_segments.py --session demo --delay 0.5` 发送途中 `docker compose kill -s KILL app`，再 `docker compose start app`，效果相同（被 kill 时未 fsync 完成的尾记录被丢弃，已回执的片段不受影响）。

## 搬移与并发复现脚本

`scripts/repro_move.py`（stdlib，无需 pytest）对着已启动的服务跑三类检查：

```bash
# 1) 目标场同号并发上传：L、R 同时打到同一目标场同一段号
#    -> 均 201/200，之后搬移该号必 409，源场双轨仍在，重传沿用判重
python3 scripts/repro_move.py concurrency
# 2) 搬移中途强制退出（三个阶段各一次，每次重启后核对两场一致）
python3 scripts/repro_move.py crash --phase after_intent
python3 scripts/repro_move.py crash --phase after_import
python3 scripts/repro_move.py crash --phase torn_import
# 3) 搬移后两场重传判重
python3 scripts/repro_move.py dedupe
# 全部（crash 用例默认用 `docker compose start app` 拉起）
python3 scripts/repro_move.py all
```

`crash` 用例先 `POST /debug/move-crash?phase=...` 给下一次搬移装上"断电点"，再发搬移请求；服务进程会在对应时刻 `os._exit`，脚本随后等待其退出、按 `--restart-cmd` 拉起并核对两场状态。三个阶段：

| phase | 断电位置 | 重启后应得结果 |
|---|---|---|
| `after_intent` | 源场意图已落盘，目标场还没写 | 整段留在原场 |
| `after_import` | 目标场整对记录已落盘，源场墓碑没写 | 整段在目标场 |
| `torn_import` | 目标场只写了半条整对记录 | 半条被丢弃，整段留原场 |

单独搬一段的命令行：`python3 scripts/move_segment.py --seq 4 --source default --target correct`。

## 设计要点

- **WAL 即存储**：每会话一个 `wal.log`，记录 = 24 字节头（magic/版本/轨/类型/段号/长度/载荷 CRC32/头 CRC32）+ 载荷。`append` 用 `pwrite` 写全后 `fsync` 才返回，回执即持久。内存索引 `(轨,段号) -> 文件偏移`，合成时 `pread` 直读 WAL，不另存副本。
- **记录类型**：普通片段、源场搬移意图、源场回滚、源场墓碑、目标场整对导入（一条记录同时含 L+R 两根 32000 字节载荷，CRC 覆盖整条），头里原先的保留字节改为类型/标志位。
- **撕裂尾恢复**：重启时从头校验每条记录（magic、头 CRC、载荷 CRC、长度须等于当前规格、元数据与载荷摘要须吻合），首个校验失败的记录即半写尾，原地 `ftruncate` 丢弃其后全部字节；后续追加从截断点继续。已确认片段全部找回，单轨未配对的状态自然保留。
- **幂等与冲突**：按内容 SHA-1 判重——同轨同号同内容重送直接回 `200 duplicate`（不再写 WAL）；内容不同 `409` 拒收。搬移复用同一套索引与判重。
- **搬移一致性**：源场意图钉住两轨摘要；目标场用**单条**记录一次写入整对（写一半会被当半写尾丢弃）；源场墓碑单独一条。重启时启动扫描把所有已存在场次都回放一遍，先看目标场是否存在与意图摘要一致的导入记录，再决定提交还是回滚，两个结论互斥且都由源场 WAL 的持久记录驱动。
- **并发**：接收走线程池 + 一把锁护住"追加+索引"的短临界区；合成/播放用 `pread` 无锁读已确认偏移，收片与收听互不阻塞。搬移另有一把进程内锁串行化"意图→导入→墓碑"，目标场的同号检查与写入在同一把锁内完成，故并发上传只能有一个胜者。
- **合成**：从起始段取最长双轨齐备连续段，L/R 按帧交织成立体声，内存里拼 WAV 返回；响应头标出下一段缺的声道。搬移导入的两轨直读目标场 WAL 中的整对记录。

## 测试

```bash
python3 -m unittest discover -s tests -v
```

- `tests/test_wal.py`：撕裂头/撕裂载荷/CRC 损坏/截断后续写/幂等/冲突/连续段/单轨跨重启补齐。
- `tests/test_move.py`：整段搬移后用目标场点播内容逐字节一致；原场点播报缺段；目标场同号单轨（含同内容）必冲突且源场不动；搬到自身拒绝；搬后目标场重传 duplicate/冲突；搬到一半断电的三条恢复路径（含目标场半写整对记录被丢弃）；已报成功的搬移重启后仍生效且重跑幂等。

## 余项

- 单进程单 WAL，未做 WAL 滚动压缩（重送不写 WAL，增长仅来自新段与搬移；搬移会把整对载荷在两张 WAL 里各留一份，暂未回收）。
- 会话规格（采样率等）是全局配置；改规格后旧 WAL 记录会因长度不符被当作尾丢弃，需换 `DATA_DIR`。
- 搬移只在进程内串行化，多实例共享同一数据卷部署时需要外部锁（当前 compose 是单实例）。
- 网页为最小实现（原生 JS），无鉴权；生产部署应放在反向代理之后并关闭 `ENABLE_DEBUG_CRASH`。
