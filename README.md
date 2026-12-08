# 现场录音分段接收与双声道点播

现场录音的左（L）、右（R）两轨分开上传。服务端用 FastAPI 接收**同规格、定长**的 PCM 片段（段号从 1 起，可乱序），写入 WAL 并 fsync 落盘后才回执。网页上选起始段即可把"此刻连续齐备"的片段合成双声道 WAV 点播，并标出下一段缺哪个声道。断电重启后丢弃半写尾记录、找回全部已确认片段，未配对的单轨可继续补齐。

## 规格与配置

默认：16000 Hz / 16-bit 小端 / 单声道每轨 / 每段 1 秒 = 32000 字节。可用环境变量调整：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SAMPLE_RATE` | 16000 | 采样率（两轨一致） |
| `SEGMENT_SECONDS` | 1 | 每段时长（定长） |
| `DATA_DIR` | ./data（容器内 /data） | 数据目录，每会话一个子目录 |
| `ENABLE_DEBUG_CRASH` | 0（compose 里为 1） | 开启断电复现接口 |

## 启动

```bash
docker compose up -d --build
# 打开 http://localhost:8000  （网页：选起始段 → 合成并播放，状态表每 2 秒刷新）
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
| `POST /sessions/{s}/segments/{L\|R}/{seq}` | 上传一段（body 为原始 PCM，须正好 32000 字节）。新片 `201`，同内容重送 `200 duplicate`，内容冲突 `409`，长度/段号非法 `422` |
| `GET /sessions/{s}/mix?start=N` | 从第 N 段起把连续双轨齐备的片段合成 stereo WAV。响应头 `X-Mix-Start/End-Segment`、`X-Mix-Next-Segment`、`X-Mix-Next-Missing-Channels`（`L`/`R`/`L,R`）。无可播段时 `404` 且同样带缺失声道头 |
| `GET /sessions/{s}/status` | 各轨已到段号、连续齐备前缀、WAL 恢复统计 |
| `GET /` | 点播网页 |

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

## 设计要点

- **WAL 即存储**：每会话一个 `wal.log`，记录 = 24 字节头（magic/版本/轨/段号/长度/载荷 CRC32/头 CRC32）+ PCM 载荷。`append` 用 `pwrite` 写全后 `fsync` 才返回，回执即持久。内存索引 `(轨,段号) -> 文件偏移`，合成时 `pread` 直读 WAL，不另存副本。
- **撕裂尾恢复**：重启时从头校验每条记录（magic、头 CRC、载荷 CRC、长度须等于当前规格），首个校验失败的记录即半写尾，原地 `ftruncate` 丢弃其后全部字节；后续追加从截断点继续。已确认片段全部找回，单轨未配对的状态自然保留。
- **幂等与冲突**：按内容 SHA-1 判重——同轨同号同内容重送直接回 `200 duplicate`（不再写 WAL）；内容不同 `409` 拒收。
- **并发**：接收走线程池 + 一把锁护住"追加+索引"的短临界区；合成/播放用 `pread` 无锁读已确认偏移，收片与收听互不阻塞。
- **合成**：从起始段取最长双轨齐备连续段，L/R 按帧交织成立体声，内存里拼 WAV 返回；响应头标出下一段缺的声道。

## 测试

```bash
python3 -m unittest discover -s tests -v   # 8 个用例：撕裂头/撕裂载荷/CRC 损坏/截断后续写/幂等/冲突/连续段/单轨跨重启补齐
```

## 余项

- 单进程单 WAL，未做 WAL 滚动压缩（重送不写 WAL，增长仅来自新段，暂不需要）。
- 会话规格（采样率等）是全局配置；改规格后旧 WAL 记录会因长度不符被当作尾丢弃，需换 `DATA_DIR`。
- 网页为最小实现（原生 JS），无鉴权；生产部署应放在反向代理之后并关闭 `ENABLE_DEBUG_CRASH`。
