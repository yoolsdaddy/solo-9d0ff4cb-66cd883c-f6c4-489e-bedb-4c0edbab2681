# 虚拟机热换盘演练台（Flask + Docker Compose）

一个用于演练“虚拟磁盘热插拔 / 写入门暂停放行 / 落盘失效与故障注入 /
可疑块迁移到备用块”的单机 Web 应用。
两份本地盘镜像（`disk_a.img`、`disk_b.img`，各 32 块 × 64 字节定长块），
一个槽位同一时刻只挂一份盘，运维可在网页上插拔换盘、读写定长块、暂停写入门、
排队放行写入、注入落盘失败，并把当前盘上的可疑块迁移到该盘唯一的备用块。

## 一、启动方式（Docker Compose）

```bash
docker compose up --build -d
# 浏览器打开
open http://localhost:8080      # macOS
# 或直接访问 http://<主机IP>:8080
```

- 镜像数据保存在命名卷 `disk_data`（容器内 `/data`），首次启动自动播种两份镜像。
- 健康检查：`GET /api/meta`。
- 重新播种（恢复两份镜像初始内容、恢复原位置、腾空备用块并重置全部状态）：
  网页右上角按钮，或 `docker compose exec hotswap-disk-drill python /app/scripts/seed.py`。
- 停止并**连同演练数据一起清空**：`docker compose down -v`。
- 容器重启（`docker compose restart`）不会清空命名卷：已迁移块的对应关系与备用块
  内容都会保留，仍按原块号读到备用块。

本地无 Docker 时也可直接运行（需要 Python 3.11 + `pip install -r requirements.txt`）：

```bash
DISK_DATA_DIR=./data python -m waitress --host=0.0.0.0 --port=8080 --threads=8 wsgi:application
```

## 二、核心机制：挂载代次（mount generation）

- 每次拔盘 / 插盘 / 换盘，槽位 `mount_generation` 都 +1，即使插回的是同一块盘。
- 写入在**发起时**捕获当前代次；真正落盘前（拿到块锁之后还要二次核对）比对代次：
  代次不一致或盘 ID 不一致 → 判 `StaleWriteError`，拒绝写文件。
- 因此“写入落盘前暂停 → 换盘 → 放行”的旧写入必然失效，**任何一份镜像都不会被改动**，
  插回原盘也一样失效。
- 每个块有独立锁：不同块的写入真正并行；同块写入串行、整块落盘，不会撕裂。
- 模拟落盘失败在真正 `open/write` 之前抛错，原块内容完整保留。

## 三、可疑块迁移到备用块

每份盘预留**一个**备用块，以镜像旁的独立文件 `<镜像名>.spare` 存放（恰好 64 字节），
对应关系持久化在 `/data/disks.json` 的 `spare_block` 字段。

- 在演练页选中当前挂载盘上的块号执行迁移（`POST /api/blocks/<n>/migrate`）。
  迁移复制该块**迁移时刻**的完整内容到备用块，之后逻辑块号不变，读写自动落到备用块。
- **迁移前已落盘的写入会被复制进备用块**；**迁移后才落盘的写入直接写备用块**，
  包括迁移前就已排队、迁移后才放行的写入。迁移与同块写入共用块锁，二者严格串行。
- 原镜像大小不变，原物理位置的字节保留迁移时刻的样子，可用
  `GET /api/blocks/<n>?source=original` 或页面“读取原位置(排查)”按钮查看。
- 每盘只有一个备用块：已占用时再次迁移返回 409 `SpareOccupiedError`。
- 沿用落盘故障开关：`fail_simulation` 开启时迁移返回 500 `SimulatedFlushError`，
  原位置仍可读写、备用块仍空闲；关闭后可重试迁移。
- 对应关系持久化在命名卷中，**容器/进程重启后仍按该对应关系读写**；重新播种会
  恢复原位置并删除备用块文件，备用块重新可选。
- 演练页“③b 可疑块迁移到备用块”区显示每份盘备用块的占用状态与对应块号。

## 四、HTTP API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/state` | 全量状态（槽位、门、队列、日志、盘清单含备用块状态） |
| GET | `/api/meta` | 块大小 / 块数量 |
| GET | `/api/blocks/<n>` | 读取当前挂载盘的第 n 块（迁走后读备用块） |
| GET | `/api/blocks/<n>?source=original` | 强制读取原物理位置，供迁移后排查 |
| POST | `/api/blocks/<n>/write` | 定长块写入；body `{payload, delay, note}`，门暂停时自动排队 |
| POST | `/api/blocks/<n>/migrate` | 把可疑块迁移到该盘唯一备用块 |
| POST | `/api/slot/plug` | `{disk_id}` 挂载/换盘（代次+1） |
| POST | `/api/slot/unplug` | 拔盘置空（代次+1） |
| POST | `/api/gate` | `{open: true/false}` 放行 / 暂停写入门 |
| POST | `/api/fail-simulation` | `{enabled: true/false}` 故障注入开关 |
| POST | `/api/pending/<id>/release` | 放行单条排队写入 |
| POST | `/api/pending/release-all` | 全部放行，返回每条 done/stale/failed |
| POST | `/api/pending/<id>/discard` | 丢弃排队写入 |
| POST | `/api/reseed` | 重新播种镜像、恢复原位置并腾空备用块 |

错误约定：业务错误 HTTP 409（`StaleWriteError`、`SpareOccupiedError` 等），模拟落盘
失败 HTTP 500（`SimulatedFlushError`），响应体均为 `{ok:false,type,error}`。

## 五、网页推荐演练路径

1. **慢写换盘**：门保持放行，块 0 写入延时填 5 秒发起；请求发出后立刻换到另一块盘。
   请求返回“写入失效”，事件日志与镜像哈希均可证明镜像未变。
2. **暂停读写新盘**：切到暂停，对当前盘写入（入队）；换盘后可读新盘、对新盘写入（也入队）；
   全部放行后旧写入 stale、新写入 done。
3. **插回原盘**：排队后换盘再换回来，放行旧写入仍报失效。
4. **落盘失败**：开启故障注入后写入，报 500；重读该块仍是原内容；关闭后写入恢复。
5. **并发写入**：用第⑤区对两个不同块同时写入，页面自动回读并判定两处改动是否都保留。
6. **可疑块迁移**：在 ③b 区把块 n 迁到备用块，观察备用块显示“已占用/对应块 n”；
   再读写块 n 仍正常，用“读取原位置(排查)”对比旧字节；再次迁移其它块应被禁用/拒绝。
7. **排队写跨迁移**：暂停后对块 n 写入（入队），执行迁移，再放行该写入；
   结果 `done`、落盘位置为备用块，原位置字节不变。
8. **迁移失败**：开启故障注入后迁移，报 500；原位置可读写，备用块仍空闲；关闭后重试迁移成功。

## 六、测试

```bash
pip install -r requirements.txt pytest
python -m pytest tests/ -v          # 40 个单元/HTTP 测试
python -I scripts/e2e_drill.py      # 35 项端到端演练（需先启动服务，纯标准库）
```

## 七、目录结构

```
app/
  __init__.py          # Flask 路由与错误处理
  disk_manager.py      # 核心引擎：槽位代次、块锁、排队、失效、故障注入、备用块迁移
  static/              # 单页前端（原生 HTML/CSS/JS，无构建依赖）
scripts/
  seed.py              # 重新播种镜像
  e2e_drill.py         # 端到端演练脚本
tests/                 # pytest 套件
Dockerfile, docker-compose.yml, requirements.txt, wsgi.py
```
