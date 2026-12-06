# Waveform Rescue — 断联双盘独有记录保全

值班员在双机断联后选定保留盘，本服务先把**退役盘独有的 4 KiB 记录槽**写入
限额保全卷，读回逐字节核对后才签发退役许可，并支持源镜像移走后按许可以槽取档。

## 规则与实现

| 需求 | 实现 |
| --- | --- |
| 三份镜像等长、每 4 KiB 槽一条独立记录 | `app/layout.py`：按槽流式比较，长度不等/非 4 KiB 整数倍直接拒绝 |
| 退役盘槽 ≠ 断联前快照 **且** ≠ 保留盘同槽字节 | `differing_slot_indexes_file`，两个比较都不同才算应保全 |
| 保存槽号和原字节 | `job.json` 冻结槽号集合与每槽 SHA-256；槽文件按原字节落盘 |
| 保全卷按原记录字节限额 | `quota_bytes` 对每槽 `4096` 字节计费，去重后只计一次 |
| 读写失败/超额保留已存进度 | 每槽提交顺序：先原子写槽文件 → 读回校验 → 原子更新 `manifest.json`；仅在 manifest 落盘后占额 |
| 重启后按原任务续做、已存槽不重复占额 | 所有状态在卷上（`job.json`/`manifest.json`/`slots/`），每次请求新建 `VolumeStore`；`store_slot` 对已存槽幂等 |
| 所有应保槽读回核对后才发许可 | `issue_permit` 先 `verify_all` 全量读回逐字节比对，任一缺失/损坏即返回 409 |
| 移走源镜像后凭许可取档 | 许可与槽字节都在卷上；`GET /jobs/{id}/slots/{i}` 校验许可后返回字节，**撤回后仍可取档** |
| 撤回 API，撤回与移盘都须带当前许可号 | `POST /jobs/{id}/withdraw`、`POST /jobs/{id}/move-sources` 请求体均必填 `permit_id`；号不匹配/旧号/已撤回一律 409 |
| 撤回后叫停未开搬的移盘请求 | 撤回把许可置为 `withdrawn` 并落盘；此后任何未登记的移盘请求都被拒（`permit_withdrawn`），按槽取档不受影响 |
| 已登记开搬（含搬到一半中断）则撤回冲突 | 移盘先把 `move=in_progress` 原子落盘再改名文件；撤回检测到 `in_progress/completed` 返回 409 `move_already_started` 并说明原因；重启后状态仍在，同许可可续搬 |
| 重启后状态可查、按状态判断 | 许可（含状态、世代号、历史旧号）与移盘登记都在 `manifest.json`/`permit.json`，每次请求新建 `VolumeStore` 从卷读状态 |
| 重新放行沿用全量读回核验并签发新号 | 活跃许可下拒绝重发；撤回后重发先跑全量 `verify_all`，通过才签发世代号 +1 的新 `permit_id`，旧号进 `permit_history` 且不能再移盘/撤回 |
| FastAPI + 单实例 Compose + 演示请求 | `app/main.py`、`Dockerfile`、`docker-compose.yml`（单 `api` 实例 + 卷锁串行化）、`demo/` |

槽判定真值表（R=退役盘，S=快照，K=保留盘）：

- R=S=K → 无独有记录，不保全
- R=S≠K → 保留盘已有新内容，退役盘无独有记录
- R=K≠S → 两侧断联后写了相同内容，保留盘可提供
- R≠S 且 R≠K → **保全**

## 运行

```bash
docker compose up -d --build api          # API 监听 :8000
docker compose run --rm demo              # 端到端演示（seed→preserve→verify→permit→移源→取档）
```

不使用 Compose 时：

```bash
pip install -r requirements.txt
RESCUE_VOLUME_DIR=./preserve-volume uvicorn app.main:app --port 8000
API=http://localhost:8000 demo/run_demo.sh
```

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 存活检查 |
| POST | `/jobs` | 建立任务：三镜像路径 + `quota_bytes`，冻结应保槽集合 |
| GET | `/jobs/{id}` | 进度：应保槽、已存、待存、额度使用/剩余、许可 |
| POST | `/jobs/{id}/preserve` | 续做全部待存槽，超额/读失败时保留已存进度 |
| POST | `/jobs/{id}/slots/{i}/preserve` | 单槽保全（幂等） |
| POST | `/jobs/{id}/verify` | 逐槽从卷读回并比对 |
| POST | `/jobs/{id}/permit` | 全量校验通过才签发退役许可（否则 409）；活跃许可存在时重发返回 409，撤回后重发签发新号 |
| POST | `/jobs/{id}/withdraw` | 撤回当前许可，请求体 `{"permit_id": "..."}`；已登记开搬时 409 并说明原因 |
| GET | `/jobs/{id}/slots/{i}` | 凭许可读取已归档原字节（许可撤回后仍可读） |
| POST | `/jobs/{id}/move-sources` | 移走三份源镜像，请求体 `{"permit_id": "..."}`，须为当前活跃许可 |

`GET /jobs/{id}` 的进度对象新增 `permit_status`（`active`/`withdrawn`/`null`）与
`move`（移盘登记：`pending`/`in_progress`/`completed` + 登记的许可号 + 已搬标签）。

### 许可生命周期与冲突码

```
（无许可） --POST /permit（全量读回核验通过）--> active #generation=1
active    --POST /withdraw（带当前号，移盘未登记）--> withdrawn
withdrawn --POST /permit（再次全量读回核验通过）--> active #generation=2，旧号入 history
active    --POST /move-sources（带当前号）--> 先落盘 in_progress 再搬文件 --> completed
```

- 移盘与撤回共用按卷根串行的进程锁，并发时二者只有一个成功，不会出现「既撤回又开搬」。
- 409 响应体为结构化 `{"detail": {"error": "<code>", "message": "..."}}`，`code` 取值：

| code | 触发场景 |
| --- | --- |
| `no_active_permit` | 从未签发许可就移盘/撤回 |
| `permit_mismatch` | 传入的号既不是当前号也不是历史号，或与登记移盘的号不一致 |
| `stale_permit` | 传入的是已被新许可取代的旧号（旧号不能移盘或撤回） |
| `permit_withdrawn` | 当前许可已撤回，仍请求移盘 |
| `permit_already_active` | 活跃许可未撤回就请求重新签发 |
| `move_already_started` | 移盘已登记 `in_progress`（含中断重启）或 `completed`，撤回被拒 |

演示请求（完整脚本见 `demo/run_demo.sh`）：

```bash
# 建立任务：应保槽 3/4/5，额度正好 3×4096
curl -sS -X POST localhost:8000/jobs -H 'Content-Type: application/json' -d '{
  "job_id":"demo-retired",
  "snapshot_path":"/work/demo/snapshot.bin",
  "retired_path":"/work/demo/retired.bin",
  "kept_path":"/work/demo/kept.bin",
  "quota_bytes":12288}' | jq .
# 保全 -> 校验 -> 许可
curl -sS -X POST localhost:8000/jobs/demo-retired/preserve | jq .
curl -sS -X POST localhost:8000/jobs/demo-retired/verify   | jq '{verified}'
curl -sS -X POST localhost:8000/jobs/demo-retired/permit   | tee permit.json | jq .
PERMIT_ID=$(jq -r .permit_id permit.json)
# 移走源镜像（必须带当前许可号），随后按槽取档
curl -sS -X POST localhost:8000/jobs/demo-retired/move-sources \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$PERMIT_ID\"}" | jq .
curl -sS localhost:8000/jobs/demo-retired/slots/3 -o slot3.bin
```

撤回与重新放行的演示请求（完整自动化脚本见 `demo/run_demo.sh` 第 7 段）：

```bash
# 发现搬运单填错盘签：撤回当前许可（移盘尚未登记，撤回成功）
curl -sS -X POST localhost:8000/jobs/demo-retired/withdraw \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$PERMIT_ID\"}" | jq '{generation, status}'
# 已到达但未登记开搬的移盘请求现在被拒，原按槽取档接口仍可用
curl -sS -X POST localhost:8000/jobs/demo-retired/move-sources \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$PERMIT_ID\"}"   # 409 permit_withdrawn
curl -sS localhost:8000/jobs/demo-retired/slots/3 -o slot3-still-readable.bin
# 重新放行：服务端再次全量读回核验，通过后签发世代号 +1 的新号
NEW_PERMIT=$(curl -sS -X POST localhost:8000/jobs/demo-retired/permit | jq -r .permit_id)
# 旧号既不能移盘也不能撤回新许可
curl -sS -X POST localhost:8000/jobs/demo-retired/move-sources \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$PERMIT_ID\"}"   # 409 stale_permit
# 新号正常移盘；开搬后再撤回会冲突并说明原因
curl -sS -X POST localhost:8000/jobs/demo-retired/move-sources \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$NEW_PERMIT\"}" | jq .
curl -sS -X POST localhost:8000/jobs/demo-retired/withdraw \
  -H 'Content-Type: application/json' -d "{\"permit_id\":\"$NEW_PERMIT\"}"  # 409 move_already_started
```

## 测试

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests -q
```

## 卷布局

```
preserve-volume/jobs/<job_id>/
  job.json       # 冻结的应保槽号、原字节 SHA-256、额度
  manifest.json  # 已存槽（占额依据）、当前许可（含 status/generation）、历史许可、移盘登记
  permit.json    # 当前退役许可（active / withdrawn）
  slots/<i>.bin  # 原字节
```

## 已知边界 / 未完成项

- 单卷单进程内以「卷根路径共享的进程级锁」串行化写；部署限定**单实例** Compose。
  多容器/多机共享同一卷时需要外部文件锁（`flock`）或改用数据库，**未实现**。
- 额度不足时不做扩容/换卷迁移，只保留进度并返回可续做的状态；**未实现**配额追加。
- 许可支持撤回与重新放行（世代递增），但**未实现**按槽分批签发；一次许可覆盖全部应保槽。
- 移盘登记只记录源镜像标签级进度，不做目录级回滚；中断续搬依赖 `.moved-<job_id>` 命名约定。
- 演示与测试用规则字节；真实录波格式解析不在范围内。

## 本次交付自测结果

- 单元 + HTTP 测试：`python -m pytest tests -q` → **31 passed**（原 16 项适配新契约后全绿，新增 15 项生命周期测试）。
- 本地起真实 uvicorn 跑 `demo/run_demo.sh` 全流程通过：保全→核验→许可→移盘→取档，以及第 7 段
  撤回叫停、撤回后取档、重新放行发新号、旧号 `stale_permit`、开搬后撤回 `move_already_started`。
- 重启持久化：杀进程后以同一卷重启，`GET /jobs/{id}` 仍返回 `permit_status`/`move`，旧号撤回/移盘均 409。
- 中断模拟：手工制造 `move=in_progress` + 一个源已改名的现场，重启后撤回返回 409，同许可续搬完成且不重复搬已搬文件。
- 并发：多线程同时发起移盘与撤回的测试中二者恰有一方失败，无「既撤回又开搬」。
