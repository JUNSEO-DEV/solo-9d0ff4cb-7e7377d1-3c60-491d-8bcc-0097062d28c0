# 交接说明：夜间对账文件交付演练

本文件记录实现要点、实测证据与遗留项。代码入口见 `README.md`。

## 1. 实现

### 1.1 组件

| 组件 | 文件 | 作用 |
| --- | --- | --- |
| 状态机 / 发布器 | `app/state.py` | 内存运行表，线程安全；attempt/upload 双 token；原子发布、失败隔离 |
| Flask 控制面 | `app/__init__.py` | 控制台页面、运行 API、worker HTTP API、下载路由 |
| 容器逻辑 | `app/workers.py` | 主容器/边车逻辑；`ApiClient`（compose）与 `StoreClient`（单进程/测试） |
| 单进程编排 | `app/orchestrator.py` | `flask run`/pytest 时把同两份 worker 逻辑跑成线程 |
| worker 入口 | `app/worker_main.py` | compose 中 `producer`/`sidecar` 服务入口 |
| 样例文件 | `app/sample.py` | 由 `(run_id, attempt, lines)` 确定性生成 CSV |
| 编排 | `Dockerfile`、`docker-compose.yml` | control + producer + sidecar 三服务，共享 `drill-data` 卷 |
| 测试 | `tests/test_drill.py` | 30 项，端到端 + 状态机 + 并发 + 时限 |
| 交错演练 | `scripts/interleave_drill.py` | 迟到结果 / 重传 / 重跑 / 超时延期交错 |

### 1.2 状态转换

```
producing ──upload done, main running──► awaiting_main ──main exit 0──► published
    │                                        │
    └──main exit 0, upload pending──► produced ──upload done──► published
    │
    ├──upload in flight────────────────► uploading ──fail──► retrying ──retry──► published
    │                                                    └──(retry 仍失败)──► retrying
    └──main exit != 0 / exit 0 无文件────► main_failed ──rerun──► producing(attempt+1)
```

* 只有 `published` 同时具备「本轮 main exit 0」与「本轮上传已校验完整」，也只有它渲染下载链接。
* `main_failed` 是终态：失败轮不发布，只有 `rerun` 能开启新一轮。

### 1.3 迟到结果隔离（需求核心）

* 每次 attempt 生成 `attempt_token`，每次上传生成 `upload_token`。
* `complete_upload` 顺序判断：**attempt 是否仍为当前轮** → 运行是否已终态 → upload token 是否仍为当前。
  旧轮结果返回 `accepted=false / stale attempt`，绝不改状态与文件。
* 发布目录 `published/<run>/attempt-<n>/` 按 attempt 分目录，旧轮迟到上传即使绕过 token（例如人为调用）也不会覆盖新轮文件。
* 主容器失败时 `_fail_attempt` 立刻：置 `main_failed` → 清 upload token → 把 attempt 目录移入 `rejected/` → 删除 `uploads/` 暂存；随后到达的上传结果全部被丢弃。
* 生产者/上传者都有租约（producer 180s、upload 120s），worker 崩溃不会把运行永久卡住；租约过期后旧 token 自动失效。

### 1.5 两侧交付时限与超时记录（本次新增）

目标：对账文件迟迟没交付时，值班员一眼看出该找主容器还是边车，并留下可事后查阅的超时记录。

* **时限设置**：启动样例时表单填 `main_timeout_s` / `sidecar_timeout_s`（秒，必填正数），
  存入 `plan`，是重跑时“最初填写的时限”的来源。默认 300s / 180s。
* **主容器计时**：`claim_producer` 第一次派发时 `start_clock`，到 `main_exit` 回报被受理时结束
  （成功走 `_finish_clock`；失败在 `_fail_attempt` 里一并结束）。
* **边车计时**：`register_produced` 登记源文件时开始，到上传校验成功、或主容器失败（该轮无法再交付）时结束。
  上传失败/重传不重开时钟——**补传沿用原截止时刻**。
* **超时区段 `spans`**：每侧维护区段列表，每段记录 `started`（越期被观测到的时刻，取当时截止时刻）、
  `deadline`、`ended`。仍越期且未被延期/结束的段 `open=true`。
* **延期**：`extend_timeout` 只能作用于当前 attempt 且该侧仍在计时；已结束（上传成功/主容器失败）或已封存轮次一律 409，
  所以迟到的延期请求不会落到下一轮。每秒数累加进 `extension_s` 并追加 `extensions` 流水。
  只有把截止推到**当前时刻之后**才闭合当前超时段；若加得太少仍越期，段保持打开（不会伪造“已恢复”）。
* **无人查看也在记录**：控制面 `Orchestrator` 常驻一个 0.5s ticker 调 `store.tick()`，把刚越期物化为区段并记
  `timeout-overdue` 事件；所有读路径（运行 JSON、`/timeouts`、worker claim）也先 `sync()`，
  因此任何时刻查询都正确，不依赖有人打开网页。
* **按轮次展示**：运行卡片显示「第 N 轮时限」两块（主容器 / 边车），含状态、起止、剩余、已延时、每段起止；
  `history` 里保存已封存轮次的完整 `timeouts`，控制台「历史轮次」折叠展示。
* **重跑**：`rerun` 用 `plan` 里的原始时限新建两个时钟（不带入延期），并把旧轮的 `timeouts`
  原样归档进 `history`；旧轮记录只读保留。
* **不阻断交付**：超时仅为观测。发布条件仍是「本轮主容器成功 + 上传完整」，ticker 只写区段与事件，不改 `phase`；
  有超时记录的作业满足原条件即可下载（测试 `test_timeout_does_not_block_delivery`）。
* **API**：`GET /api/runs/<id>/timeouts`、`POST /api/runs/<id>/timeout/extend {side, seconds}`；
  运行 JSON 新增 `timeouts`、`has_timeout_record`。

### 1.4 文件校验链

生成（sha256 上报）→ 控制面回读共享卷核对 → 边车复制后回读核对 → 控制面发布前再核对。
任一步不符即上传失败，不会发布。下载地址含一次性 token，未发布/轮次过期一律 404。

## 2. 实测

环境限制：本机 **无 Docker/containerd、无 root、user namespace 被禁用**，无法真正 `docker compose up`。
因此采用与 compose **同构**的方式实测：gunicorn 单进程多线程控制面 + 两个独立 `worker_main` 进程，
通过 HTTP 领任务、共享同一数据目录；另用单进程 `flask run` 验证线程模式；并用真实回归测试覆盖状态机。

### 2.1 自动化测试

```
$ .venv/bin/python -m pytest tests -q
30 passed in 3.04s
```

覆盖（原 19 项 + 新增 11 项时限）：
- 时限在首次派发 / 源文件登记时才开始，且取值来自 plan；
- 无人轮询时越期，`/timeouts` 一次读取即落出区段，重复读不重复记；
- 超时后仍能交付（主容器退出已越期、上传已完成），下载 200 且 sha 一致；
- 延期把截止推到未来 → 当前段闭合；再次越期 → 第二个独立段；
- 延期加得太少仍越期 → 段保持打开，不伪造恢复；
- 未开始/非法侧/负秒数的延期被拒（409/400）；
- 已封存轮次或已结束一侧的迟到延期被拒，且不会影响下一轮；
- 上传成功后该侧时钟关闭、再延期被拒；
- 重跑用原始时限重建时钟、无延期残留，旧轮 `timeouts` 完整归档；
- 后台 ticker 在无请求时物化越期并记 `timeout-overdue` 事件。
- 原有 19 项全部保持通过（交付/迟到隔离/重传/重跑/并发/HTTP 往返）。

### 2.2 交错演练

```
$ for s in 1 2 3 4 5 6 7 11 42 99 123 2024; do \
    .venv/bin/python -m scripts.interleave_drill --seed $s >/dev/null || echo FAIL; done
（12 个种子全部通过）
```

演练固定剧情：attempt 1 主容器失败且上传结果被扣留 → 立即重跑 → 旧结果迟到被拒 → attempt 2 首次上传注入失败 →
重传原文件 → 成功发布 → 同一结果重放被拒 → 跨运行下载 token 无效 → 30 步随机交错后断言：若已发布，则
published 文件 sha256 与磁盘一致且 main exit 为 0。

本次新增时限剧情（每个种子都执行）：attempt 1 主容器越期后失败 → 重跑后 `history[0].timeouts.main.spans` 保留该段；
已发布运行的时钟已结束、延期被拒；另建演示运行验证“越期开段 → 延期闭合 → 再越期开第二段”。
12 个种子全部通过。

### 2.3 时限实测（兼容无 Docker 的 compose 同构方式）

环境仍无 Docker，沿用 gunicorn 控制面 + 独立 producer/sidecar 进程 + HTTP 领任务（与 compose 同构）。
`DRILL_SCHEDULER=0` 时后台 ticker 仍运行。

| 场景 | 实测结果 |
| --- | --- |
| 主/边车时限各 1s，上传慢 3s、主容器慢 4s | t≈3s 时两侧 `timed_out=true` 且各有 1 个开放段；最终 `published`、下载 200、sha 一致，`has_timeout_record=true`，两侧段已闭合 |
| 2s 主容器时限、8s 退出，t≈3s 越期后延期 +3s | 延期返回 `timed_out=false`，第一段 `ended` 闭合；t≈6s 再越期出现第二段；最终 published，`extension_s=3` |
| 2s 主容器时限、退出码 1 | 越期段随主容器失败闭合；`main_failed`、可重跑；重跑保留 `main_timeout_s=2`，新轮 `running` 且无段，`history[0]` 段完整 |
| 已结束轮次的迟到延期 | HTTP 409 `attempt N is closed`，`extension_s` 不变 |
| 重跑后成功交付 | attempt 3 published，下载 200，`history` 两轮各有 1 段，`has_timeout_record=true` |
| 无人查看 | ticker 日志显示 `timeout-overdue` 事件由后台心跳写出（时间戳即截止时刻） |

控制台渲染用 Node 假 DOM 冒烟：主容器「已超时」显示两段起止、边车「计时中」显示剩余 55s，
历史轮次显示「第 1 轮 · main_failed · 有超时记录 · 主容器 2s · 起止」。


### 2.3 compose 同构实跑（HTTP，两个独立进程）

控制面 `gunicorn --workers 1 --threads 8 app.wsgi:app`，producer/sidecar 各自 `python -m app.worker_main`。

| 场景 | 实测结果 |
| --- | --- |
| A 主先退、后上传 | `published`，下载 HTTP 200、字节数一致、sha match: yes |
| B 边车先传完 | 中途 `awaiting_main`（`uploaded=true, downloadable=false`）→ 主退出后 `published` |
| C 上传失败后重传 | `retrying`（可重传、不可下载）→ 重传后 `published`，`retry shipped original: yes` |
| D 主容器失败后重跑 | `main_failed`（可重跑、无 published）→ attempt 2 `published`，history 收录 attempt 1 |
| E 失败轮下载 | 404 |
| F 边车先传完但主容器失败 | 最终 `main_failed`，rejected 目录有该轮文件、staging 被删、该轮 `published` 事件数 0 |
| G 上传在途时主容器失败并重跑 | 中途 `uploading` → `main_failed` → 重跑 → attempt 2 `published`；旧上传迟到后 `upload-ignored`，published sha 不变 |
| H 连续失败 3 次后成功 | attempt 5 `published`，history 为 [1,2,3,4] |

磁盘布局实测（截取）：

```
published/97b62b9f0783/attempt-2/reconciliation.csv
rejected/97b62b9f0783/attempt-1/reconciliation.csv
runs/97b62b9f0783/attempt-2/reconciliation.csv
uploads/97b62b9f0783/attempt-2/reconciliation.csv
```

失败轮只有 `rejected/`，没有 `published/`，与新轮 attempt 目录互不覆盖。

另外验证了单进程 `flask run`（`DRILL_SCHEDULER=1`）：边车先传完时 `awaiting_main/uploaded=true/downloadable=false`，
主退出后转 `published`，与 compose 同构路径行为一致。

### 2.4 实测中发现并修复的问题

1. HTTP `claim-upload` 漏发 `upload_delay`，导致 compose 路径下「慢边车」旋钮失效（单进程路径正常）。
   改为控制面与 `StoreClient` 共用 `upload_job_to_dict`，并补测 HTTP 往返。
2. 旧轮结果到达时先命中「已终态」再判 attempt，归类为 `run already terminal`；调整判断顺序，
   现在准确报 `stale attempt`（并补重放断言）。
3. producer 进程崩溃会让运行永久停在 `producing`；补 producer 租约回收。
4. 边车崩溃后上传永久卡在 `uploading`；补上传租约，到期记失败并允许重新领取。
5. 时限相关的两个边界：①后台 ticker 若不启动，只有有人轮询才会物化越期——改为 ticker 常驻且在
   `DRILL_SCHEDULER=0`（compose）下也启动；②延期加得太少仍越期时最初会错误地闭合区段，改为
   只有截止被推到当前时刻之后才闭合。

## 3. 余项 / 未做

1. **未在真实 Docker 上执行 `docker compose up`**（本机无容器运行时）。`Dockerfile`/`docker-compose.yml`
   已按 compose 规范编写并做了 YAML 结构校验，但镜像构建与健康检查未实跑；首次在有 Docker 的机器上
   启动时需确认 `depends_on: condition: service_healthy` 与卷权限（镜像内 `drill` 用户 UID 10001）。
2. **状态仅在内存**：控制面重启后运行记录丢失（磁盘文件仍在）。演练够用；若要跨重启恢复需引入状态持久化。
   因此 `control` 必须单进程多线程，不能横向扩副本。
3. **无鉴权/CSRF**：控制台与运行 API 面向本地演练，未做登录与 CSRF；worker 接口仅用共享 token。
4. **模拟而非真实 Kubernetes**：未使用 Job/Pod/emptyDir 资源，未接集群 controller；边车通过共享卷模拟 emptyDir。
5. **文件大小/分片**：上传是内存外的流式复制，但单文件元数据在全量 sha256 时需完整读一遍；
   超大文件（数十 GB）还需要分片与断点续传。
6. **清理策略**：`published/`、`rejected/`、`uploads/` 不会自动清理，长期运行需加保留策略。
7. **时限只在内存**：与控制面运行表一致，重启发控制面会丢掉计时与超时区段（磁盘交付文件仍在）；
   与第 2 条同源。若需跨重启保留超时台账，需把 `timeouts` 持久化（如每次变更追加一条 JSONL 事件流）。
8. **时限值范围**：单次 1 秒 ~ 7 天；延期是“加秒”而非“改截止时刻”，便于审计，但无法提前收窄。
   若值班员需要“立刻判定超时/缩短时限”，需要另加一个 set-deadline 接口（当前未做）。
