# wa-watch — 通用 WhatsApp 工具

WhatsApp 命令行工具：登录、发信息、收信息、监控会话。
基于 Baileys（@whiskeysockets/baileys），MIT 开源。
真实数据/登录态只留本地、绝不进仓库（`data/` 已在 .gitignore 排除）。

## 命令一览

```bash
wa login                     # 扫码登录（终端二维码 + data/qr.png），登录态持久化
wa status [--online]         # 登录状态/账号/消息库与规则数；--online 真连一次验证
wa send [--advance <msgId>] [--force] [--] <号码> <文本>  # 经守护进程发，等回执
                               # --advance 必须带你看过的 pending 提议 msgId，
                               # 无 pending/不一致拒绝入队；正文末尾的
                               # --advance/--force 会报错，要原样发用 -- 分隔
wa check <号码>              # onWhatsApp 查注册（经守护进程，不发消息；
                               # 退出码 0 存在/1 明确不存在/5 查询无结果）
wa send --cancel <队列id>    # 取消还没发出的排队消息
wa inbox [--limit N]         # 最近落盘消息（全部会话，默认 20）
wa read <号码> [--limit N]   # 与某号码的落盘消息
wa watch                     # 长驻守护：全部新消息落盘，通知走本地队列+hook
wa rules [list|init]         # 看规则（含阶段/待推进）/ 用示例初始化
wa rules confirm <规则名>    # 把规则推进到待确认的 proposedNextStage
wa rules reset <规则名> [阶段] # 重置规则阶段（默认 initialStage）
wa dry-run                   # 自测：规则/发送队列/进程锁（不登录、不真发）
wa --help
./run.sh {start|stop|status} # watch 守护的后台启停（在 wa/ 目录下）
```

数据目录：`$WA_DATA`（旧名 `$WA_HOME`，`WA_DATA` 优先）或工具目录下的 `data/`（权限 0700，队列文件 0600：
能写发送队列就等于能以该账号发消息）
（`auth/` 登录态、`messages.jsonl` 消息库、`state.json` 去重与规则阶段、
`rules.json` 规则、`notifications.jsonl` 通知队列、`notify-retry.jsonl`
通知重试、`notify-seq` 通知序号（独立持久化，队列轮转不回退）、`send-queue.jsonl`/`send-results.jsonl`/`send-cancels.jsonl`
发送队列/回执/取消、`watch.lock` 进程锁、`heartbeat` 心跳、`wa.log` 日志、
`qr.png` 二维码）。

## 安装

```bash
git clone https://github.com/Alex-agent-muse/wa-watch.git
cd wa-watch && npm install
```

## 首次扫码登录步骤

1. `wa login`
2. 终端打印二维码，同时保存 `data/qr.png`（日志打印路径）。
3. 手机 WhatsApp → 设置 → 已连接的设备 → 连接设备，扫码。
4. 成功后打印账号，登录态存 `data/auth/`，之后免扫码。
5. `wa rules init` 生成规则（示例规则，号码为占位符，改成自己的），
   `./run.sh start` 后台监控。
6. 登录失效（logged out，断开码 401）：删 `data/auth/` 后重新 `wa login`。
   注意断开码 500 不是登录失效证据（见下「断开码分类」），不要因 500 删登录态。

## 单连接：发送走守护进程

同一登录态只能开一个 WhatsApp 连接：第二个进程连进来会把第一个踢掉
（440），还可能损坏密钥、漏消息。所以只有 `wa watch`（或 watch 停着时的
`wa login`）开连接；`wa send` 不自己连，而是把消息写进
`data/send-queue.jsonl`，由 watch 守护进程发送并把回执写到
`data/send-results.jsonl`，`wa send` 等到回执才退出。watch 没在跑时
`wa send` 直接报错提示先启动，绝不偷偷自连。`data/watch.lock` 进程锁
防止双开 watch；watch 运行中 `wa login` / `wa status --online` 也会被拒绝。
守护进程重启不会重发已回执的消息（按回执去重）；重启前入队、没有
回执的条目状态不明（上一进程可能已发但回执没写成），一律写 expired
回执、不发送。排队消息带 2 分钟 TTL：
过期或被取消的条目写 `ok:false`（expired/cancelled）回执、绝不迟发；
`wa send` 等回执超时会把条目标记取消，避免重试时双发；相同号码+文本
2 分钟内去重。发送成功先在内存记下 id 再写回执：回执写失败时 drain
进入进程级 halt（只告警一次、退避重试写欠下的回执，写成功才恢复），
绝不重发、也不每秒刷告警。回执 `ok:true` 只表示交给了 WhatsApp
socket，不代表对方已收到/已读。队列与回执中超过 24 小时的已回执
条目会被定期清理。

## 自动回复规则（rules.json，不写死代码）

每条规则按号码匹配一个状态机：`stages` 里每阶段一组 `transitions`，
按顺序首个命中的生效；`when` 支持 `any`/`all`/`none` 正则数组、
`signals`+`minSignals` 肯定信号计数、`priceBetween` 价格区间；
`default` 是兜底。

**自动回复默认关闭**：规则必须显式写 `"autoReply": true`，且命中的
transition 有非空 `reply`，才会自动回复。没写 `autoReply`（或为 false）
时，`reply`/`suggestedReply` 文案只作为建议出现在通知里，由人/agent
判断后手动发送。示例规则就是关闭状态。
规则可增删改，改完重启 watch 生效。第一条规则示例见
`rules.example.json`（示例：包车价格谈判，号码/价格为占位符——
确认细节→还价文案；同意/还价/坚持→wait 文案+通知；异常→只通知不回复）。

默认就是 notify-only：规则只给阶段判断与建议文案，不自动回复；
agent 被 hook 唤醒后判断再手动回复。**notify-only 不自动推进阶段**：
通知里给 `proposedNextStage` 与 `msgId`，推进必须显式——
`wa send --advance <msgId>`（绑定你看过的那条提议，新消息覆盖后
旧 msgId 拒绝入队、不匹配会发通知）回执成功、或发送与
`suggestedReply` 完全一致的文本、或 `wa rules confirm <名> [msgId]`；普通 `wa send`（如「请稍等」）不推进。
每条新消息都会覆盖或清除旧的 pending 提议，过期提议不会被后来的
无关发送误推进。`wa rules reset <名>` 可重置。
自动回复模式下阶段也只在自动回复真正发出后推进。坏正则的 transition
整条不命中，任何正则错误都会禁止自动回复；`rules.json` 解析失败时
watch 发 `rule_error` 通知并拒绝启动（不会静默变成 0 条规则），
`next` 指向不存在的阶段会被校验报错。
其他消息只落盘+通知。消息按 id 去重；规则字段类型（`any` 必须是
正则数组等）会被校验并指出哪条规则哪个字段错，不会抛裸 TypeError。
断线在守护进程内自动重连（指数退避，最高 60 秒，连接稳定 60 秒后
才重置退避与失败计数；连上几秒又断会继续计数）。断开码分类：
440（别处同登录态在连）停重连并通知，不互踢，退出码 10；
403 通知后退出等人工，退出码 10；
401（loggedOut）才是真登录失效、需删 `data/auth` 重扫，退出码 11；
**500 不是 bad session 的证据**——Baileys 也用 500 表示普通 WebSocket/
stream 错误，所以 500 按可重试处理，连续 5 次 500 才停下等人工检查
（退出码 12），且不建议删登录态；
515 立即重连不告警，但连续 515 有上限、超限改退避，防零间隔循环。
普通断线连续失败 3 次才发 `connection_error`，稳定恢复后发
`connection_restored`，防刷屏。发送加了 socket 超时，卡住的
`sendMessage` 不会无限堵住队列（超时错误会注明消息可能已送达）。

## 通知（本地队列 + hook）

watch 收到新消息时把一条 JSON 追加到 `data/notifications.jsonl`
（时间、类型、号码、文本、规则名、阶段、note、suggestedReply），
同时写 `data/wa.log`。外部 hook/脚本可定时读队列中水位
（`data/notify-watermark`）之后的新条目：
有新条目才唤醒 agent，无新条目静默。agent 被唤醒后读原文核实、
判断后用 `wa send` 手动回复（默认 notify-only，不自动回复）。

通知是 at-least-once：每条通知带单调 `seq`（独立文件 `notify-seq`
持久化，队列被清空/轮转后重启也不会从 1 重来；消费端请按
msgId/seq 集合去重，不要只用「seq 大于水位」），消息类通知带 `msgId`。
通知条目先写队列、成功后才把消息标 seen 并保存状态；队列写失败则
条目落盘到 `notify-retry.jsonl`；两处都写失败（如磁盘满）则进内存
重试列表，守护进程每 30 秒 flush，并周期性对账补发（不只启动时）；
消息落盘本身失败时原消息也进内存重试队列。对账只看最近 24 小时
（seen 只留最近 2000 条、旧通知无 msgId，无界对账会把古董消息当
新消息补发），补发条目带原消息时间 `at` 与 `reconciled: true`，
规则号码照常过规则判断——不依赖 WhatsApp 重投。规则正则写错不会被吞：watch 启动时会校验全部
规则，错误写进通知队列（`rule_error`），单条消息命中坏正则时通知里
带 `ruleErrors`。
守护进程每 30 秒写 `data/heartbeat`（含 `connected`/
`lastConnectedAt`/`disconnectedSince`）。`watchdog.py` 由 hook
每轮轮询调用（示例见 `examples/wa-notify-watch.sh`，约 90 秒一轮，
无异常静默零 token）：以 `data/watch.pid` 是否存在（`run.sh start`
写、`run.sh stop` 删）或 `watch.lock` 的**活**持有者判断 watch
本应在运行——不能只看锁文件：干净退出的守护会删锁，只看锁会把
「已死」误判成「主动停止」（2026-12-29 守护断线后退出、无人
发现约 21 小时的事故即源于此）；反过来，已死持有者留下的旧锁
也不算「本应在运行」，否则 `run.sh stop` 删了 `watch.pid` 也停
不住 watchdog。`run.sh stop` 同时清掉已死持有者的旧锁，stop
就是真停。**覆盖范围**：直接 `node wa.js watch`
启动（不经 `run.sh`）没有 `watch.pid`，活着时靠锁做健康检查，
但干净退出删锁后 watchdog 会当作主动停止、不会拉起；要保证
退出/重启后自动拉起必须用 `./run.sh start`。例外：watchdog
介入一个活着但挂死的非 `run.sh` 守护时，会先补写 `watch.pid`
再停旧进程，拉起失败也保留监督与周期告警，不会只报一次
`restart_failed` 就变 `not_supposed` 静默。`wa login` /
`wa status --online` 持锁时（锁里带 `command` 字段）watchdog
不杀、不重启、静默等待；`run.sh stop` 同样查 `command`，
非 `watch` 锁绝不发信号（只删 `watch.pid` 落实停止意图）。
进程已死、心跳超过 5 分钟未更新或不可读（30 秒一跳，容忍
10 跳）、或 `connected=false` 超过 10 分钟（守护内重连退避
上限 60 秒）时，watchdog 自动重启：持有者还活着但挂死/长断线
时先停旧进程（TERM，超时 KILL，每次发信号前核 pid+procStart
防 pid 复用误杀；不走 `run.sh stop`，避免删 `watch.pid` 后
启动失败变永久静默），再 `run.sh start` 拉起，并严格验证
新持有者与重启前不同、心跳 pid 等于新持有者（`run.sh start`
在持有者活着时是空操作报成功，不能当重启成功）。重启意图先
落盘再执行，watchdog 中途被杀也绕不过冷却/上限；状态文件
瞬时读错误不重置、不重启、告警。重启冷却 5 分钟、每小时
最多 3 次防自旋；达上限进入 gave-up 退避（6 小时起、翻倍、
24 小时封顶，到期只探活重启一次，失败再退避），不再每小时
烧 3 次。单次自愈成功静默；重启失败/反复断开告警一次，
terminal/gave-up 状态持续期间每 3 小时重告警，不永久静默。
启动宽限 2 分钟对活着的持有者也生效（新守护拿锁后首跳未写
不误报）。VM 重启后 `watch.pid` 还在、进程不在，首轮轮询即
自动拉起。hook 里 `watchdog.py` 不存在/执行失败也会告警
（标记去重、状态持续期间每 3 小时重告警），不会静默失去
监督。hook 调用 watchdog 的超时（150 秒）大于其最坏耗时
（停旧进程 15 秒 + 重启命令 60 秒 + 验证 20 秒），守护经
`setsid` 启动、重启命令独立 session，hook 超时杀进程组也
带不走刚拉起的守护。
终端停止（401 登出/403/440 被顶/连续 500/规则文件坏）只有
watch 守护会写 `data/terminal-stop.json`（`login`/`status`
不写不清除），watchdog 只告警、绝不自动重启，避免与另一
会话互踢或反复撞已登出/受限账号；标记不可读（损坏/IO 错误）
或格式不对（合法 JSON 但缺守护必写的 `at` 字段）同样只告警
不重启，标记写失败时守护把 terminal 记录进 heartbeat 兜底。
标记在 watch 重新启动时清除、watch 成功连上后也清除。
`run.sh stop` 同样核 pid+procStart（watch.pid 回退路径核
cmdline），pid 被复用时绝不误杀，并清掉已死持有者的旧锁。
守护挂死时 JS 里的 SIGTERM 处理收不到信号，`stop` 等 5 秒
（`WA_STOP_TERM_SECS`）后核身份再 KILL、等 5 秒
（`WA_STOP_KILL_SECS`），确认进程真死了才打印 `stopped`
并删锁；仍停不掉则不打印 `stopped`、exit 非零、保留
`watch.pid`/`watch.lock`。
**环境变量名冲突**：watchdog/hook 里 `WA_HOME`=安装目录、
`WA_DATA`=数据目录，`wa.js` 旧版却把 `WA_HOME` 当数据目录；
hook 环境透传给重启子进程曾让新守护把安装根目录当数据目录
（空 auth、0 规则、锁/心跳写错位置，2026-12-30 实测）。
现在 watchdog 重启子进程清掉 `WA_HOME` 并设 `WA_DATA`=真实
数据目录，`run.sh` 同样净化后再起守护，`wa.js` 也改
`WA_DATA` 优先于 `WA_HOME`，三层防透传。阈值可用
`WA_WATCHDOG_*` 环境变量调整（见 `watchdog.py` 头注释），
测试在 `tests/test_watchdog.py`。
**重连挂死**：Baileys 的 `connectTimeoutMs` 只管 WebSocket
打开，握手在那之后挂住时既不 open 也不 close，守护内重连和
watchdog 拉起都会无限等（2026-12-30 两次实证，靠手动重启
恢复）。现在每次连接尝试有总期限（默认 60 秒，
`WA_CONNECT_ATTEMPT_TIMEOUT_MS` 可调，下限 5 秒），期限内没
open/close（扫码配对时新 QR 刷新期限）就终止挂死 socket、
按退避重试，旧 socket 的迟到事件忽略、重试只排一个。
群消息无 session 解密失败时 Baileys 内部 `sendRetryRequest`
被服务器以 bad-request 拒绝，只记日志、不再每次重连发一条
`daemon_error` 通知；其它 bad-request 照常通知。

## 安全边界

- 只用于自己的 WhatsApp 账号。Baileys 是非官方协议，
  可能触发 WhatsApp 风控（限制已连接设备、临时封号等）：
  低频使用，不群发、不批量加陌生人、不营销。
- 自动回复默认关，显式 `autoReply: true` 才开，且只限 `rules.json`
  配置的号码与文案；规则层面
  绝不付款、绝不承诺预订/成交、绝不发送个人信息
  （护照、证件、财务信息等）。成交与否永远由账号主人决定。
- `data/`（登录态、消息库、真实规则）只留本地，绝不提交仓库/分享。
- 用完监控记得 `./run.sh stop`。

## LID 寻址与查询限流

WhatsApp 现在用 LID 寻址：首发前经 `onWhatsApp` 解析，入站 `@lid`
消息用 `senderPn` 还原手机号，号码↔LID 映射缓存于 `data/lid-map.json`
（双向，`wa read`/规则按手机号匹配，缓存命中不再查询）。
查询 10 秒超时（超时不算发送不确定）；查询无结果只报「无结果重试」，
`onWhatsApp` 返回空数组才报未注册，返回 undefined 是查询失败重试。未映射 LID 发送者记为 `lid:<digits>`（不是手机号），可用 `wa send lid:<digits> <文本>` 直接回复该会话、`wa read lid:<digits>` 查看。映射缓存 30 天过期重查；首发限流计数持久化、缓存命中也计数。`wa check` 默认限 60 次/小时、
陌生号码首发限 20 个/天（`WA_CHECK_PER_HOUR` /
`WA_FIRST_CONTACT_PER_DAY` 可调），防触发风控。

## 入站媒体下载

入站图片/视频/文档/音频先落盘通知（`media.status:pending`），再由守护进程
流式下载到 `data/media/<msgId>.<ext>`（目录 0700、文件 0600；扩展名只按
mimetype 白名单，不用发送方文件名；msgId 做路径消毒），完成后补发
`media_ready`/`media_failed` 通知带路径——下载崩溃/超时不丢消息。下载在后台
进行，不阻塞同批后续消息；超时是硬截止（下载器不返回、流中途卡住都算），
到时销毁流、删临时文件。流式计数超上限同样销毁，不整载内存。默认单文件
上限 20MB（`WA_MEDIA_MAX_BYTES`）、陌生人媒体总配额 500MB
（`WA_MEDIA_TOTAL_MAX_BYTES`，规则内发送者豁免；并发下载按启动顺序预留配额、落盘前重算用量，谎报大小也
不会一起超额；后台下载并发上限 3，`WA_MEDIA_CONCURRENCY` 可调）、保留 30 天（`WA_MEDIA_RETENTION_DAYS`，只删本工具
命名的文件，目录里的其他文件不动也不计配额）；`WA_MEDIA_DIR` 改目录，
`WA_MEDIA_DOWNLOAD=0` 关闭，下载超时 `WA_MEDIA_TIMEOUT_MS` 默认 60 秒。
viewOnce 媒体默认不下载只记收到（嵌套包装与媒体自带 viewOnce 标记都识别，
记录带 `media.viewOnce`；`WA_MEDIA_VIEWONCE=1` 才下载）。守护进程中途死亡
留下的 pending 媒体会在启动/周期检查时恢复标记 `media_failed`（原始
media key 不保存、无法续传，需请发送者重发）。
`wa read`/`wa inbox` 显示路径；下载失败只记 `mediaError`，不阻塞消息。
注意：只保存下载后的文件，不存原始 media key——功能上线前收到的媒体
无法补下载。
