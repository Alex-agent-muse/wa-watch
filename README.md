# wa-watch — 通用 WhatsApp 工具

WhatsApp 命令行工具：登录、发信息、收信息、监控会话。
基于 Baileys（@whiskeysockets/baileys），MIT 开源。
真实数据/登录态只留本地、绝不进仓库（`data/` 已在 .gitignore 排除）。

## 命令一览

```bash
wa login                     # 扫码登录（终端二维码 + data/qr.png），登录态持久化
wa status [--online]         # 登录状态/账号/消息库与规则数；--online 真连一次验证
wa send <号码> <文本>        # 经 watch 守护进程发消息（见下「单连接」），等回执
wa inbox [--limit N]         # 最近落盘消息（全部会话，默认 20）
wa read <号码> [--limit N]   # 与某号码的落盘消息
wa watch                     # 长驻守护：全部新消息落盘，通知走本地队列+hook
wa rules [list|init]         # 看规则 / 用示例初始化 data/rules.json
wa dry-run                   # 自测：规则/发送队列/进程锁（不登录、不真发）
wa --help
./run.sh {start|stop|status} # watch 守护的后台启停（在 wa/ 目录下）
```

数据目录：`$WA_HOME` 或工具目录下的 `data/`
（`auth/` 登录态、`messages.jsonl` 消息库、`state.json` 去重与规则阶段、
`rules.json` 规则、`notifications.jsonl` 通知队列、`send-queue.jsonl`/
`send-results.jsonl` 发送队列与回执、`watch.lock` 进程锁、`wa.log` 日志、`qr.png` 二维码）。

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
6. 登录失效（logged out）：删 `data/auth/` 后重新 `wa login`。

## 单连接：发送走守护进程

同一登录态只能开一个 WhatsApp 连接：第二个进程连进来会把第一个踢掉
（440），还可能损坏密钥、漏消息。所以只有 `wa watch`（或 watch 停着时的
`wa login`）开连接；`wa send` 不自己连，而是把消息写进
`data/send-queue.jsonl`，由 watch 守护进程发送并把回执写到
`data/send-results.jsonl`，`wa send` 等到回执才退出。watch 没在跑时
`wa send` 直接报错提示先启动，绝不偷偷自连。`data/watch.lock` 进程锁
防止双开 watch；watch 运行中 `wa login` / `wa status --online` 也会被拒绝。
守护进程重启不会重发已回执的消息（按回执去重）；断线期间排队的消息
等重连后自动发出。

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
agent 被 hook 唤醒后判断再手动回复。其他消息只落盘+通知。
消息按 id 去重；断线在守护进程内自动重连（指数退避，最高 60 秒），
重连失败不退出进程、会写通知队列告警。

## 通知（本地队列 + hook）

watch 收到新消息时把一条 JSON 追加到 `data/notifications.jsonl`
（时间、类型、号码、文本、规则名、阶段、note、suggestedReply），
同时写 `data/wa.log`。外部 hook/脚本可定时读队列中水位
（`data/notify-watermark`）之后的新条目：
有新条目才唤醒 agent，无新条目静默。agent 被唤醒后读原文核实、
判断后用 `wa send` 手动回复（默认 notify-only，不自动回复）。

通知是 at-least-once：通知条目先写队列、成功后才把消息标 seen 并保存
状态，写失败则不标 seen、等重投重试，不会静默丢失。规则正则写错不会
被吞：watch 启动时会校验全部规则，错误写进通知队列（`rule_error`），
单条消息命中坏正则时通知里带 `ruleErrors`。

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
