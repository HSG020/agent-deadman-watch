# agent-deadman-watch · `<30MB` 零依赖 AI Agent 静默断联「死人开关」

> 纯 Python 标准库 + SQLite WAL，实测常驻内存 `<30MB`，不托管客户主 API Key，专治定时脚本、n8n 工作流和 AI Agent 的「静默假死、200 空返回、死循环空转、费用飙升」。

[**English README**](README.md) · [**联系与定制合作**](#联系我与定制合作)

![agent-deadman-watch 暗黑实时监控台](assets/preview.png)

## 核心能力（5 项零 LLM 契约检验 + 僵尸超时巡检）
1. **非 `exit 0` 异常捕获**
2. **空输出 / 低字节阈值报警**（专抓返回 `200 OK` 但啥也没干的假成功）
3. **必需 JSON 点路径校验**（如 `report.total`，防上游字段漂移）
4. **重复死循环 SHA-256 吹哨**（连续 N 次输出哈希完全一致立即告警）
5. **每日 Token / 费用软上限告警**
6. **后台僵尸巡检线程**：超时未打卡自动触发 **飞书卡片 / 企业微信 Markdown / 通用 Webhook** 推送，自带暗黑看板（`/`）与可打印月度健康证明简报（`/api/report`）。

## 快速启动与测试

```bash
python3 deadman_watch.py --host 127.0.0.1 --port 8790 --db ./deadman.sqlite3
python3 test_deadman.py
```

---

<!-- CONTACT_CN:START -->
## 联系我与定制合作

日常顺手、通用、能帮到大家的小工具我会持续免费开源；如果你有更复杂、高价值的商业项目需要落地，欢迎直接找我聊：

- **专注方向**：企业 AI 工作流与多智能体落地 · 数据清洗与决策驾驶舱定制 · 商业产品演示片与 3D/WebAR 视觉交付
- **微信直连（WeChat）**：`DMTGAI20`（加好友备注来意或「开源」）
- **Telegram**：[@kanyebow](https://t.me/kanyebow)
- **WhatsApp**：`@kanyebow`
- **X / Twitter**：[@shbow77](https://x.com/shbow77)
- **商务合作邮箱**：[kanye@studio.kanyebow.com](mailto:kanye@studio.kanyebow.com)
- **个人官网 & 390 个在线体验站**：[kanyebow.com](https://kanyebow.com) · [travisbow.com](https://travisbow.com) · [demo.kanyebow.com](https://demo.kanyebow.com)
- **AI 技能商店与全量对比目录**：[Agensi 16 套技能（含 3 免费）与 4 套组合包](https://www.agensi.io/r/KANYEBOW?to=/creators/kanye-bow&utm_source=github_cn) · [技能对比页](https://stack.travisbow.com/skills/)
- **作品与案例展厅**：[stack.travisbow.com/cases](https://stack.travisbow.com/cases)
- **中文自媒体入口**：微信公众号「**破维新境**」（回复 `开发` / `合作` / `学习` / `清单`）｜视频号「**黑士怪**」｜小红书「**小黑挖金机**」
<!-- CONTACT_CN:END -->
