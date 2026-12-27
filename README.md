# agent-deadman-watch — `<30MB` Zero-Dependency AI Agent Dead-Man's Switch

[![License: MIT](https://img.shields.io/badge/License-MIT-orange.svg)](LICENSE)
[![Python 3.10+ Stdlib Only](https://img.shields.io/badge/Python-3.10%2B%20Zero--Deps-blue.svg)](#quick-start)
[![Memory: <30MB](https://img.shields.io/badge/RAM-%3C30MB%20SQLite%20WAL-brightgreen.svg)](#why-this-exists)

> **A lightweight, zero-dependency Python + SQLite WAL dead-man's switch for cron jobs, n8n workflows, and autonomous AI agents — catches silent crashes, empty `200 OK` payloads, infinite loops, and runaway token spend without spinning up a 16GB observability stack.**

[**中文说明 (README_CN)**](README_CN.md) · [**Quick Start**](#quick-start) · [**Work With Me**](#connect--custom-projects)

![agent-deadman-watch Live Dark Dashboard](assets/preview.png)

---

## Why This Exists

Autonomous agents rarely crash loudly. Usually they silently freeze, return `200 OK` with `{}`, repeat the same stale output forever, or quietly burn through your API budget overnight.

`agent-deadman-watch` replaces heavy ClickHouse/Docker observability stacks with **one pure Python stdlib script (`<30MB` RAM)** that never touches your master LLM API keys.

### 5 Deterministic Zero-LLM Contract Checks + Zombie Sweep
1. **Non-zero exit code capture**: catches crashed scripts and failed sub-workflows immediately.
2. **Empty / tiny payload detection**: catches `200 OK` jobs that silently returned `{}` or processed `0` records.
3. **Required JSON dot-path contract**: verifies keys like `report.total` exist to catch upstream schema drift.
4. **Infinite-loop SHA-256 detector**: alerts when N consecutive runs (default `3`) emit the exact same output hash.
5. **Daily token & USD spend guard**: accumulates `cost_usd` per day and fires webhook alerts on soft-cap breach.
6. **Background zombie watchdog**: catches jobs that simply never checked in past their expected interval.

Built-in webhook formatters for **Feishu / Lark interactive cards**, **WeCom Markdown**, and **Generic JSON (Slack/Discord/ntfy/custom)**, plus a dark live dashboard (`/`) and printable monthly health report (`/api/report`).

---

## Quick Start

Requires **Python 3.10+** — zero `pip install`.

```bash
git clone https://github.com/HSG020/agent-deadman-watch.git
cd agent-deadman-watch

# Start the dashboard & watchdog
python3 deadman_watch.py --host 127.0.0.1 --port 8790 --db ./deadman.sqlite3
# Optional for production: add --admin-token "your-random-secret"
```

- Live dark status dashboard: `http://127.0.0.1:8790/`
- Printable monthly zero-miss proof report: `http://127.0.0.1:8790/api/report`
- Health check endpoint: `http://127.0.0.1:8790/api/health`

### Send a Heartbeat from Cron / n8n / Agent Script

```bash
curl -sS -X POST "http://127.0.0.1:8790/ping/daily-briefing-bot" \
  -H "Content-Type: application/json" \
  -d '{
    "exit_code": 0,
    "payload": {"status": "ok", "items": [1, 2, 3]},
    "tokens_used": 480,
    "cost_usd": 0.004,
    "summary": "Delivered 3 daily reports"
  }'
```

### Run End-to-End Automated Tests

```bash
python3 test_deadman.py
```

---

<!-- CONTACT:START -->
## Connect & Custom Projects

I open-source practical everyday tools freely so more builders can ship faster — while focusing my studio work on high-leverage custom builds: **AI workflow & agent systems, executive data cockpits, B2B product demo films, and interactive 3D/WebAR showcases**.

If this repo helped you, drop a ⭐ — and if you have a real business problem worth solving together, reach out anytime:

- **X / Twitter**: [@shbow77](https://x.com/shbow77) *(daily open-source drops, live build breakdowns & AI experiments)*
- **WeChat (微信)**: `DMTGAI20` *(note your project or "GitHub" when adding)*
- **Telegram**: [@kanyebow](https://t.me/kanyebow)
- **WhatsApp**: `@kanyebow`
- **Business Email**: [kanye@studio.kanyebow.com](mailto:kanye@studio.kanyebow.com)
- **Website & Portfolio**: [kanyebow.com](https://kanyebow.com) · [travisbow.com](https://travisbow.com)
- **390 Live Interactive Demos**: [demo.kanyebow.com](https://demo.kanyebow.com)
- **Ready-to-Install AI Agent Skills (Agensi.io)**: [Browse all 16 live skills (3 Free + 13 Paid) & 4 bundles](https://www.agensi.io/r/KANYEBOW?to=/creators/kanye-bow&utm_source=github)
- **Skills Comparison Hub & `llms.txt`**: [stack.travisbow.com/skills/](https://stack.travisbow.com/skills/) · [llms.txt](https://stack.travisbow.com/llms.txt)
- **Case Studies & Showreel**: [stack.travisbow.com/cases](https://stack.travisbow.com/cases)
- **中文自媒体通道**：微信公众号「**破维新境**」（回复 `开发` / `合作` / `学习` / `清单`）｜视频号「**黑士怪**」｜小红书「**小黑挖金机**」
<!-- CONTACT:END -->

---

## License

MIT License — see [LICENSE](LICENSE).
