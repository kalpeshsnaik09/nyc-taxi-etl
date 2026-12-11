# AI Journal

> Template: fill each section from your own sessions. Keep it honest and specific: reviewers
> compare it against `ai_logs/`. If part of the scaffold came from a chat assistant, say so in
> section 2 and include that export in `ai_logs/`.

## 1. Agent and MCP setup
- Agent: Claude Code `<version>`, model `<model>`
- MCP servers (`.mcp.json`):
  - `duckdb` — `mcp-server-motherduck` in memory, used to profile the raw parquet over HTTPS
  - `duckdb-warehouse` — the same server, read-only on `data/warehouse.duckdb`, used to check pipeline output
  - `fetch` — `mcp-server-fetch`, used to read the TLC data dictionary and the Open-Meteo docs
- Context given to the agent: `CLAUDE.md` (invariants, gotchas, conventions), the assignment PDF, …

## 2. Key moments, in order
| # | When | What happened | Outcome |
|---|---|---|---|
| 1 | | | |

## 3. My 5 most useful prompts
1. **Prompt:** …
   **Why it worked:** …

## 4. Times the AI was wrong, and how I caught it (at least 3)
| # | What the AI did | How I caught it (test, query, reconciliation) | Fix |
|---|---|---|---|
| 1 | | | |

## 5. What I did not hand to the AI, and why
- …
