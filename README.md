
# Codex token-usage dashboard

Measure how many tokens a coding task uses across a session, with duplicate usage records identified before they inflate the totals.

The collector reads Codex session JSONL and writes its accounting tables to SQLite. The Streamlit dashboard shows usage by project, session, and model, with cached input and reasoning shown separately from the totals they belong to. Rate-limit observations are separate from token counts.

## Start with the demo

Use Python 3.13 from the repository root.

~~~sh
python -m pip install -r requirements.txt
python -m streamlit run app.py --server.address 127.0.0.1
~~~

The dashboard opens with the fabricated rollout in examples/demo_rollout.jsonl and stores it in data/demo.sqlite3. The fixture contains two distinct requests and one repeated cumulative snapshot. The total is 200 tokens across two events. Rerunning the collector keeps that total.

## Read local sessions

Copy config.example.json to config.json, set codex_home to your own Codex data directory, and enable the source. Restart the dashboard and select **Get latest token data**. This is a local-only configuration. The collector uses a separate data/usage.sqlite3 file and can enrich usage with session metadata from the local Codex state database. Both config and generated databases are ignored by Git.

## Test

~~~sh
python -m unittest discover -s tests -v
~~~

The accounting and reconciliation tests use fabricated records and temporary databases. The parser tracks cumulative counters and skips repeated values within a stream. Reconciliation handles duplicates when the same session file is observed more than once.

[Project write-up](https://curtispokrant.com/posts/coding-agent-token-usage-accounting-dashboard/)
