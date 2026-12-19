"""Phase 8 proof, rerunnable: drive the real chronos-mcp binary over stdio, as Claude Desktop does.
It starts a py-research run, sees it waiting for approval, approves it, and prints the outcome.

    CHRONOS_URL=http://localhost:8080 uv run mcp_demo.py path/to/chronos-mcp

Needs a chronos-server, `agent.py register` and a running `agent.py worker`.
"""

import json
import os
import subprocess
import sys
import time

proc = subprocess.Popen([sys.argv[1]], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=os.environ)
ids = iter(range(1, 1_000_000))


def rpc(method, params=None):
    msg = {"jsonrpc": "2.0", "id": next(ids), "method": method, "params": params or {}}
    proc.stdin.write(json.dumps(msg) + "\n")
    proc.stdin.flush()
    resp = json.loads(proc.stdout.readline())
    if "error" in resp:
        sys.exit(f"{method}: {resp['error']}")
    return resp["result"]


def tool(name, **args):
    r = rpc("tools/call", {"name": name, "arguments": args})
    if r.get("isError"):
        sys.exit(f"{name}: {r['content'][0]['text']}")
    print(f"-> {name}({json.dumps(args)})")
    return r["structuredContent"]


def wait(run, done):
    for _ in range(600):  # polls quietly: get_execution is called but not printed each time
        x = rpc("tools/call", {"name": "get_execution", "arguments": {"execution_id": run}})["structuredContent"]
        if done(x):
            print(f"-> get_execution: {x['status']}, steps " + ", ".join(f"{s['step_id']}={s['status']}" for s in x["steps"]))
            return x
        time.sleep(0.1)
    sys.exit(f"timed out: {x}")


rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "mcp_demo", "version": "1"}})
proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
print("tools:", ", ".join(t["name"] for t in rpc("tools/list")["tools"]))

run = tool("start_workflow", workflow="py-research", input={"topic": "Postgres as a job queue"})["execution_id"]
x = wait(run, lambda x: any(s["step_id"] == "approve" and s["status"] == "WAITING" for s in x["steps"]))
print("   waiting for approval; research said:", next(s["output"] for s in x["steps"] if s["step_id"] == "research")[:80])
tool("send_signal", execution_id=run, signal="approval", payload={"approved": True, "by": "mcp_demo"})
x = wait(run, lambda x: x["status"] not in ("RUNNING", "COMPENSATING"))
events = tool("get_history", execution_id=run)["events"]
print(f"   {x['status']}: {len(events)} history events; LLM calls={x['usage']['calls']} "
      f"tokens={x['usage']['input_tokens']}+{x['usage']['output_tokens']} cost=${x['usage']['cost_usd']:.6f}")
proc.stdin.close()
proc.wait(5)
sys.exit(0 if x["status"] == "COMPLETED" else 1)
