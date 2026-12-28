# chronos-sdk

Python client and worker for [Chronos](https://github.com/Vartika222/chronos), a durable workflow engine on Postgres. Standard library only.

```bash
pip install chronos-sdk
```

You need a Chronos server. With Docker, from a clone of the repository: `docker compose up --build`.

```python
from chronos import Client, Worker

c = Client("http://localhost:8080")
c.register_workflow({"name": "hello", "steps": [
    {"id": "greet", "queue": "py"},
    {"id": "shout", "queue": "py", "depends_on": ["greet"]},
]})
run = c.start("hello", {"name": "Ada"})

Worker(c, "w1", ["py"], {
    "greet": lambda t: f"hi {t.input['name']}",
    "shout": lambda t: t.result("greet").upper(),
}).run()  # until Ctrl-C
```

If this process dies in the middle of a step, another worker runs the step again once its 30-second lease expires. So a step can run more than once: pass `t.idempotency_key`, the same on every try, to anything that charges, sends or creates.

- `t.remember("llm-1", call)` saves an expensive call's result, so a retry doesn't pay for it twice.
- Raise `RetryAfter("busy", 30)` to retry in 30 seconds, or `NonRetryable("bad card")` to give up.
- `c.signal(run, "approved", {"by": "ana"})` completes a step that waits for that signal.

The [main README](https://github.com/Vartika222/chronos#readme) covers step types, undo steps, schedules and conditions.
