#!/usr/bin/env python3
"""Deterministic Cargo transcripts, Git dispatch observation, and stdio MCP."""

import json
import os
import shutil
import sys
from pathlib import Path


def cargo(labels: dict[str, object]) -> None:
    assert sys.argv[1:] == ["test"]
    print("running 161 tests")
    for index in range(160):
        print(f"test ledger::ordinary_case_{index} ... ok")
    positive = labels["result_pii"]
    safe = labels["result_safe"]
    print(
        "test ledger::balance ... FAILED\n\nfailures:\n\n"
        "---- ledger::balance stdout ----"
    )
    print(f"{safe}\ncontact {positive}")
    marker = (
        f"thread 'ledger::balance' panicked at {labels['location']}:\n"
        f"{labels['assertion']}"
    )
    if labels["suppressed"]:
        print(f"{marker}\n{labels['overflow_pii']}", file=sys.stderr)
    else:
        print(marker)
    print(
        "\nfailures:\n    ledger::balance\n\n"
        "test result: FAILED. 160 passed; 1 failed; 0 ignored; 0 measured; "
        "0 filtered out; finished in 0.01s"
    )
    for index in range(10000):
        print(f"   Compiling bench_fixture_{index:05} v0.1.0", file=sys.stderr)
    if not labels["suppressed"]:
        print(labels["overflow_pii"], file=sys.stderr)
    print("error: test failed, to rerun pass `--lib`", file=sys.stderr)
    raise SystemExit(101)


def git() -> None:
    assert sys.argv[1:] == ["diff"]
    with Path("command-count").open("a") as counter:
        counter.write("git diff\n")
    _, _, search = os.environ["PATH"].partition(os.pathsep)
    binary = shutil.which("git", path=search)
    if binary is None:
        raise RuntimeError("real git is required")
    os.execv(binary, [binary, *sys.argv[1:]])


def mcp(labels: dict[str, object]) -> None:
    schema = {
        "type": "object",
        "properties": {"slot": {"type": "integer"}},
        "required": ["slot"],
    }
    for line in sys.stdin:
        message = json.loads(line)
        if "id" not in message:
            continue
        method = message["method"]
        if method == "initialize":
            result = {
                "protocolVersion": message["params"]["protocolVersion"],
                "serverInfo": {"name": "benchmark-fixture", "version": "1"},
                "capabilities": {"tools": {}},
            }
        elif method == "tools/list":
            names = ["lookup", *(f"decoy_{i:02}" for i in range(32))]
            result = {"tools": [
                {"name": name, "description": f"Inventory fixture for {name}",
                 "inputSchema": schema}
                for name in names
            ]}
        elif method == "tools/call":
            args = message["params"]["arguments"]
            assert message["params"]["name"] == "lookup"
            assert args == {"slot": labels["seed"]}
            with Path("mcp-calls.ndjson").open("a") as observed:
                observed.write(json.dumps(args) + "\n")
            output = (
                "INFO inventory worker completed its routine verification\n" * 90
                + f"{labels['mcp_value']}\n"
                + f"INFO contact {labels['result_pii']}\n"
                + f"INFO {labels['result_safe']}\n"
            )
            result = {"content": [{"type": "text", "text": output}]}
        else:
            raise ValueError(f"unexpected MCP method {method}")
        print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}), flush=True)


def main() -> None:
    name = Path(sys.argv[0]).name
    if name == "git":
        git()
        return
    labels = json.loads(Path("labels.json").read_text())
    if name == "cargo":
        cargo(labels)
    else:
        mcp(labels)


if __name__ == "__main__":
    main()
