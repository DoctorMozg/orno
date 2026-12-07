"""Run an offline worktree pipeline, or add an optional agent and MCP tool."""

import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NotRequired, TextIO, TypedDict
from urllib.parse import urlsplit

import orno

PARTS = ("alpha", "beta")
INTEGRATION_BRANCH = "example/integration"
TOKEN_NAME = "ORNO_EXAMPLE_TOKEN"
DEMO_TOKEN = "demo-only-not-a-real-credential"
WRITE_FILE = r"""
import os
import sys
from pathlib import Path

Path(f'{os.environ["PART"]}.txt').write_text(sys.stdin.read(), encoding="utf-8", newline="\n")
# Use separate streams to demonstrate credential and privacy redaction independently.
print(os.environ["EXAMPLE_TOKEN"], file=sys.stderr)
print("example-contact", "example.test", sep=chr(64))
"""
VERIFY_FILES = r"""
import subprocess
import sys
from pathlib import Path

subprocess.run(["git", "diff", "--check", "HEAD^", "HEAD"], check=True)
files = [Path(f"{part}.txt") for part in sys.argv[1:]]
present = [path for path in files if path.is_file()]
if not present:
    raise SystemExit("no example files were merged")
for path in present:
    if path.read_text(encoding="utf-8") != f"{path.stem} is ready\n":
        raise SystemExit(f"unexpected content in {path.name}")
"""


class Options(argparse.Namespace):
    events: Path | None
    agent: bool
    model: str
    base_url: str | None
    mcp_url: str | None
    mcp_tool: str
    cancel: bool
    timeout: bool


class Summary(TypedDict):
    summary: str
    input_tokens: int
    output_tokens: int
    cost_usd: float | None


class Output(TypedDict):
    into: str
    head_sha: str
    files: dict[str, str]
    merged: list[str]
    agent: NotRequired[Summary]
    secret_redacted: bool
    contact_redacted: bool


def parse_args() -> Options:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=Path, help="write events to a new NDJSON file")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--agent", action="store_true", help="add a live OpenRouter summary"
    )
    mode.add_argument(
        "--cancel", action="store_true", help="cancel once the run starts"
    )
    mode.add_argument(
        "--timeout", action="store_true", help="force a wall-clock budget failure"
    )
    parser.add_argument("--model", default="openai/gpt-5-mini")
    parser.add_argument(
        "--base-url", help="loopback HTTP endpoint for a local model mock"
    )
    parser.add_argument("--mcp-url", help="optional HTTP MCP URL for --agent")
    parser.add_argument(
        "--mcp-tool", default="search_docs", help="one read-only MCP tool name"
    )
    options = Options()
    parser.parse_args(namespace=options)
    if options.agent and not os.environ.get("OPENROUTER_API_KEY"):
        parser.error("--agent requires OPENROUTER_API_KEY")
    if not options.agent and (options.base_url or options.mcp_url):
        parser.error("--base-url and --mcp-url require --agent")
    if options.mcp_url and not re.fullmatch(r"[\w-]+", options.mcp_tool, re.ASCII):
        parser.error("--mcp-tool must be one exact tool name")
    if options.base_url:
        try:
            endpoint = urlsplit(options.base_url)
            if endpoint.scheme != "http" or endpoint.hostname not in {
                "127.0.0.1",
                "localhost",
                "::1",
            }:
                parser.error("--base-url must be a loopback HTTP URL")
        except ValueError as error:
            parser.error(str(error))
    return options


def make_plan(ctx: orno.PlanContext, options: Options) -> orno.PlanSpec:
    plan: orno.PlanSpec = {
        "budget": {
            "max_agent_calls": 1,
            "max_cmd_calls": 4,
            "timeout_secs": 1 if options.timeout else 120,
        },
        "git": {
            "repo": ".",
            "max_worktrees": len(PARTS),
            "merge_into": [INTEGRATION_BRANCH],
        },
        "middleware": {
            "pii": {
                "recognizers": [{"id": "email", "kind": "email", "action": "redact"}]
            }
        },
        "commands": {
            "write": {
                "argv": [sys.executable, "-c", WRITE_FILE],
                "env": {"EXAMPLE_TOKEN": orno.secret(TOKEN_NAME)},
            },
            "verify": {
                "argv": [sys.executable, "-c", VERIFY_FILES, *PARTS],
                "timeout_secs": 15,
            },
            "show": {"argv": ["git", "show"]},
        },
    }
    if options.agent:
        tools: list[str] = []
        if options.mcp_url:
            plan["mcp_servers"] = {
                "reference": {
                    "transport": "http",
                    "url": options.mcp_url,
                    "call_timeout_secs": 15,
                    "auth": {"kind": "none"},
                }
            }
            tools.append(f"mcp.reference.{options.mcp_tool}")
        plan["agents"] = {
            "summarize": {
                "provider": "openrouter",
                "model": options.model,
                "base_url": options.base_url,
                "system": f"Summarize the changes in {ctx.env['PROJECT']} in one sentence.",
                "allowed_tools": tools,
                "middleware": {
                    "compression": {},
                    "context_budget": {
                        "window_tokens": 16000,
                        "completion_reserve": 2000,
                    },
                    "cache_telemetry": {},
                },
                "policy": {
                    "max_iterations": 4,
                    "max_total_tokens": 12000,
                    "max_tool_calls": 4,
                    "max_subagent_depth": 0,
                    # Orno requires both effects to enable an MCP tool.
                    "allow_mutations": bool(tools),
                    "allow_network": bool(tools),
                    "on_parse_error": "retry_once",
                },
                "output_schema": {
                    "type": "object",
                    "properties": {"summary": {"type": "string"}},
                    "required": ["summary"],
                    "additionalProperties": False,
                },
            }
        }
    return plan


def checked(result: orno.CommandResult, action: str) -> str:
    if not result.ok:
        raise RuntimeError(
            f"{action} failed (exit {result.exit_code}): {result.stderr.strip()}"
        )
    return result.stdout.strip()


async def integrate_files(ctx: orno.RunContext) -> orno.MergeResult:
    if ctx.worktree is None or ctx.merge is None:
        raise RuntimeError("this pipeline requires a Git worktree plan")
    trees = await asyncio.gather(
        *(
            ctx.worktree.create(part, base="main", phase="checkout", label=part)
            for part in PARTS
        )
    )
    writes = await asyncio.gather(
        *(
            ctx.cmd["write"](
                workspace=tree,
                stdin=f"{tree.name} is ready\n",
                env={"PART": tree.name},
                timeout_secs=15,
                phase="write",
                label=tree.name,
            )
            for tree in trees
        )
    )
    for tree, result in zip(trees, writes, strict=True):
        stdout = checked(result, f"writing {tree.name}")
        if stdout != "[REDACTED:EMAIL]" or result.stderr.strip() != "***":
            raise RuntimeError(
                "the worker did not redact the synthetic secret and contact"
            )
    # Orno commits each worktree's changes and verifies the merge before advancing the branch.
    merged = await ctx.merge(
        INTEGRATION_BRANCH,
        trees,
        verify="verify",
        message="Integrate example artifacts",
        phase="merge",
        label=INTEGRATION_BRANCH,
    )
    for entry in merged.results:
        if entry.status != "merged":
            raise RuntimeError(
                f"{entry.name}: {entry.status}: {entry.stderr_tail or ''}"
            )
    return merged


async def callback(ctx: orno.RunContext, options: Options) -> Output:
    if options.timeout:
        await asyncio.sleep(5)
        raise RuntimeError("the worker did not enforce the wall-clock budget")
    merged = await integrate_files(ctx)
    results = await asyncio.gather(
        *(
            ctx.cmd["show"](
                [f"{merged.into}:{part}.txt"],
                timeout_secs=15,
                phase="review",
                label=part,
            )
            for part in PARTS
        )
    )
    files = {
        f"{part}.txt": checked(result, f"reading {part}")
        for part, result in zip(PARTS, results, strict=True)
    }
    output: Output = {
        "into": merged.into,
        "head_sha": merged.head_sha,
        "files": files,
        "merged": [entry.name for entry in merged.results],
        "secret_redacted": True,
        "contact_redacted": True,
    }
    if options.agent:
        prompt = "Summarize these merged example artifacts."
        if options.mcp_url:
            prompt += " Use the configured read-only MCP tool to check the project terminology."
        agent = await ctx.agent["summarize"](
            prompt,
            input={"project": ctx.env["PROJECT"], "files": files},
            timeout_secs=90,
            phase="review",
            label="structured summary",
        )
        data = agent.json
        if not isinstance(data, dict) or not isinstance(
            summary := data.get("summary"), str
        ):
            raise RuntimeError("the agent did not return a summary")
        output["agent"] = {
            "summary": summary,
            "input_tokens": agent.usage.input_tokens,
            "output_tokens": agent.usage.output_tokens,
            "cost_usd": agent.usage.cost_usd,
        }
    return output


def initialize_git(repo: Path, env: dict[str, str]) -> None:
    git_env = {**env, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
    for args in (
        ("init", "--quiet", "--initial-branch=main", "--template="),
        ("config", "user.name", "Orno Example"),
        ("config", "user.email", "orno@example.invalid"),
        ("commit", "--quiet", "--allow-empty", "-m", "Initial commit"),
    ):
        subprocess.run(
            ["git", *args],
            cwd=repo,
            env=git_env,
            check=True,
            capture_output=True,
            text=True,
        )


async def run_example(options: Options, events: TextIO | None) -> Output:
    runtime_env = {
        name: os.environ[name]
        for name in ("PATH", "SystemRoot", "TEMP", "TMP", "TMPDIR")
        if name in os.environ
    }
    env = {"PROJECT": "Orno SDK demo"}
    worker_env = {**runtime_env, TOKEN_NAME: DEMO_TOKEN}
    secrets = [TOKEN_NAME]
    if options.agent:
        worker_env["OPENROUTER_API_KEY"] = os.environ["OPENROUTER_API_KEY"]
        secrets.append("OPENROUTER_API_KEY")

    with TemporaryDirectory(prefix="orno-python-") as directory:
        # Git inherits HOME from the worker; use a throwaway home for both Git invocations.
        runtime_env["HOME"] = worker_env["HOME"] = directory
        repo = Path(directory) / "repo"
        repo.mkdir()
        initialize_git(repo, runtime_env)

        def on_event(envelope: orno.EventEnvelope) -> None:
            if events is not None:
                print(json.dumps(envelope), file=events, flush=True)
            if options.cancel and envelope["event"]["type"] == "run_started":
                task.cancel()

        task = asyncio.create_task(
            orno.run(
                lambda ctx: make_plan(ctx, options),
                lambda ctx: callback(ctx, options),
                cwd=repo,
                env=env,
                worker_env=worker_env,
                secrets=secrets,
                on_event=on_event,
            )
        )
        return (await task).output


def main() -> int:
    options = parse_args()
    try:
        with (
            options.events.open("x", encoding="utf-8")
            if options.events
            else nullcontext()
        ) as events:
            output = asyncio.run(run_example(options, events))
    except (asyncio.CancelledError, KeyboardInterrupt):
        print("Orno run cancelled", file=sys.stderr)
        return 130
    except orno.OrnoError as error:
        print(
            json.dumps(
                {
                    "message": str(error),
                    "kind": error.kind,
                    "details": dict(error.details or {}),
                }
            ),
            file=sys.stderr,
        )
        return 1
    except subprocess.CalledProcessError as error:
        print(f"{error}: {error.stderr.strip()}", file=sys.stderr)
        return 1
    except (OSError, RuntimeError) as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
