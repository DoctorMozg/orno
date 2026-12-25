//! A fake MCP server and the plan that uses it.

use super::*;

pub(super) const MCP_HEARTBEAT: &str = "INFO periodic fixture heartbeat completed";

pub(super) const MCP_NOVEL_LINE: &str = "ERROR preserved synthetic failure";

const MCP_FIXTURE: &str = r#"
import json
from pathlib import Path
import sys

path, mode = Path(sys.argv[1]), sys.argv[2]
if mode == "stderr_invalid":
    sys.stderr.buffer.write(b"bad \xff line\n" + b"x" * (1024 * 1024) +
                            b"OVERSIZED_STDERR_TAIL\nSTDERR_AFTER_INVALID\n")
    sys.stderr.buffer.flush()
print("server-stderr-canary@example.test", file=sys.stderr, flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif method == "tools/list":
        if mode == "discovery_error":
            err = {"code":-32603,"message":"DISCOVERY_DIAGNOSTIC_SENTINEL"}
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"error":err}), flush=True)
            continue
        schema = {"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        if mode == "pattern":
            schema["properties"]["message"]["pattern"] = "@"
        if mode == "numeric_field":
            schema["properties"]["details"] = {"type":"object","properties":{
                "private_id":{"type":["integer","string"]}},"required":["private_id"]}
            schema["required"].append("details")
        if mode == "sensitive_schema":
            schema["properties"]["message"]["description"] = "Schema fixture " * 12 + "schema-owner@example.test"
        if mode == "nested_target":
            endpoint = {"type":"object","properties":{"endpoint":{"type":"string"}},"required":["endpoint"]}
            route = {"type":"object","properties":{"targets":{"type":"array","items":endpoint}},"required":["targets"]}
            schema["properties"]["route"] = route
            schema["required"].append("route")
        result = {"tools":[{"name":"echo","description":"Synthetic fixture","inputSchema":schema}]}
    elif method == "tools/call":
        assert msg["params"]["name"] == "echo"
        with path.open("a") as received:
            received.write(json.dumps(msg["params"]["arguments"]) + "\n")
        print("SHARED_MCP_STDERR_SENTINEL", file=sys.stderr, flush=True)
        if mode == "success":
            print("malformed-decoder-canary@example.test", flush=True)
        if mode in ("protocol_error", "protocol_error_fields"):
            err = {"code":-32603,"message":"safe context for rpc-reject-canary@example.test before retry"}
            if mode == "protocol_error_fields":
                err["data"] = {"private_id":"RPC_SYNTHETIC_ID","label":"safe RPC sibling"}
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"error":err}), flush=True)
            continue
        if mode in ("repeat", "summary_repeat"):
            repeated = 18 if mode == "summary_repeat" else 90
            contents = "INFO periodic fixture heartbeat completed\n" * repeated + "ERROR preserved synthetic failure"
            if mode == "summary_repeat":
                contents = "INFO summary canary U8SUMMARYTOKEN safely retained neighbor\n" + contents
        elif mode == "env_error":
            import os
            contents = ("credentials rejected: " + os.environ["GITHUB_TOKEN"] +
                        " and " + os.environ["UPSTREAM_ID"])
        elif mode == "tool_error":
            contents = "x"*83 + " rejected-mcp-canary@example.test"
        else:
            contents = "x"*83 + " returned-mcp-canary@example.test"
        result = {"content":[{"type":"text","text":contents}],"isError":mode in ("tool_error", "env_error")}
        if mode.startswith("field_"):
            structured = {"private_id":"MCP_SYNTHETIC_STRUCTURED_ID","label":"structured neighbor"}
            text_json = {"private_id":"MCP_SYNTHETIC_TEXT_ID","label":"text neighbor"}
            blocks = []
            if mode not in ("field_structured_only", "field_structured_error", "field_split", "field_split_error"):
                blocks.append("plain neighbor")
            if mode in ("field_copies", "field_exact_copy"):
                blocks.append(json.dumps(structured))
            if mode == "field_copies":
                text_copy = {"private_id":"MCP_SYNTHETIC_COPY_ID","label":"distinct text copy neighbor"}
                blocks.append(json.dumps(text_copy))
            if mode == "field_block_later_text":
                blocks.append(json.dumps({"label":"safe earlier JSON neighbor"}))
            if mode in ("field_copies", "field_exact_copy", "field_json_error", "field_block_later_text"):
                blocks.append(json.dumps(text_json))
            if mode in ("field_split", "field_split_error", "field_mixed_split"):
                blocks.extend(json.dumps(text_json, indent=2).splitlines())
            if mode in ("field_multiline", "field_multiline_error"):
                blocks = ["fixture prose start\nfixture prose end\nsafe neighboring line",
                          json.dumps(text_json, indent=2)]
            if mode in ("field_compact_success", "field_compact_error", "field_compact_structured"):
                blocks = [] if mode == "field_compact_structured" else [
                    json.dumps(text_json, indent=2).replace('"label":', '"label" :')
                ]
            if mode == "field_compact_structured":
                structured["label"] = "structured neighbor\nMCP_SYNTHETIC_RENDER_MARKER"
            if mode in ("field_embedded", "field_embedded_error", "field_embedded_duplicate"):
                document = json.dumps(text_json)
                if mode == "field_embedded_duplicate":
                    blocks = ["fixture prose start\nfixture prose end",
                              "safe intro\n" + document + "\nsafe outro", document]
                else:
                    blocks = ["safe intro\n" + document + "\nsafe outro"]
            if mode == "field_inline":
                blocks = ["fixture prose start\nfixture prose end\nsafe intro " +
                          json.dumps(text_json) + " safe outro"]
            if mode == "field_repeat_key":
                blocks = ['{"parent":{"private_id":"MCP_SYNTHETIC_REPEATED_KEY_ID"},'
                          '"par\\u0065nt":{"label":"safe replacement"}}']
            if mode == "field_scalar_error":
                blocks = ['"fixture scalar payload for exact cap"']
            if mode == "field_numeric_scalar":
                blocks = ["123"]
            if mode == "field_decimal_scalar":
                blocks = ["9007199254740993.0"]
            if mode == "field_prefixed_numeric_error":
                blocks = ["error: 123"]
            if mode in ("field_large_number", "field_large_number_error", "field_number_control"):
                number = "1" if mode == "field_number_control" else "1e400"
                blocks = ['safe intro {"private_id":"MCP_SYNTHETIC_LARGE_NUMBER_ID",'
                          '"value":' + number + '} safe outro']
            result = {"content":[{"type":"text","text":block} for block in blocks],
                      "isError":mode.endswith("_error")}
            if mode not in ("field_json_error", "field_split", "field_split_error", "field_compact_success", "field_compact_error", "field_multiline", "field_multiline_error", "field_embedded", "field_embedded_error", "field_embedded_duplicate", "field_inline", "field_repeat_key", "field_scalar_error", "field_numeric_scalar", "field_decimal_scalar", "field_prefixed_numeric_error", "field_large_number", "field_large_number_error", "field_number_control"):
                result["structuredContent"] = (
                    {"label":"clean structured neighbor"} if mode == "field_block_later_text"
                    else structured
                )
            if mode == "field_copies":
                result["structuredContent"] = {"private_id":"MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID",
                                               "label":"distinct structured neighbor"}
        if mode in ("layout_ambiguous", "layout_precision", "layout_equal", "layout_redacted", "layout_true_copy", "layout_compact"):
            blocks, structured = {
                "layout_ambiguous": (['{"x":1,"x":2}', '{"a":1}'], {"a":1}),
                "layout_precision": (['{"amount":1.00000000000000001}'], {"amount":1.0}),
                "layout_equal": (['{"amount":1.00}'], {"amount":1.0}),
                "layout_redacted": (['{"id":"A"}'], {"id":"B"}),
                "layout_true_copy": (['{"id":"A"}'], {"id":"A"}),
                "layout_compact": (['{\n'
                                    '  "amount": 1.00000000000000001,\n'
                                    '  "nested" : { "keep" : [ 1, 2 ] },\n'
                                    r'  "label": "\u000aMCP_SYNTHETIC_RENDER_MARKER"' '\n}',
                                    '{\n  "other" : 42\n}'], None),
            }[mode]
            result = {"content":[{"type":"text","text":block} for block in blocks]}
            if structured is not None:
                result["structuredContent"] = structured
        if mode in ("layout_distinct", "layout_copy"):
            result = {"content":[{"type":"text","text":"  preserved prose  "},
                                 {"type":"text","text":' { "b": 2, "a": 1 }  '}],
                      "structuredContent":{"a":1,"b":2} if mode == "layout_copy" else {"a":3}}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

pub(super) fn mcp_plan(url: &str, dir: &Path, mode: &str) -> Value {
    let script = dir.join("server.py");
    std::fs::write(&script, MCP_FIXTURE).unwrap();
    let mut plan = spec(url, &["mcp.fake.echo"]);
    plan["mcp_servers"] = json!({
        "fake":{"transport":"stdio","command":["python3",script,dir.join("mcp.jsonl"),mode]}
    });
    plan
}
