"""Add (or update) the agentmgr server in an OMP mcp.json, keeping all other servers."""
import json
import os
import sys

path, binary = sys.argv[1], sys.argv[2]
cfg = {}
if os.path.exists(path):
    with open(path) as f:
        cfg = json.load(f)
cfg.setdefault("mcpServers", {})["agentmgr"] = {"command": binary, "args": ["mcp"]}
tmp = path + ".tmp"
with open(tmp, "w") as f:
    json.dump(cfg, f, indent=2)
    f.write("\n")
os.replace(tmp, path)
print("agentmgr registered in", path, "- servers:", ", ".join(cfg["mcpServers"]))
