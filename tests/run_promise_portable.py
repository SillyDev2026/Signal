#!/usr/bin/env python3
"""Execute the actual Promise implementation with a deterministic Luau scheduler."""
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parent.parent
source = (root / "Promise.lua").read_text(encoding="utf-8")
fixture = (root / "tests/PortablePromiseRegression.luau").read_text(encoding="utf-8")
preamble = """
local game = {GetService = function(_self, _name) return {} end}
local queue = {}
local currentTime = 0
local serial = 0
local cancelledCount = 0
local task = {}
local function schedule(seconds, callback, ...)
    serial += 1
    local item = {when = currentTime + seconds, id = serial, callback = callback, args = table.pack(...), cancelled = false}
    queue[#queue + 1] = item
    return item
end
task.spawn = function(callback, ...) return schedule(0, callback, ...) end
task.defer = task.spawn
task.delay = function(seconds, callback, ...) return schedule(seconds, callback, ...) end
task.cancel = function(item)
    if not item.cancelled then item.cancelled = true; cancelledCount += 1 end
end
local function advance(seconds)
    local target = currentTime + seconds
    local executions = 0
    while true do
        local index = nil
        local earliest = nil
        for i, item in ipairs(queue) do
            if item.when <= target and (earliest == nil or item.when < earliest.when or (item.when == earliest.when and item.id < earliest.id)) then
                index = i
                earliest = item
            end
        end
        if index == nil then break end
        table.remove(queue, index)
        currentTime = earliest.when
        if not earliest.cancelled then
            earliest.callback(table.unpack(earliest.args, 1, earliest.args.n))
            executions += 1
            assert(executions < 2000000, "Scheduler runaway")
        end
    end
    currentTime = target
end
local Promise = (function()
"""
with tempfile.TemporaryDirectory(prefix="signal-portable-") as folder:
    bundle = Path(folder) / "promise_ci.luau"
    bundle.write_text(preamble + source + "\nend)()\n" + fixture, encoding="utf-8")
    result = subprocess.run([sys.argv[1] if len(sys.argv) > 1 else "luau", str(bundle)])
    raise SystemExit(result.returncode)
