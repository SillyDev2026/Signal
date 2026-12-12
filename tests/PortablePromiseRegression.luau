--!strict
-- Portable production Promise regression; scheduler and Promise are injected by run_promise_portable.py.
local passed = 0
local function test(name, callback)
    local ok, err = pcall(callback)
    if not ok then error("FAIL: " .. name .. " / " .. tostring(err), 0) end
    passed += 1
    print("PASS", name)
end

local function event()
    local listeners = {}
    local signal = {}
    function signal:Connect(callback)
        local entry = {callback = callback, Connected = true}
        listeners[#listeners + 1] = entry
        local connection = {Connected = true}
        function connection:Disconnect()
            self.Connected = false
            entry.Connected = false
        end
        return connection
    end
    function signal:Fire(value)
        for _, listener in ipairs(listeners) do
            if listener.Connected then listener.callback(value) end
        end
    end
    function signal:Active()
        local n = 0
        for _, listener in ipairs(listeners) do if listener.Connected then n += 1 end end
        return n
    end
    return signal
end

test("Fulfilled pending Promise forwards value without rejecting", function()
    local forwarded = nil
    local wrong = 0
    Promise.new(function(resolve) task.delay(1, resolve, 17) end)
        :andThen(nil, function() wrong += 1 end)
        :andThen(function(value) forwarded = value end)
    advance(0)
    assert(forwarded == nil)
    advance(1)
    assert(forwarded == 17 and wrong == 0)
end)

test("Empty event collection fulfills immediately", function()
    local result = nil
    Promise.fromEvents({}):andThen(function(value) result = value end)
    advance(0)
    assert(type(result) == "table" and #result == 0)
end)

test("One million duplicate source events cannot complete two-source Promise", function()
    local first = event()
    local second = event()
    local result = nil
    Promise.fromEvents({first, second}):andThen(function(value) result = value end)
    advance(0)
    assert(first:Active() == 1 and second:Active() == 1)
    for i = 1, 1000000 do first:Fire(i) end
    advance(0)
    assert(result == nil, "Duplicate events satisfied the second source")
    second:Fire("second")
    advance(0)
    assert(result and result[1][1] == 1 and result[2][1] == "second")
    assert(first:Active() == 0 and second:Active() == 0, "Subscriptions leaked after fulfillment")
    print("Promise duplicate-event stress: 1000000 source events checked")
end)

test("Failed event registration disconnects already registered sources", function()
    local first = event()
    local broken = {Connect = function() error("SIMULATED_CONNECT_FAILURE") end}
    local reason = nil
    Promise.fromEvents({first, broken}):catch(function(value) reason = value end)
    advance(0)
    assert(reason and string.find(tostring(reason), "SIMULATED_CONNECT_FAILURE") ~= nil)
    assert(first:Active() == 0)
end)

test("Malformed connection handle cleans previously registered listeners", function()
    local first = event()
    local invalid = {Connect = function() return 123 end}
    local reason = nil
    Promise.fromEvents({first, invalid}):catch(function(value) reason = value end)
    advance(0)
    assert(reason == "INVALID_EVENT_CONNECTION" and first:Active() == 0)
end)

test("Synchronous event delivery is disconnected after registration", function()
    local removed = 0
    local quick = {Connect = function(_, callback)
        callback(99)
        return {Disconnect = function() removed += 1 end}
    end}
    local value = nil
    Promise.fromEvent(quick):andThen(function(result) value = result end)
    advance(0)
    assert(value == 99 and removed == 1)
end)

test("Fast settlement cancels unnecessary timeout job", function()
    local start = cancelledCount
    local value = nil
    local failed = false
    Promise.timeOut(Promise.new(function(resolve) task.delay(1, resolve, "ok") end), 10)
        :andThen(function(result) value = result end, function() failed = true end)
    advance(1)
    assert(value == "ok" and not failed)
    assert(cancelledCount == start + 1, "Unused timeout job was not cancelled")
    advance(20)
    assert(value == "ok" and not failed)
end)

test("Unresolved promise times out and propagates rejection", function()
    local reason = nil
    Promise.timeOut(Promise.new(function() end), 0.1):catch(function(value) reason = value end)
    advance(0.2)
    assert(reason == "Promise timed out")
end)

print("Portable Promise runtime regression:", passed, "passed; 1000000 duplicate event operations")
