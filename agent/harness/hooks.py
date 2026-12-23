"""Observer hooks, not permission or control-flow gates."""
from collections import defaultdict
from copy import deepcopy


class HookRegistry:
    def __init__(self):
        self._callbacks = defaultdict(list)

    def register(self, event, callback):
        self._callbacks[event].append(callback)

    def emit(self, event, payload):
        """Observer failure is isolated, recorded by the caller, never grants access."""
        failures = []
        for callback in list(self._callbacks[event]) + list(self._callbacks["*"]):
            try:
                callback(deepcopy(payload))
            except Exception as exc:
                failures.append(type(exc).__name__)
        return failures
