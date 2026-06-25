import threading

_lock = threading.Lock()
_counters: dict[str, int] = {
    "messages_processed": 0,
    "rules_fired": 0,
    "errors": 0,
}


def increment(name: str, amount: int = 1) -> None:
    with _lock:
        _counters[name] = _counters.get(name, 0) + amount


def get_metrics() -> dict[str, int]:
    with _lock:
        return dict(_counters)


def reset() -> None:
    with _lock:
        for key in _counters:
            _counters[key] = 0
