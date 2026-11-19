import json
import sys
from collections import Counter, defaultdict
from math import ceil


def percentile_summary(samples):
    ordered = sorted(samples)
    return {
        "samples": len(ordered),
        **{f"p{pct}_ms": ordered[ceil(len(ordered) * pct / 100) - 1] for pct in (50, 95, 99)},
    }


def summarize(lines):
    api = defaultdict(list)
    redis = defaultdict(list)
    counters = Counter()
    events = {}
    event_counters = defaultdict(Counter)
    counters.update(join_requests=0, app_rate_limited_requests=0, edge_rate_limited_requests=0)
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue
        match row.get("metric"):
            case "waiting_room_api":
                api[row["operation"]].append(row["api_ms"])
                counters["join_requests"] += row["join_requests"]
                counters["app_rate_limited_requests"] += row["rate_limited_requests"]
            case "waiting_room_redis":
                redis[row["operation"]].append(row["redis_operation_ms"])
                if "queue_length" in row:
                    event_id = row["event_id"]
                    events[event_id] = {
                        key: row[key] for key in
                        ("queue_length", "waiting_users", "active_sessions", "admission_rate")
                    }
                    event_counters[event_id].update({
                        key: row[key] for key in
                        ("admitted_users", "expired_waiting_sessions", "expired_active_leases")
                    })
            case "waiting_room_edge":
                if "REJECTED" in (row["limit_req"], row["limit_conn"]):
                    counters["edge_rate_limited_requests"] += 1

    return {
        "counters": counters,
        "api_latency": {key: percentile_summary(values) for key, values in api.items()},
        "redis_latency": {key: percentile_summary(values) for key, values in redis.items()},
        "events": {event: {**snapshot, **event_counters[event]} for event, snapshot in events.items()},
    }


if __name__ == "__main__":
    print(json.dumps(summarize(sys.stdin), indent=2))
