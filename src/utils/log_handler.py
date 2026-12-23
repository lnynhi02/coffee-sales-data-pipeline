import sys
import json
import traceback

from loguru import logger

from src.utils.paths import LOG_DIR

_configured = False


def json_sink(message) -> None:
    # Service/component come from each record (logger.bind), not from the handler,
    # so several modules can share the same handler in one process.
    record = message.record
    service = record["extra"].get("service") or "unknown"
    component = record["extra"].get("component") or "unknown"
    day = record["time"].strftime("%Y-%m-%d")

    log_path = LOG_DIR / day / service
    log_path.mkdir(parents=True, exist_ok=True)

    log_file_path = log_path / f"{component}.jsonl"

    data = {
        "ts": record["time"].isoformat(),
        "level": record["level"].name,
        "service": record["extra"].get("service"),
        "component": record["extra"].get("component"),
        "event": record["extra"].get("event"),
        "request_id": record["extra"].get("request_id"),
        "order_id": record["extra"].get("order_id"),
        "message": record["message"],
        "meta": record["extra"].get("meta"),
        "exception": record["extra"].get("exception"),
    }

    with open(log_file_path, "a", encoding="utf-8") as file:
        file.write(json.dumps(data, ensure_ascii=False, default=str) + "\n")


def patch_record(record: dict) -> dict:
    extra = record["extra"]

    nested = extra.pop("extra", None)
    if isinstance(nested, dict):
        for k, v in nested.items():
            extra.setdefault(k, v)

    extra.setdefault("service", "unknown")
    extra.setdefault("event", None)
    extra.setdefault("component", "unknown")
    extra.setdefault("request_id", None)
    extra.setdefault("order_id", None)
    extra.setdefault("meta", None)

    # Format the traceback here: the patcher runs before enqueue, and the traceback is dropped once queued
    exc = record["exception"]
    extra["exception"] = (
        "".join(traceback.format_exception(exc.type, exc.value, exc.traceback)) if exc else None
    )

    return record


def _configure_handlers() -> None:
    """Add the console and JSON handlers once per process."""
    global _configured
    if _configured:
        return
    _configured = True

    logger.remove()

    logger.configure(patcher=patch_record)

    # Console
    logger.add(
        sys.stdout,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
            "<level>{level:<7}</level> | "
            "{extra[service]:<16} | {extra[component]:<24} | "
            "{extra[event]} | "
            "order={extra[order_id]} | "
            "msg=\"{message}\" | "
            "meta={extra[meta]}"
        ),
        level="INFO",
        enqueue=True,
    )

    # JSON business log
    logger.add(
        json_sink,
        level="INFO",
        enqueue=True,
    )


def setup_logger(service: str, component: str):
    _configure_handlers()

    return logger.bind(
        service=service,
        component=component,
    )
