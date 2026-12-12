"""Command line: ``orderflow serve|migrate|export-schemas|reset-demo|dlq-replay``."""

import argparse
import asyncio
import logging
import sys
import time

log = logging.getLogger("orderflow.cli")


def _serve(name: str, host: str, port: int) -> None:
    import uvicorn

    from orderflow.shared.logs import configure_logging
    from orderflow.shared.metrics import start_metrics_server

    if name == "web":
        from orderflow.web.app import create_app
        from orderflow.web.settings import WebSettings

        web_settings = WebSettings()
        configure_logging("web", json_logs=web_settings.log_json, level=web_settings.log_level)
        start_metrics_server(web_settings.metrics_port)
        app = create_app(web_settings)
    else:
        from orderflow.apps import load
        from orderflow.shared.runtime import create_service_app

        definition, settings = load(name)
        configure_logging(name, json_logs=settings.log_json, level=settings.log_level)
        start_metrics_server(settings.metrics_port)
        app = create_service_app(definition, settings)
    uvicorn.run(
        app,
        host=host,
        port=port,
        proxy_headers=True,
        forwarded_allow_ips="*" if name == "web" else None,
        log_config=None,
        access_log=False,
    )


def _migrate(name: str, attempts: int = 30) -> None:
    from orderflow.shared.logs import configure_logging
    from orderflow.shared.migrations import upgrade
    from orderflow.shared.settings import Settings

    settings = Settings()
    configure_logging(name, json_logs=settings.log_json, level=settings.log_level)
    for attempt in range(1, attempts + 1):
        try:
            upgrade(name, settings.database_url)
            log.info("migrations applied", extra={"database_service": name})
            return
        except OSError as exc:  # database not reachable yet (compose start, rolling restart)
            log.warning("database not ready", extra={"attempt": attempt, "error": str(exc)})
            time.sleep(2)
    sys.exit(f"database for {name} not reachable")


def _reset_demo() -> None:
    import httpx

    from orderflow.web.settings import WebSettings

    settings = WebSettings()
    token = settings.admin_token.get_secret_value() if settings.admin_token else ""
    if not token:
        sys.exit("ORDERFLOW_ADMIN_TOKEN is not set")
    failed = False
    for url in [*settings.service_urls().values(), settings.self_url]:
        try:
            response = httpx.post(
                f"{url}/internal/reset", headers={"Authorization": f"Bearer {token}"}, timeout=30
            )
            print(url, response.status_code, response.text[:200])
            failed |= response.status_code != 200
        except httpx.HTTPError as exc:
            print(url, "error", exc)
            failed = True
    sys.exit(1 if failed else 0)


async def _dlq_replay(name: str, limit: int) -> int:
    """Move messages from a service's DLQ back into its main queue (after fixing the cause)."""
    import aio_pika

    from orderflow.shared.broker import dlq_name, queue_name
    from orderflow.shared.settings import Settings

    settings = Settings()
    connection = await aio_pika.connect_robust(settings.rabbitmq_url.get_secret_value())
    moved = 0
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        dlq = await channel.declare_queue(dlq_name(name), durable=True)
        while moved < limit:
            message = await dlq.get(no_ack=False, fail=False)
            if message is None:
                break
            headers = {
                k: v
                for k, v in (message.headers or {}).items()
                if k not in ("x-attempt", "x-death", "x-first-death-exchange")
            }
            await channel.default_exchange.publish(
                aio_pika.Message(
                    message.body,
                    headers=headers,
                    message_id=message.message_id,
                    correlation_id=message.correlation_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=queue_name(name),
            )
            await message.ack()
            moved += 1
    return moved


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="orderflow")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve", help="run one service (or the web front end)")
    serve.add_argument("service")
    serve.add_argument("--host", default="0.0.0.0")
    serve.add_argument("--port", type=int, default=8000)
    migrate = sub.add_parser("migrate", help="apply the migrations of one service")
    migrate.add_argument("service")
    sub.add_parser("export-schemas", help="write the JSON Schema snapshot of the contracts")
    sub.add_parser("reset-demo", help="nightly reset: every service empties and reseeds its data")
    replay = sub.add_parser("dlq-replay", help="move dead-lettered messages back to the queue")
    replay.add_argument("service")
    replay.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args(argv)

    if args.command == "serve":
        _serve(args.service, args.host, args.port)
    elif args.command == "migrate":
        _migrate(args.service)
    elif args.command == "export-schemas":
        from orderflow.contracts.schemas import export_schemas

        for path in export_schemas():
            print(path.name)
    elif args.command == "reset-demo":
        _reset_demo()
    elif args.command == "dlq-replay":
        print("moved", asyncio.run(_dlq_replay(args.service, args.limit)))


if __name__ == "__main__":
    main()
