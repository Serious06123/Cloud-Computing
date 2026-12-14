#!/usr/bin/env python3
"""CLI entrypoint for Enterprise Cold-Chain Operations Portal (FastAPI + PostgreSQL 16 + React SPA)."""

from __future__ import annotations

import argparse
import os
import uvicorn

from portal.app import create_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Enterprise Cold-Chain Operations Portal (:8090)")
    parser.add_argument("--host", default=os.getenv("PORTAL_HOST", "0.0.0.0"), help="Bind host")
    parser.add_argument("--port", type=int, default=int(os.getenv("PORTAL_PORT", "8090")), help="Bind port")
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL", "sqlite:///data/portal.db"), help="SQLAlchemy DB URL")
    parser.add_argument(
        "--kafka-broker",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"),
        help="Kafka Bootstrap Servers",
    )
    parser.add_argument(
        "--haproxy-stats-url",
        default=os.getenv("HAPROXY_STATS_URL", "http://74.176.209.42:8404/stats;csv"),
        help="HAProxy CSV stats endpoint on VM-1 Edge",
    )
    parser.add_argument("--backup-dir", default=os.getenv("BACKUP_DIR", "data/backups"), help="Directory for DB backups")
    parser.add_argument("--demo-mode", action="store_true", help="Run local offline demo simulation without Kafka/VM-1")
    args = parser.parse_args()

    app = create_app(
        database_url=args.database_url,
        kafka_bootstrap=args.kafka_broker,
        haproxy_stats_url=args.haproxy_stats_url,
        backup_dir=args.backup_dir,
        demo_mode=args.demo_mode or (os.getenv("PORTAL_DEMO_MODE", "false").lower() in ("1", "true", "yes")),
        start_workers=True,
    )

    uvicorn.run(app, host=args.host, port=args.port, workers=1, log_level="info")


if __name__ == "__main__":
    main()
