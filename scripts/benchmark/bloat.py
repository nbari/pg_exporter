"""Measure the production bloat query in a disposable local PostgreSQL database."""

import argparse
import json
import os
from pathlib import Path
import signal
import statistics
import subprocess
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("heaps", nargs="?", type=int, default=300)
    args = parser.parse_args()
    if args.heaps < 1:
        parser.error("heaps must be positive")

    host = os.environ.get("PG_HOST", "localhost")
    if host not in {"localhost", "127.0.0.1", "::1", "postgres"}:
        parser.error("use localhost or the dev container's postgres service")
    connection = ["-h", host, "-p", os.environ.get("PG_PORT", "5432"), "-U", "postgres"]
    env = os.environ.copy()
    env.pop("PGHOSTADDR", None)
    env.pop("PGSERVICE", None)
    env.setdefault("PGPASSWORD", "postgres")
    db = f"bloat_bench_{uuid.uuid4().hex}"
    root = Path(__file__).resolve().parents[2]
    sql_dir = root / "src/collectors/bloat"
    estimates = (sql_dir / "stats.sql").read_text() + (sql_dir / "estimates.sql").read_text()

    def run(tool, *args, **kwargs):
        return subprocess.run([tool, *connection, *args], env=env, check=True, text=True, **kwargs)

    def sql(statement):
        return run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db,
                   input=statement, stdout=subprocess.PIPE).stdout

    def terminate(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    run("createdb", "--maintenance-db=postgres", "--template=template0", db)
    try:
        print(f"PostgreSQL {sql('SHOW server_version').strip()} | "
              f"{args.heaps} heaps, {2 * args.heaps} B-tree indexes | top-N 25", flush=True)
        # Commit in batches so fixture creation stays within the lock budget.
        for first in range(1, args.heaps + 1, 50):
            last = min(first + 49, args.heaps)
            sql(f"""DO $$ BEGIN FOR i IN {first}..{last} LOOP
                EXECUTE format('CREATE TABLE b%s (id int PRIMARY KEY, payload text, recorded bigint)
                                WITH (autovacuum_enabled=false)', i);
                EXECUTE format('INSERT INTO b%s SELECT v, repeat(chr(65 + v %% 26), 50), v * 100
                                FROM generate_series(1,40) v', i);
                EXECUTE format('CREATE INDEX ON b%s(recorded)', i);
            END LOOP; END $$;""")
        sql("ANALYZE")
        for role in ("postgres", "pg_monitor"):
            statement = f"""SET ROLE {role};
                SET statement_timeout = '10s';
                PREPARE estimate(int) AS {estimates};
                EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE estimate(25);"""
            sql(statement)  # Warm the catalog and exclude this run from the median.
            plans = [json.loads(sql(statement))[0] for _ in range(5)]
            ms = statistics.median(plan["Execution Time"] for plan in plans)
            temp_blocks = max(plan["Plan"]["Temp Written Blocks"] for plan in plans)
            print(f"{role:10}  median execution {ms:8.2f} ms  "
                  f"max temp blocks written {temp_blocks}", flush=True)
    finally:
        run("dropdb", "--maintenance-db=postgres", db)


if __name__ == "__main__":
    main()
