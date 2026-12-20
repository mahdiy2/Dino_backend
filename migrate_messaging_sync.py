"""Additive PostgreSQL migration. Backfill is resumable and never rewrites canonical data."""
from contextlib import closing
import os
from pathlib import Path
import psycopg2

TABLES = {
    "private_messages": "u.username IN (m.sender_username, m.recipient_username)",
    "group_messages": "u.username=m.sender_username",
    "group_message_recipients": "u.username=m.recipient_username",
}


def install_dispatch(conn):
    with conn, conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("migrations").joinpath("messaging_dispatch.sql").read_text())
        cur.execute("""SELECT id, message_id, kind, membership_version, created_at, available_at,
                              lease, attempts, error_class, completed_at FROM message_dispatch LIMIT 0""")
        cur.execute("""SELECT EXISTS (
            SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
            WHERE i.indrelid='message_dispatch'::regclass AND i.indisunique AND i.indisvalid
              AND i.indnkeyatts=1 AND i.indpred IS NULL AND a.attname='message_id')""")
        if not cur.fetchone()[0]:
            raise RuntimeError("Dispatch message IDs require an unconditional unique index")


def install(conn):
    install_dispatch(conn)
    with conn, conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("migrations").joinpath("messaging_sync_v2.sql").read_text())
    for table, condition in TABLES.items():
        last = 0
        kind = "private" if table == "private_messages" else "group"
        while True:
            with conn, conn.cursor() as cur:
                cur.execute(f"""WITH batch AS (SELECT * FROM {table} WHERE id>%s ORDER BY id LIMIT 500),
                    inserted AS (INSERT INTO messaging_changes(account_id, message_id, kind)
                        SELECT u.id, m.message_id, %s FROM batch m JOIN users u ON {condition}
                        ON CONFLICT DO NOTHING)
                    SELECT max(id) FROM batch""", (last, kind))
                last = cur.fetchone()[0]
            if last is None:
                break
        with conn, conn.cursor() as cur:
            cur.execute(f"""SELECT count(*) FROM {table} m JOIN users u ON {condition}
                            WHERE NOT EXISTS (SELECT 1 FROM messaging_changes c
                              WHERE c.account_id=u.id AND c.message_id=m.message_id)""")
            if cur.fetchone()[0]:
                raise RuntimeError(f"Incomplete sync index for {table}")


if __name__ == "__main__":
    with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as connection:
        install(connection)
