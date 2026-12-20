"""Install optional unread projections in bounded batches and compare one snapshot."""
import argparse
from contextlib import closing
import os
from pathlib import Path

import psycopg2


def verify(conn):
    with conn, conn.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("""
            SELECT count(*) FROM pg_trigger
            WHERE tgrelid IN ('private_messages'::regclass, 'private_message_user_deletes'::regclass)
              AND tgname IN ('capture_contact_v2','capture_unread_v2') AND tgenabled IN ('O','A')
        """)
        if cur.fetchone()[0] != 4:
            raise RuntimeError("Missing or disabled messaging projection triggers")
        cur.execute("""
            WITH expected AS (
                SELECT p.message_id, u.id AS account_id, p.sender_username AS sender,
                       p.timestamp, p.id, p.message_type, peer.id AS sender_id
                FROM private_messages p JOIN users u ON u.username=p.recipient_username
                  AND u.created_at<=p.timestamp
                JOIN users peer ON peer.username=p.sender_username AND peer.created_at<=p.timestamp
                WHERE p.seen_at IS NULL AND p.deleted_for_everyone IS FALSE
                  AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                    WHERE d.message_id=p.message_id AND d.username=p.recipient_username)
            ), totals AS (SELECT account_id,sender,count(*) AS total,sender_id FROM expected GROUP BY 1,2,4)
            SELECT EXISTS (
                (SELECT * FROM expected EXCEPT SELECT * FROM messaging_unread_items)
                UNION ALL (SELECT * FROM messaging_unread_items EXCEPT SELECT * FROM expected)
            ) OR EXISTS (
                (SELECT * FROM totals EXCEPT SELECT * FROM messaging_unread_counts)
                UNION ALL (SELECT * FROM messaging_unread_counts WHERE total>0 EXCEPT SELECT * FROM totals)
            )
        """)
        if cur.fetchone()[0]:
            raise RuntimeError("Unread projection differs from canonical messages")
        cur.execute("""
            WITH expected AS (
                SELECT DISTINCT ON (u.id,v.id) u.id AS viewer,v.id AS peer,p.timestamp,p.id
                FROM private_messages p
                JOIN users u ON u.username IN (p.sender_username,p.recipient_username)
                JOIN users v ON v.username IN (p.sender_username,p.recipient_username) AND u.id<>v.id
                WHERE p.deleted_for_everyone IS FALSE AND p.timestamp>=greatest(u.created_at,v.created_at)
                  AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                    WHERE d.message_id=p.message_id AND d.username=u.username)
                ORDER BY u.id,v.id,p.timestamp DESC,p.id DESC
            ), actual AS (SELECT account_id,peer_id,sent_at,row_id FROM messaging_contact_heads WHERE sent_at IS NOT NULL)
            SELECT EXISTS ((SELECT * FROM expected EXCEPT SELECT * FROM actual)
                 UNION ALL (SELECT * FROM actual EXCEPT SELECT * FROM expected))
        """)
        if cur.fetchone()[0]:
            raise RuntimeError("Contact projection differs from canonical messages")


def install(conn):
    with conn, conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout='3s'")
        cur.execute(Path(__file__).with_name("migrations").joinpath("messaging_unread.sql").read_text())
        cur.execute("SELECT max(id) FROM private_messages")
        ceiling = cur.fetchone()[0]
    last = 0
    while ceiling and last < ceiling:
        with conn, conn.cursor() as cur:
            cur.execute("""SELECT id,message_id FROM private_messages WHERE id>%s AND id<=%s
                           AND seen_at IS NULL AND deleted_for_everyone IS FALSE ORDER BY id LIMIT 250""",
                        (last, ceiling))
            batch = cur.fetchall()
            if not batch:
                break
            cur.execute("SELECT messaging_refresh_unread(mid) FROM unnest(%s::text[]) AS ids(mid)",
                        ([mid for _, mid in batch],))
            last = batch[-1][0]
    # The existing directional history index supports this bounded pair keyset.
    after = ("", "")
    while True:
        with conn, conn.cursor() as cur:
            cur.execute("""SELECT DISTINCT sender_username,recipient_username FROM private_messages
                           WHERE deleted_for_everyone IS FALSE AND (sender_username,recipient_username)>(%s,%s)
                           ORDER BY 1,2 LIMIT 100""", after)
            pairs = cur.fetchall()
            if not pairs:
                break
            for pair in pairs:
                cur.execute("SELECT messaging_refresh_pair(%s,%s)", pair)
            after = pairs[-1]
    verify(conn)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", action="store_true", help="Install triggers and backfill the projection")
    args = parser.parse_args()
    with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as connection:
        (install if args.install else verify)(connection)
