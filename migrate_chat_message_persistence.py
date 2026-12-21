"""Insert missing legacy Redis inbox records, then verify without modifying Redis.

Run on a consistent snapshot or after quiescing legacy writers. Conflicts stop
the migration. Already committed batches can safely be rechecked.
"""
import json
import os

if __name__ == "__main__":
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    if not os.environ.get("DATABASE_URL") or not os.environ.get("REDIS_HOST"):
        raise SystemExit("Set DATABASE_URL and REDIS_HOST explicitly")


from app.db import db
from app.extensions.redis_client import redis_client
from app.models.chat_message_model import GroupMessage, GroupMessageRecipient, PrivateMessage
from app.repositories import message_repository as repo


def _decode(value):
    return value.decode("utf-8") if isinstance(value, bytes) else value


def _entries(prefix, group):
    for raw_key in redis_client.scan_iter(match=prefix + ":*"):
        key = _decode(raw_key)
        suffix = key[len(prefix)+1:]
        if group:
            username, group_id = suffix.rsplit(":", 1)
            group_id = int(group_id)
        else:
            username, group_id = suffix, None
        if not username:
            raise ValueError("Malformed legacy destination")
        if prefix.endswith("_payloads"):
            if hasattr(redis_client, "hscan_iter"):
                values = redis_client.hscan_iter(key, count=200)
            else:
                values = redis_client.hgetall(key).items()
            for field, value in values:
                payload = json.loads(_decode(value))
                if not isinstance(payload, dict) or payload.get("message_id") != _decode(field):
                    raise ValueError("Legacy hash field does not match message ID")
                yield username, group_id, payload
        else:
            offset = 0
            while True:
                batch = redis_client.lrange(key, offset, offset + 199)
                for value in batch:
                    yield username, group_id, json.loads(_decode(value))
                if len(batch) < 200:
                    break
                offset += len(batch)


def _check_content(row, payload, group):
    # A scoped recipient copy can omit sender-only fields. Never overwrite richer SQL data.
    expected = {
        "client_message_id": row.client_message_id,
        "sender_encrypted_key": row.sender_encrypted_key,
        "reply_to_message_id": row.reply_to_message_id,
        "reply_to_sender": row.reply_to_sender,
        "encrypted_reply_preview": row.encrypted_reply_preview,
    }
    if group:
        expected["group_key_ref"] = row.group_key_ref
        if row.expires_at != repo._parse_optional_iso_datetime(payload.get("expires_at")):
            raise ValueError("Legacy expiration conflicts with SQL")
    else:
        expected.update(encrypted_key=row.encrypted_key, sender_encrypted_message=row.sender_encrypted_message,
                        encrypted_reply_key=row.encrypted_reply_key)
    if (row.encrypted_message != payload.get("message") or row.message_type != (payload.get("type") or "text")
            or row.timestamp != repo._parse_optional_iso_datetime(payload["timestamp"])
            or (json.loads(row.attachment_json) if row.attachment_json else None) != payload.get("attachment")
            or any(payload.get(k) is not None and payload[k] != v for k, v in expected.items())):
        raise ValueError("Legacy content conflicts with SQL")


def _recipient_key(payload, owner, gid, row):
    # The normal read helper intentionally prefers a direct key. During migration
    # compare all sources, including duplicate records, before making that choice.
    candidates = [payload.get("encrypted_key")]
    direct = payload.get("encrypted_keys")
    records = payload.get("recipient_key_records")
    if direct is not None and not isinstance(direct, dict):
        raise ValueError("Malformed legacy key map")
    if records is not None and not isinstance(records, (dict, list)):
        raise ValueError("Malformed legacy key records")
    for mapping in (direct, records):
        if isinstance(mapping, dict) and owner in mapping:
            if mapping[owner] is None:
                raise ValueError("Empty legacy recipient key")
            candidates.append(mapping[owner])
    if isinstance(records, list):
        for record in records:
            if not isinstance(record, dict):
                raise ValueError("Malformed legacy key record")
            recipient = record.get("recipient") or record.get("username") or record.get("user")
            if not isinstance(recipient, str) or not recipient.strip():
                raise ValueError("Missing legacy key recipient")
            if recipient.strip() == owner:
                if record.get("encrypted_key") is None:
                    raise ValueError("Empty legacy recipient key")
                candidates.append(record["encrypted_key"])
    if row and row.encrypted_keys_json:
        candidates.append(json.loads(row.encrypted_keys_json).get(owner))
    reference = payload.get("group_key_ref") or (row.group_key_ref if row else None)
    if reference:
        candidates.append(repo.get_group_key_record_map(gid, payload["from"], reference, [owner]).get(owner))
    supplied = [value for value in candidates if value is not None]
    if any(not isinstance(value, str) or not value.strip() for value in supplied) or len(set(supplied)) > 1:
        raise ValueError("Inconsistent legacy recipient keys")
    if repo._is_plaintext_group_payload(payload) and (supplied or reference or direct or records or payload.get("sender_encrypted_key")):
        raise ValueError("Inconsistent legacy encryption mode")
    return supplied[0] if supplied else None


def backfill(verify_only=False):
    try:
        return _backfill(verify_only)
    except Exception:
        db.session.rollback()
        raise


def _backfill(verify_only):
    totals = dict(private=0, group=0, recipients=0, checked=0)
    for prefix, group in (("inbox_payloads", False), ("group_inbox_payloads", True),
                          ("inbox", False), ("group_user_inbox", True)):
        for owner, gid, payload in _entries(prefix, group):
            if not isinstance(payload, dict):
                raise ValueError("Malformed legacy payload")
            mid = payload.get("message_id")
            if (not isinstance(mid, str) or not mid.strip() or len(mid) > 64
                    or not payload.get("from") or repo._parse_optional_iso_datetime(payload.get("timestamp")) is None):
                raise ValueError("Incomplete legacy record")
            if group:
                if gid <= 0 or int(payload.get("group_id", gid)) != gid:
                    raise ValueError("Legacy group scope mismatch")
                if payload.get("expires_at") and repo._parse_optional_iso_datetime(payload["expires_at"]) is None:
                    raise ValueError("Invalid legacy expiration")
            elif payload.get("to") not in (None, owner):
                raise ValueError("Legacy private scope mismatch")
            model = GroupMessage if group else PrivateMessage
            other = PrivateMessage if group else GroupMessage
            if other.query.filter_by(message_id=mid).first() is not None:
                raise ValueError("Legacy message ID overlaps private and group history")
            row = model.query.filter_by(message_id=mid).first()
            if row:
                if (row.sender_username != payload["from"] or
                    (row.group_id if group else row.recipient_username) != (gid if group else owner)):
                    raise ValueError("Legacy message scope conflicts with SQL")
                if row.deleted_for_everyone:
                    continue
                _check_content(row, payload, group)
            if not payload.get("message") and not isinstance(payload.get("attachment"), dict):
                raise ValueError("Missing legacy content")
            if not group:
                private_key = payload.get("encrypted_key") or (row and row.encrypted_key)
                if not isinstance(private_key, str) or not private_key.strip():
                    raise ValueError("Missing legacy private key material")
            key = _recipient_key(payload, owner, gid, row) if group else None
            if not row:
                if verify_only:
                    raise RuntimeError("Missing canonical message")
                elif group:
                    repo._upsert_group_message(payload, gid, auto_commit=False, insert_only=True)
                    totals["group"] += 1
                else:
                    repo._upsert_private_message(payload, owner, auto_commit=False, insert_only=True)
                    totals["private"] += 1
            if group:
                delivery = GroupMessageRecipient.query.filter_by(message_id=mid, recipient_username=owner).first()
                if delivery and delivery.group_id != gid:
                    raise ValueError("Legacy recipient scope conflicts with SQL")
                if delivery and delivery.encrypted_key and (
                        (key and key != delivery.encrypted_key) or repo._is_plaintext_group_payload(payload)):
                    raise ValueError("Legacy recipient key conflicts with SQL")
                if not delivery or not delivery.encrypted_key:
                    if not key and not repo._is_plaintext_group_payload(payload):
                        raise ValueError("Missing legacy group key")
                    if delivery is None:
                        if verify_only:
                            raise RuntimeError("Missing recipient")
                        db.session.add(GroupMessageRecipient(message_id=mid, group_id=gid,
                                                              recipient_username=owner, encrypted_key=key))
                        totals["recipients"] += 1
                    elif key:
                        if verify_only:
                            raise RuntimeError("Missing recipient key")
                        delivery.encrypted_key = key
            totals["checked"] += 1
            if totals["checked"] % 200 == 0:
                db.session.commit()
    db.session.commit()
    return totals


if __name__ == "__main__":
    import argparse
    from flask import Flask
    from app.config import Config
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if not Config.DATABASE_URL:
        raise SystemExit("Set DATABASE_URL explicitly")
    app = Flask(__name__)
    app.config.from_object(Config)
    db.init_app(app)
    with app.app_context():
        if args.apply:
            print(backfill())
        print(backfill(verify_only=True))
