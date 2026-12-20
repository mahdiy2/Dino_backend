"""Authenticated keyset cursors scoped to a viewer and conversation."""
from flask import current_app
from itsdangerous import URLSafeSerializer, BadData


def _codec():
    return URLSafeSerializer(current_app.config["JWT_SECRET_KEY"] or current_app.secret_key,
                             salt="message-history-v2")


def encode(scope, username, destination, timestamp, row_id):
    return _codec().dumps([scope, username, str(destination), timestamp, row_id])


def decode(scope, username, destination, cursor):
    try:
        data = _codec().loads(cursor)
    except BadData as exc:
        raise ValueError("Invalid history cursor") from exc
    if data[:3] != [scope, username, str(destination)]:
        raise ValueError("Invalid history cursor scope")
    return data[3], data[4]
