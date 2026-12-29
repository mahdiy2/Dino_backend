from app.repositories import block_repository, group_repository, user_repository


def enqueue_notification(account, kind, event_id, *, sender=None, group_id=None, canonical=False):
    if not canonical and kind in ("private", "group"):
        from app.services import fcm
        from datetime import datetime
        if fcm.enabled() or fcm.apple.outbox_enabled():
            fcm.chat(event_id, datetime.utcnow(), [account])
            from app.db import db
            db.session.commit()
    from app.services import apns_service, web_push_service

    web = web_push_service.enqueue_notification(account, kind, event_id, sender=sender, group_id=group_id, canonical=canonical)
    apple = apns_service.enqueue_notification(account, kind, event_id, sender=sender, group_id=group_id, canonical=canonical)
    # None means that provider is disabled. False means a configured enqueue failed.
    return web is not False and apple is not False


def can_deliver(notification):
    account = notification["account"]
    recipient = user_repository.get_by_username(account)
    if recipient is None or recipient.is_suspended:
        return False
    if notification["kind"] == "group":
        return account in group_repository.get_group_member_usernames(notification["groupId"])
    if notification["kind"] == "private":
        sender = user_repository.get_by_username(notification["sender"])
        return (
            sender is not None and not sender.is_suspended
            and not block_repository.has_block_relation(sender.id, recipient.id)
        )
    return notification["kind"] == "activity"

def registration_cutoff(payload, lifetime):
    """Only registrations demonstrably issued after this canonical recipient was created."""
    if not payload.get("canonical"):
        return 0
    from datetime import timezone
    from app.services.message_push import canonical_notification
    notification = payload["notification"]
    recipient = user_repository.get_by_username(notification["account"], refresh=True)
    if canonical_notification(recipient, notification["eventId"]) != notification:
        return None
    return int(recipient.created_at.replace(tzinfo=timezone.utc).timestamp()) + lifetime
