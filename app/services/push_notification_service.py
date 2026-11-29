from app.repositories import block_repository, group_repository, user_repository


def enqueue_notification(account, kind, event_id, *, sender=None, group_id=None):
    from app.services import apns_service, web_push_service

    web_push_service.enqueue_notification(account, kind, event_id, sender=sender, group_id=group_id)
    apns_service.enqueue_notification(account, kind, event_id, sender=sender, group_id=group_id)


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
