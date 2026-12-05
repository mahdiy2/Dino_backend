from datetime import datetime, timedelta

from flask import jsonify, url_for
from sqlalchemy import or_
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.models.admin_model import AdminUser
from app.models.chat_message_model import GroupMessage, GroupMessageUserDelete, PrivateMessage, PrivateMessageUserDelete
from app.models.comment_model import Comment
from app.models.group_model import GroupMember
from app.models.policy_model import AccountMediaDeletion
from app.models.profile_model import Profile
from app.models.report_model import SafetyReport
from app.models.story_model import Story, StoryView
from app.models.user_model import User
from app.repositories import block_repository, user_repository
from app.services import post_service, profile_service, story_service

MESSAGE_TYPES = {"private_message", "group_message"}
TARGET_TYPES = MESSAGE_TYPES | {"profile", "comment", "story"}
CHILD_SAFETY = "child_safety"


class ReportRejected(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def _report_target_missing():
    return ReportRejected("Report target not found", 404)


def _message_sender(kind, message_id, reporter):
    if kind == "private_message":
        message = PrivateMessage.query.filter_by(message_id=message_id, recipient_username=reporter.username).first()
        deleted = PrivateMessageUserDelete.query.filter_by(message_id=message_id, username=reporter.username).first()
        if not message or message.deleted_for_everyone or deleted:
            raise _report_target_missing()
    else:
        message = GroupMessage.query.filter_by(message_id=message_id).first()
        if not message or message.deleted_for_everyone or (message.expires_at and message.expires_at <= datetime.utcnow()):
            raise _report_target_missing()
        member = GroupMember.query.filter_by(group_id=message.group_id, user_id=reporter.id).first()
        deleted = GroupMessageUserDelete.query.filter_by(message_id=message_id, username=reporter.username).first()
        if not member or (member.joined_at and message.timestamp < member.joined_at) or deleted:
            raise _report_target_missing()
    return user_repository.get_by_username(message.sender_username)


def _target_user(kind, target_id, reporter):
    if kind in MESSAGE_TYPES:
        return _message_sender(kind, target_id, reporter)
    if kind == "profile":
        profile_service.get_profile_by_username(target_id, viewer_username=reporter.username)
        return user_repository.get_by_username(target_id)
    if not target_id.isascii() or not target_id.isdecimal() or len(target_id) > 10 or int(target_id) > 2147483647:
        raise _report_target_missing()
    if kind == "comment":
        target = db.session.get(Comment, int(target_id))
        if not target or target.is_deleted:
            raise _report_target_missing()
        post_service.get_post(target.post_id, viewer_username=reporter.username)
        return db.session.get(User, target.author_id)
    story_service.get_story_bundle(username=reporter.username, story_id=int(target_id))
    target = db.session.get(Story, int(target_id))
    return db.session.get(User, target.user_id) if target else None


def create_report(username, data):
    from app.services.report_service import REPORT_TYPES, _normalize_optional_text

    if not isinstance(data, dict):
        raise ReportRejected("Invalid JSON body")
    kind = data.get("target_type")
    target_id = data.get("target_id")
    reason = data.get("report_type")
    if not isinstance(kind, str) or kind not in TARGET_TYPES or not isinstance(target_id, str) or not 1 <= len(target_id) <= 80:
        raise ReportRejected("Invalid report target")
    if kind in {"comment", "story"}:
        if not target_id.isascii() or not target_id.isdecimal() or len(target_id) > 10:
            raise _report_target_missing()
        target_id = str(int(target_id))
    if reason not in REPORT_TYPES:
        raise ReportRejected("Invalid report reason")
    reporter = user_repository.get_by_username(username)
    if not reporter or reporter.is_suspended:
        raise ReportRejected("Sign-in required", 401)
    try:
        target = _target_user(kind, target_id, reporter)
    except (ValueError, PermissionError):
        raise _report_target_missing() from None
    if not target or target.id == reporter.id or target.is_suspended:
        raise _report_target_missing()
    if kind not in MESSAGE_TYPES and block_repository.has_block_relation(target.id, reporter.id):
        raise _report_target_missing()
    if "excerpt" in data and (kind not in MESSAGE_TYPES or data.get("include_excerpt") is not True):
        raise ReportRejected("Message excerpts require explicit consent")
    excerpt = _normalize_optional_text(data.get("excerpt"), 1000, "excerpt")
    report = SafetyReport(
        reporter_id=reporter.id,
        target_user_id=target.id,
        target_type=kind,
        target_id=target_id,
        report_type=reason,
        description=_normalize_optional_text(data.get("description"), 255, "description"),
        excerpt=excerpt,
        excerpt_expires_at=datetime.utcnow() + timedelta(days=30) if excerpt else None,
    )
    db.session.add(report)
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        if SafetyReport.query.filter_by(reporter_id=reporter.id, target_type=kind, target_id=target_id, pending=True).first():
            raise ReportRejected("You already have a pending report for this target", 409) from None
        raise
    return report


def list_for_admin(page):
    reports = SafetyReport.query.order_by(SafetyReport.pending.is_(True).desc(), (SafetyReport.report_type == CHILD_SAFETY).desc(), SafetyReport.id.desc())
    items = reports.paginate(page=page, per_page=30, error_out=False)
    now = datetime.utcnow()
    response = jsonify(
        page=page, limit=items.per_page, total=items.total,
        reports=[{
            "id": report.id,
            "target_type": report.target_type,
            "target_id": report.target_id,
            "report_type": report.report_type,
            "reporter": _username(report.reporter_id),
            "target_user": _username(report.target_user_id),
            "target_summary": _target_summary(report),
            "target_media_url": _target_media_url(report),
            "description": report.description,
            "excerpt": report.excerpt if report.excerpt_expires_at and report.excerpt_expires_at > now else None,
            "decision": report.decision,
            "handled_by_admin_id": report.handled_by_admin_id,
            "handled_at": report.handled_at.isoformat() if report.handled_at else None,
        } for report in items.items],
    )
    response.headers["Cache-Control"] = "no-store"
    return response


def _username(user_id):
    user = db.session.get(User, user_id)
    return user.username if user else None


def _target_summary(report):
    if report.target_type == "comment":
        comment = db.session.get(Comment, int(report.target_id))
        return comment.text[:1000] if comment and not comment.is_deleted else None
    if report.target_type == "profile":
        profile = Profile.query.filter_by(user_id=report.target_user_id).first()
        return profile.bio[:1000] if profile and profile.bio else None
    return None


def _target_media_url(report):
    if report.target_type != "story":
        return None
    story = db.session.get(Story, int(report.target_id))
    if not story:
        return None
    object_name = story_service._extract_object_name_from_media_url(story.media_url)
    if not object_name or ".." in object_name.split("/"):
        return None
    if object_name.startswith("static/uploads/messages/"):
        return url_for("static", filename=object_name[len("static/"):])
    if object_name.startswith("messages/"):
        return url_for("main.get_media", object_name=object_name)
    return None


def handle_report(report_id, decision, admin_username):
    report = SafetyReport.query.filter_by(id=report_id, pending=True).with_for_update().first()
    if not report:
        raise ReportRejected("Pending report not found", 404)
    admin = user_repository.get_by_username(admin_username)
    target_user = db.session.get(User, report.target_user_id)
    story_cache_users = None
    if decision == "suspend":
        if not target_user:
            raise ReportRejected("Target account no longer exists", 404)
        if AdminUser.query.filter_by(user_id=target_user.id).first():
            raise ReportRejected("An administrator cannot be suspended from a report")
        target_user.is_suspended = True
        target_user.suspended_at = datetime.utcnow()
        target_user.suspension_reason = "safety_report"
    elif decision == "remove":
        if report.target_type == "comment":
            comment = db.session.get(Comment, int(report.target_id))
            if comment:
                comment.is_deleted = True
                comment.text = ""
        elif report.target_type == "story":
            story = db.session.get(Story, int(report.target_id))
            if story:
                media_name = story_service._extract_object_name_from_media_url(story.media_url)
                if media_name:
                    db.session.add(AccountMediaDeletion(object_name=media_name))
                StoryView.query.filter_by(story_id=story.id).delete(synchronize_session=False)
                story_cache_users = story_service._fetch_follower_user_ids(story.user_id) | {story.user_id}
                db.session.delete(story)
        else:
            raise ReportRejected("Removal is only available for comments and stories")
    elif decision != "dismiss":
        raise ReportRejected("Invalid moderation decision")
    report.pending = None
    report.decision = decision
    report.handled_by_admin_id = admin.id
    report.handled_at = datetime.utcnow()
    db.session.commit()
    if decision == "suspend":
        from app.socket_events import disconnect_account_sockets
        disconnect_account_sockets(target_user.username)
    if story_cache_users:
        story_service._invalidate_story_feed_cache_for_user_ids(story_cache_users)


def clear_expired_excerpts():
    SafetyReport.query.filter(SafetyReport.excerpt_expires_at <= datetime.utcnow()).update(
        {"excerpt": None, "excerpt_expires_at": None}, synchronize_session=False,
    )


def delete_account_reports(user_id):
    SafetyReport.query.filter_by(handled_by_admin_id=user_id).update(
        {"handled_by_admin_id": None}, synchronize_session=False,
    )
    SafetyReport.query.filter(or_(SafetyReport.reporter_id == user_id, SafetyReport.target_user_id == user_id)).delete(
        synchronize_session=False,
    )
