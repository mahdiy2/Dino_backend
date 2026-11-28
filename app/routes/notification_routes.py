from flask import Blueprint, jsonify
from app.routes.web_session import feature_identity, feature_session
from app.services import notification_service

notification_bp = Blueprint("notifications", __name__)


@notification_bp.route("/unread", methods=["GET"])
@feature_session()
def unread():
    username = feature_identity()
    summary = notification_service.get_unread_summary(username)
    return jsonify(summary)
