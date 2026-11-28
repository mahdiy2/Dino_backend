from flask import Blueprint, request, jsonify
from app.routes.web_session import feature_identity, feature_session

from app.services.vote_service import vote
from app.services import activity_notification_service

vote_bp = Blueprint("votes", __name__)

@vote_bp.route("/votes", methods=["POST"])
@feature_session()
def vote_route():
    username = feature_identity()
    data = request.get_json()

    target_type = data.get("target_type")
    target_id = data.get("target_id")
    value = data.get("value")

    try:
        vote(
            username=username,
            target_type=target_type,
            target_id=target_id,
            value=value
        )

        try:
            activity_notification_service.notify_vote(username, target_type, target_id, value)
        except Exception:
            pass

        return jsonify({"message": "Vote recorded"}), 200

    except ValueError as e:
        message = str(e)
        if message in {"Post not found", "Comment not found"}:
            return jsonify({"error": message}), 404
        if message == "Account suspended":
            return jsonify({"error": message}), 403
        return jsonify({"error": message}), 400
