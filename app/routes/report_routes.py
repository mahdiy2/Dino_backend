from flask import Blueprint, jsonify, request
from app.routes.web_session import feature_identity, feature_session

from app.services import report_service


report_bp = Blueprint("reports", __name__)


@report_bp.route("/report-types", methods=["GET"])
def list_report_types():
    return jsonify({"report_types": list(report_service.REPORT_TYPES)}), 200


@report_bp.route("/posts/<int:post_id>/reports", methods=["POST"])
@feature_session()
def create_post_report(post_id):
    username = feature_identity()
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    try:
        report = report_service.create_post_report(
            reporter_username=username,
            post_id=post_id,
            report_type=data.get("report_type"),
            description=data.get("description"),
        )
    except ValueError as e:
        message = str(e)
        if message == "Post not found":
            return jsonify({"error": message}), 404
        if message == "You already have a pending report for this post":
            return jsonify({"error": message}), 409
        return jsonify({"error": message}), 400

    return jsonify(
        {
            "message": "Report submitted",
            "report_id": report.id,
        }
    ), 201
