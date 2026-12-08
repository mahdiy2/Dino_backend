from flask import Blueprint, current_app, jsonify, request
from app.db import db
from app.services.media_submission_replay import run_media_submission
from app.routes.web_session import feature_identity, feature_session

from app.services import profile_service


profile_bp = Blueprint("profiles", __name__)


def _parse_truthy_flag(raw_value):
    if isinstance(raw_value, bool):
        return raw_value
    if isinstance(raw_value, (int, float)):
        return raw_value != 0
    if isinstance(raw_value, str):
        normalized = raw_value.strip().lower()
        return normalized in {"1", "true", "yes", "on"}
    return False


@profile_bp.route("/profiles/me", methods=["GET"])
@feature_session()
def get_my_profile():
    username = feature_identity()
    try:
        return jsonify(
            profile_service.get_profile_by_username(
                username=username,
                viewer_username=username,
            )
        ), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 404

REFERRAL_FEATURE_ENABLED = False

@profile_bp.route("/profiles/me/referral", methods=["GET"])
@feature_session()
def get_my_referral_summary():
    if not REFERRAL_FEATURE_ENABLED:
        return jsonify({
            "error": "این بخش به صورت موقت غیر فعال شده است"
        }), 503

    username = feature_identity()
    try:
        payload = profile_service.get_referral_summary(username=username)
        return jsonify(payload), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 404


@profile_bp.route("/profiles/me", methods=["PUT"])
@feature_session(require_terms=True)
def update_my_profile():
    username = feature_identity()

    content_type = (request.content_type or "").lower()
    name = None
    bio = None
    profile_image_shape = None
    profile_image = None
    profile_video = None
    remove_profile_image = False
    remove_profile_video = False

    if "multipart/form-data" in content_type:
        name = request.form.get("name")
        bio = request.form.get("bio")
        profile_image_shape = request.form.get("profile_image_shape")
        remove_profile_image = _parse_truthy_flag(request.form.get("remove_profile_image"))
        remove_profile_video = _parse_truthy_flag(request.form.get("remove_profile_video"))
        profile_image = request.files.get("profile_image") or request.files.get(
            "avatar"
        )
        profile_video = request.files.get("profile_video") or request.files.get(
            "video"
        )
    else:
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify({"error": "Invalid JSON body"}), 400
        name = data.get("name")
        bio = data.get("bio")
        profile_image_shape = data.get("profile_image_shape")
        remove_profile_image = _parse_truthy_flag(data.get("remove_profile_image"))
        remove_profile_video = _parse_truthy_flag(data.get("remove_profile_video"))

    def execute(submission):
        try:
            profile = profile_service.update_profile(
                username=username,
                name=name,
                bio=bio,
                profile_image_shape=profile_image_shape,
                profile_image=profile_image,
                profile_video=profile_video,
                remove_profile_image=remove_profile_image,
                remove_profile_video=remove_profile_video,
                submission=submission,
            )
            return jsonify(profile), 200
        except profile_service.ProfileMediaStorageUnavailable:
            if submission is None:
                db.session.rollback()
            current_app.logger.exception("Profile media storage is unavailable")
            return jsonify({
                "error": "Photo and video uploads are temporarily unavailable. Try again shortly.",
                "error_code": "profile_media_storage_unavailable",
            }), 503
        except ValueError as e:
            return jsonify({"error": str(e)}), 400

    return run_media_submission(username, "profile-update", execute)


@profile_bp.route("/profiles/me", methods=["DELETE"])
@feature_session()
def delete_my_account():
    username = feature_identity()
    try:
        profile_service.delete_account(username=username)
        return jsonify({"message": "Account deleted permanently"}), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 404


@profile_bp.route("/profiles/<username>", methods=["GET"])
@feature_session(optional=True)
def get_profile(username):
    viewer_username = feature_identity()
    try:
        return jsonify(
            profile_service.get_profile_by_username(
                username=username,
                viewer_username=viewer_username,
            )
        ), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 404


@profile_bp.route("/profiles/<username>/posts", methods=["GET"])
@feature_session(optional=True)
def get_profile_posts(username):
    viewer_username = feature_identity()
    page = request.args.get("page", default=1, type=int)
    limit = request.args.get("limit", default=10, type=int)

    try:
        data = profile_service.get_profile_posts(
            username=username,
            page=page,
            limit=limit,
            viewer_username=viewer_username,
        )
        return jsonify(data), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 404
