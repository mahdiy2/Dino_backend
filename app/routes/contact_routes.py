from flask import Blueprint, g, request, jsonify
from flask_jwt_extended import jwt_required, get_jwt_identity
from app.routes.web_session import feature_identity, feature_session
from app.services import contact_service
from app.services import block_service
from app.repositories import message_repository
from app.models.user_model import User
from app.extensions.redis_client import redis_client as r

contact_bp = Blueprint("contacts", __name__)

@contact_bp.route("", methods=["POST"])
@jwt_required()
def add_contact():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    username = get_jwt_identity()

    try:
        contact_service.add_contact(username, data.get("contact"))
        return jsonify({"message": "Contact added"}), 200
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

@contact_bp.route("", methods=["GET"])
@feature_session()
def get_contacts():
    username = feature_identity()
    detailed = request.args.get("detailed", "").strip().lower()
    if detailed in ("1", "true", "yes"):
        try:
            page = int(request.args.get("page", 1))
        except (TypeError, ValueError):
            page = 1
        try:
            limit = int(request.args.get("limit", 20))
        except (TypeError, ValueError):
            limit = 20

        result = contact_service.get_contacts_with_message_status(
            username, page=page, limit=limit
        )
        return jsonify(result)
    else:
        return jsonify({
            "contacts": contact_service.get_contacts(username)
        })


@contact_bp.route("/delta", methods=["GET"])
@feature_session()
def get_contacts_delta():
    username = feature_identity()
    users = request.args.getlist("user")
    if not users:
        raw_users = request.args.get("users", "")
        users = [item for item in raw_users.split(",") if item]

    return jsonify(contact_service.get_contacts_delta(username, users))

@contact_bp.route("/<username>/public-key", methods=["GET"])
@feature_session()
def get_contact_public_key(username):
    requester = feature_identity()

    from app.services import durable_messaging, policy_service
    from datetime import timezone
    accounts = {row.username: row for row in User.query.filter(
        User.username.in_([requester, username]), User.is_suspended.is_(False)
    ).populate_existing().order_by(User.id).with_for_update(read=True)}
    viewer, user = accounts.get(requester), accounts.get(username)
    if not viewer or (g.messaging_account is not None and
                      policy_service.messaging_account(viewer) != g.messaging_account):
        return jsonify({"error": "Account unavailable"}), 403
    if not user:
        return jsonify({"error": "User not found"}), 404

    if block_service.users_have_block_relation(requester, username):
        return jsonify({"error": "You cannot message this user"}), 403

    allowed = username in message_repository.visible_contacts(requester, [username])
    if not allowed and not durable_messaging.enabled() and (
            policy_service.may_read_legacy_events(requester) and policy_service.may_read_legacy_events(username)):
        # Preserve rollback support for contacts that exist only in the old
        # sorted sets, but never trust a score predating either account.
        cutoff = max(viewer.created_at, user.created_at).replace(tzinfo=timezone.utc).timestamp()
        for owner, peer in ((requester, username), (username, requester)):
            score = message_repository.get_contact_timestamp_score(owner, peer)
            if score is not None and score >= cutoff:
                allowed = True
                break
    if not allowed:
        return jsonify({"error": "Not in your contacts"}), 403

    result = dict(public_key=user.public_key, recipient_binding=policy_service.recipient_binding(user))
    if request.args.get("history_floor") == "1":
        result["history_floor"] = message_repository.private_cache_floor(viewer, user)
    response = jsonify(result)
    response.headers["Cache-Control"] = "no-store"
    return response
