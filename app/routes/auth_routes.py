from flask import Blueprint, request, jsonify
from flask_jwt_extended import jwt_required, get_jwt_identity, get_jwt

from app.services import auth_service
from app.routes.web_session import browser_identity, handle_web_session
from app.extensions.extensions import socketio
from app.socket_events import emit_group_event_to_members



auth_bp = Blueprint("auth", __name__)
_UNCONDITIONAL = object()


def _auth_error_response(error: Exception, fallback_status_code: int = 400):
    status_code = getattr(error, "status_code", fallback_status_code)
    return jsonify({"error": str(error)}), status_code


@auth_bp.route("/register", methods=["POST"])
def register():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    try:
        auth_service.register(
            data.get("username"),
            data.get("password"),
            data.get("public_key"),
            data.get("name"),
            data.get("referral_code"),
            data.get("device_id"),
        )
        return jsonify({"message": "User registered"}), 201
    except ValueError as e:
        return _auth_error_response(e)


@auth_bp.route("/register/start", methods=["POST"])
def register_start():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    try:
        payload = auth_service.start_registration(
            data.get("username"),
            data.get("password"),
            data.get("public_key"),
            data.get("name"),
            data.get("client_nonce"),
            data.get("referral_code"),
            data.get("device_id"),
        )
        return jsonify(
            {
                "message": "Registration pending confirmation",
                "registration_id": payload["registration_id"],
                "expires_in_seconds": payload["expires_in_seconds"],
            }
        ), 202
    except ValueError as e:
        return _auth_error_response(e)


@auth_bp.route("/register/confirm", methods=["POST"])
def register_confirm():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    try:
        auth_service.confirm_registration(data.get("registration_id"))
        return jsonify({"message": "User registered"}), 201
    except ValueError as e:
        return _auth_error_response(e)


@auth_bp.route("/web-session", methods=["GET", "POST", "DELETE"])
def web_session():
    return handle_web_session()


@auth_bp.route("/login", methods=["POST"])
def login():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    try:
        tokens = auth_service.login(
            data.get("username"),
            data.get("password")
        )
        return jsonify(tokens), 200
    except ValueError as e:
        return _auth_error_response(e, fallback_status_code=401)

@auth_bp.route("/logout", methods=["POST"])
@jwt_required(optional=True)
def logout():
    # Tokens are stateless JWTs; backend acknowledges logout and client clears local/session state.
    return jsonify({"message": "Logged out"}), 200

@auth_bp.route("/refresh", methods=["POST"])
@auth_bp.route("/token", methods=["POST"])
@jwt_required(refresh=True)
def refresh_token():
    username = get_jwt_identity()
    try:
        return jsonify(auth_service.refresh_access_token(username, verified_refresh=get_jwt())), 200
    except ValueError as e:
        return _auth_error_response(e, fallback_status_code=401)


@auth_bp.route("/keys/rotate", methods=["POST"])
@jwt_required()
def rotate_public_key():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    username = get_jwt_identity()

    return _rotate_account_key(username, data.get("public_key"))


@auth_bp.route("/keys/replace", methods=["POST"])
@jwt_required()
def replace_public_key():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or "expected_public_key" not in data:
        return jsonify({"error": "Expected public key is required"}), 400
    expected = data["expected_public_key"]
    if expected is not None and (not isinstance(expected, str) or not expected):
        return jsonify({"error": "Invalid expected public key"}), 400
    username = get_jwt_identity()
    if expected is not None:
        try:
            auth_service.authenticate_user_credentials(username, data.get("password"))
        except ValueError as e:
            return _auth_error_response(e, fallback_status_code=401)
    return _rotate_account_key(username, data.get("public_key"), expected)


@auth_bp.route("/web-session/keys", methods=["GET", "POST"])
def browser_account_keys():
    username, error = browser_identity(require_origin=request.method == "POST")
    if error is not None:
        return error

    if request.method == "GET":
        response = jsonify(auth_service.get_key_status(username, include_public_key=True))
        response.headers["Cache-Control"] = "no-store"
        return response

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400
    try:
        auth_service.authenticate_user_credentials(username, data.get("password"))
    except ValueError as error:
        return _auth_error_response(error, fallback_status_code=401)
    return _rotate_account_key(username, data.get("public_key"))


def _rotate_account_key(username, public_key, expected_key=_UNCONDITIONAL):
    try:
        result = auth_service.rotate_public_key(
            username=username,
            public_key=public_key,
            **({"expected_key": expected_key} if expected_key is not _UNCONDITIONAL else {}),
        )
    except ValueError as e:
        return _auth_error_response(e)

    event_payload = {
        "username": result["username"],
        "group_ids": result["group_ids"],
    }

    for recipient in result["notify_usernames"]:
        socketio.emit("user_public_key_updated", event_payload, room=recipient)

    socketio.emit("account_public_key_updated", {"username": result["username"]}, room=username)

    for group_id in result["group_ids"]:
        emit_group_event_to_members(
            group_id=group_id,
            event_name="group_member_key_updated",
            payload={
                "username": result["username"],
                "group_id": group_id,
            },
        )

    return jsonify({"message": "Public key updated"}), 200


@auth_bp.route("/keys/status", methods=["GET"])
@jwt_required()
def get_key_status():
    username = get_jwt_identity()
    try:
        status = auth_service.get_key_status(username=username, include_public_key=request.args.get("include_public_key") == "1")
    except ValueError as e:
        return _auth_error_response(e, fallback_status_code=401)
    return jsonify(status), 200


@auth_bp.route("/users/device", methods=["POST"])
@jwt_required()
def update_device_id():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    username = get_jwt_identity()
    try:
        payload = auth_service.update_user_device_id(
            username=username,
            device_id=data.get("device_id"),
        )
        return jsonify(payload), 200
    except ValueError as e:
        return _auth_error_response(e)
