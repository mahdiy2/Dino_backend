import os
import secrets

from flask import Blueprint, current_app, jsonify, make_response, render_template, request
from itsdangerous import BadData, URLSafeTimedSerializer

from app.db import db
from app.models.user_model import User
from app.routes.web_session import feature_identity, feature_session
from app.services import auth_service, policy_service, profile_service

policy_bp = Blueprint("policies", __name__)
_DELETION_COOKIE = "dino-deletion-flow"
_DELETION_SECONDS = 600


@policy_bp.get("/privacy")
@policy_bp.get("/terms")
@policy_bp.get("/child-safety")
def public_policy():
    return render_template(
        "policy.html",
        page=request.path[1:],
        language="fa" if request.args.get("lang") == "fa" else "en",
        terms_version=policy_service.TERMS_VERSION,
        publisher=os.getenv("POLICY_PUBLISHER_NAME", "Dino"),
        privacy_email=os.getenv("POLICY_PRIVACY_EMAIL", ""),
        child_safety_email=os.getenv("POLICY_CHILD_SAFETY_EMAIL", ""),
    )


@policy_bp.route("/api/policy/terms", methods=["GET", "POST"])
@feature_session()
def terms():
    username = feature_identity()
    if request.method == "POST":
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("version") != policy_service.TERMS_VERSION:
            return jsonify(error="The terms version changed. Review the current version.", version=policy_service.TERMS_VERSION), 409
        if not policy_service.accept_terms(username):
            return jsonify(error="Sign-in required"), 401
    response = jsonify(version=policy_service.TERMS_VERSION, accepted=policy_service.terms_status(username))
    response.headers["Cache-Control"] = "no-store"
    return response


@policy_bp.route("/delete-account", methods=["GET", "POST"])
def delete_account():
    signer = URLSafeTimedSerializer(current_app.config["JWT_SECRET_KEY"], salt="account-deletion")
    language = "fa" if request.args.get("lang") == "fa" else "en"
    nonce = request.cookies.get(_DELETION_COOKIE)
    error = username = account_created_at = None
    user_id = None
    deleted = False
    status = 200

    if request.method == "GET":
        nonce = secrets.token_urlsafe(32)
    else:
        try:
            token = signer.loads(request.form.get("flow", ""), max_age=_DELETION_SECONDS)
            if not nonce or not secrets.compare_digest(nonce, token["nonce"]):
                raise ValueError()
        except (BadData, KeyError, TypeError, ValueError):
            return _delete_page(language, error="expired", status=400)
        if token.get("user_id") is None:
            try:
                user = auth_service.authenticate_user_credentials(
                    request.form.get("username"), request.form.get("password"), allow_suspended=True,
                )
                username, user_id = user.username, user.id
                account_created_at = user.created_at.isoformat()
            except ValueError as exc:
                error, status = "credentials", getattr(exc, "status_code", 401)
        elif request.form.get("confirm") == "yes":
            user = db.session.get(User, token["user_id"])
            if (
                user
                and user.username == token.get("username")
                and user.created_at.isoformat() == token.get("created_at")
            ):
                try:
                    profile_service.delete_account(user.username, expected_created_at=user.created_at)
                except ValueError:
                    error, status = "expired", 400
                else:
                    deleted = True
            else:
                error, status = "expired", 400
        else:
            error, status = "expired", 400

    flow = signer.dumps({"nonce": nonce, "user_id": user_id, "username": username, "created_at": account_created_at})
    response = _delete_page(language, flow=flow, username=username, deleted=deleted, error=error, status=status)
    if deleted:
        response.delete_cookie(_DELETION_COOKIE, path="/delete-account")
    else:
        response.set_cookie(
            _DELETION_COOKIE, nonce, max_age=_DELETION_SECONDS, httponly=True, samesite="Strict",
            secure=request.is_secure or os.getenv("APP_ENV", "").lower() in {"prod", "production"}, path="/delete-account",
        )
    return response


def _delete_page(language, *, status=200, **context):
    response = make_response(render_template("delete_account.html", language=language, **context), status)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = "default-src 'none'; form-action 'self'; frame-ancestors 'none'; style-src 'unsafe-inline'"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response
