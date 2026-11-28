from flask import Blueprint, request, jsonify
from app.routes.web_session import feature_identity, feature_session
from app.services.search_service import search_users, search_posts, search_all

search_bp = Blueprint("search", __name__)


@search_bp.route("/search/users", methods=["GET"])
@feature_session(optional=True)
def api_search_users():
    viewer_username = feature_identity()
    query = request.args.get("q", default="", type=str).strip()
    page = request.args.get("page", default=1, type=int)
    limit = request.args.get("limit", default=10, type=int)

    if not query:
        return jsonify({"error": "Query parameter 'q' is required"}), 400

    data = search_users(
        query=query,
        page=page,
        limit=limit,
        viewer_username=viewer_username,
    )
    return jsonify(data), 200


@search_bp.route("/search/posts", methods=["GET"])
@feature_session(optional=True)
def api_search_posts():
    viewer_username = feature_identity()
    query = request.args.get("q", default="", type=str).strip()
    page = request.args.get("page", default=1, type=int)
    limit = request.args.get("limit", default=10, type=int)

    if not query:
        return jsonify({"error": "Query parameter 'q' is required"}), 400

    data = search_posts(query, page, limit, viewer_username=viewer_username)
    return jsonify(data), 200


@search_bp.route("/search", methods=["GET"])
@feature_session(optional=True)
def api_search_all():
    viewer_username = feature_identity()
    query = request.args.get("q", default="", type=str).strip()
    page = request.args.get("page", default=1, type=int)
    limit = request.args.get("limit", default=10, type=int)

    if not query:
        return jsonify({"error": "Query parameter 'q' is required"}), 400

    data = search_all(query, page, limit, viewer_username=viewer_username)
    return jsonify(data), 200
