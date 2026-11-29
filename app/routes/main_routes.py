from datetime import timezone
import os

from flask import (
    Blueprint,
    Response,
    jsonify,
    render_template,
    stream_with_context,
    current_app,
    send_from_directory,
    request,
)
from minio.error import S3Error
from werkzeug.http import http_date, parse_date, parse_range_header, unquote_etag

from app.extensions.minio_client import get_minio_client
from app.services import app_update_service
from app.services import about_us_service

main_bp = Blueprint("main", __name__)


@main_bp.route("", methods=["GET"])
def main():
    return render_template('index.html')


@main_bp.route("/download/app", methods=["GET"])
def download_apk():
    release_dir = os.path.join(current_app.root_path, "..", "release")
    release_dir = os.path.abspath(release_dir)
    filename = "app-release.apk"
    if not os.path.isfile(os.path.join(release_dir, filename)):
        return jsonify({"error": "APK not found"}), 404
    return send_from_directory(
        release_dir, filename, as_attachment=True, download_name=filename
    )


@main_bp.route("/api/app/version-check", methods=["POST"])
def check_app_version():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON body"}), 400

    raw_version = data.get("version")
    platform = data.get("platform") or "android"

    if not isinstance(raw_version, str) or not raw_version.strip():
        return jsonify({"error": "version is required"}), 400

    try:
        evaluation = app_update_service.evaluate_version(
            version=raw_version,
            platform=platform,
        )
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

    download_url = evaluation.get("download_url")
    if download_url is not None:
        download_url = app_update_service.resolve_download_url(
            download_url=download_url,
            request=request,
            public_base_url=current_app.config.get("APP_PUBLIC_BASE_URL"),
        )

    payload = {
        "action": evaluation["action"],
        "is_blocking": bool(evaluation["is_blocking"]),
        "title": evaluation.get("title"),
        "message": evaluation.get("message"),
        "download_url": download_url,
        "normalized_version": evaluation.get("normalized_version"),
        "latest_version": evaluation.get("latest_version"),
    }
    return jsonify(payload), 200


@main_bp.route("/api/about-us", methods=["GET"])
def get_about_us():
    return jsonify(about_us_service.get_public_about_us()), 200


def _is_media_not_found(error: S3Error) -> bool:
    return error.code in {"NoSuchKey", "NoSuchBucket", "NoSuchObject"}


def _media_error_response(error: S3Error):
    if _is_media_not_found(error):
        return jsonify({"error": "Media not found"}), 404
    return jsonify({"error": "Media unavailable"}), 503


def _build_etag(value: str | None) -> str | None:
    if not value:
        return None
    value = str(value).strip()
    if not value:
        return None
    if value.startswith('"') and value.endswith('"'):
        return value
    return f'"{value}"'


def _build_last_modified(value):
    if not value:
        return None
    if hasattr(value, "timestamp"):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return http_date(value.timestamp())
    return str(value)


def _matches_if_none_match(if_none_match: str | None, etag: str | None) -> bool:
    if not if_none_match or not etag:
        return False
    candidates = [part.strip() for part in if_none_match.split(",") if part.strip()]
    if "*" in candidates:
        return True
    etag_value = etag.strip('"')
    return any(candidate.strip('"') == etag_value for candidate in candidates)


def _matches_if_modified_since(if_modified_since: str | None, last_modified) -> bool:
    if not if_modified_since or not last_modified:
        return False

    since_dt = parse_date(if_modified_since)
    if since_dt is None:
        return False

    last_modified_dt = last_modified
    if hasattr(last_modified_dt, "tzinfo"):
        if last_modified_dt.tzinfo is None:
            last_modified_dt = last_modified_dt.replace(tzinfo=timezone.utc)
    else:
        last_modified_dt = parse_date(str(last_modified_dt))
        if last_modified_dt is None:
            return False

    if since_dt.tzinfo is None:
        since_dt = since_dt.replace(tzinfo=timezone.utc)

    return int(last_modified_dt.timestamp()) <= int(since_dt.timestamp())


def _build_media_headers(*, content_type: str, content_length, etag: str | None, last_modified):
    cache_max_age = max(
        int(current_app.config.get("MEDIA_CACHE_MAX_AGE_SECONDS", 7 * 24 * 60 * 60)),
        0,
    )
    cache_control = f"public, max-age={cache_max_age}"
    if current_app.config.get("MEDIA_CACHE_IMMUTABLE", True):
        cache_control = f"{cache_control}, immutable"

    headers = {
        "Cache-Control": cache_control,
        "Accept-Ranges": "bytes",
        "Content-Type": content_type or "application/octet-stream",
    }

    if content_length is not None:
        headers["Content-Length"] = str(content_length)

    etag_header = _build_etag(etag)
    if etag_header:
        headers["ETag"] = etag_header

    last_modified_header = _build_last_modified(last_modified)
    if last_modified_header:
        headers["Last-Modified"] = last_modified_header

    return headers


@main_bp.route("/media/<path:object_name>", methods=["GET", "HEAD"])
def get_media(object_name: str):
    bucket = current_app.config["MINIO_BUCKET"]
    minio = get_minio_client()
    normalized_object_name = object_name.lstrip("/")

    if normalized_object_name.startswith("static/"):
        return current_app.send_static_file(normalized_object_name[len("static/"):])

    try:
        stat = minio.stat_object(
            bucket_name=bucket,
            object_name=normalized_object_name,
        )
    except S3Error as e:
        return _media_error_response(e)
    except Exception:
        return jsonify({"error": "Media unavailable"}), 503

    headers = _build_media_headers(
        content_type=getattr(stat, "content_type", None) or "application/octet-stream",
        content_length=getattr(stat, "size", None),
        etag=getattr(stat, "etag", None),
        last_modified=getattr(stat, "last_modified", None),
    )

    if _matches_if_none_match(request.headers.get("If-None-Match"), headers.get("ETag")):
        return Response(status=304, headers=headers)
    if _matches_if_modified_since(
        request.headers.get("If-Modified-Since"),
        getattr(stat, "last_modified", None),
    ):
        return Response(status=304, headers=headers)

    if request.method == "HEAD":
        return Response(status=200, headers=headers)

    status = 200
    object_options = {}
    size = getattr(stat, "size", None)
    range_header = request.headers.get("Range")
    if range_header and size is not None:
        if_range = request.if_range
        etag, weak_etag = unquote_etag(headers.get("ETag"))
        if_range_header = request.headers.get("If-Range")
        use_range = not if_range_header or (
            if_range.etag is not None and not if_range_header.startswith("W/")
            and not weak_etag and if_range.etag == etag
        ) or (
            if_range.date is not None
            and headers.get("Last-Modified") == http_date(if_range.date)
        )
        if use_range:
            parsed_range = parse_range_header(range_header)
            byte_range = parsed_range.range_for_length(size) if parsed_range else None
            if byte_range is None:
                return Response(status=416, headers={"Accept-Ranges": "bytes", "Content-Range": f"bytes */{size}"})
            start, stop = byte_range
            length = stop - start
            object_options = {"offset": start, "length": length}
            headers["Content-Range"] = f"bytes {start}-{stop - 1}/{size}"
            headers["Content-Length"] = str(length)
            status = 206

    try:
        minio_response = minio.get_object(
            bucket_name=bucket,
            object_name=normalized_object_name,
            **object_options,
        )
    except S3Error as e:
        if _is_media_not_found(e):
            return jsonify({"error": "Media not found"}), 404
        return jsonify({"error": "Media unavailable"}), 503
    except Exception:
        return jsonify({"error": "Media unavailable"}), 503

    chunk_size = max(
        int(current_app.config.get("MEDIA_STREAM_CHUNK_SIZE", 256 * 1024)),
        1024,
    )

    def _stream():
        try:
            for chunk in minio_response.stream(chunk_size):
                yield chunk
        finally:
            minio_response.close()
            minio_response.release_conn()

    return Response(
        stream_with_context(_stream()),
        status=status,
        headers=headers,
        direct_passthrough=True,
    )
