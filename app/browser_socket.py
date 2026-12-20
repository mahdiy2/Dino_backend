"""Bind same-origin Engine.IO polling to the authenticated browser session."""

import hmac

from flask import g
from werkzeug.wrappers import Request, Response

from app.routes.web_session import _digest, _settings, browser_identity

BROWSER_SOCKET_SESSION = "secmessage.browser_socket_session"
BROWSER_SOCKET_ACCOUNT = "secmessage.browser_socket_account"
BROWSER_SOCKET_USERNAME = "secmessage.browser_socket_username"


def install_browser_socket_middleware(app, server):
    engine_app = app.wsgi_app
    # Socket.IO retains the initial Engine.IO request environ for this SID until disconnect.
    connections = server.environ

    def reject(environ, start_response, status):
        return Response(status=status, headers={"Cache-Control": "no-store"})(environ, start_response)

    def authenticate(environ, request, expected_digest):
        settings = _settings()
        if settings is None:
            return None, 503
        origin, cookie_name, _ = settings
        sent_origin = request.headers.get("Origin")
        if sent_origin != origin and (
            sent_origin is not None
            or request.method != "GET"
            or request.headers.get("Sec-Fetch-Site") != "same-origin"
        ):
            return None, 403
        cookie = request.cookies.get(cookie_name)
        if not cookie:
            return None, 401
        digest = _digest(cookie)
        if expected_digest is not None and not hmac.compare_digest(digest, expected_digest):
            return None, 401
        with app.request_context(environ.copy()):
            username, error = browser_identity()
            if error is not None:
                return None, error.status_code
            return (digest, username, g.messaging_account), None

    def middleware(environ, start_response):
        request = Request(environ)
        if request.path.rstrip("/") != "/socket.io":
            return engine_app(environ, start_response)
        sid = request.args.get("sid")
        previous = connections.get(sid, {})
        expected_digest = previous.get(BROWSER_SOCKET_SESSION)
        if expected_digest is None and request.args.get("web_session") != "1":
            return engine_app(environ, start_response)
        if request.args.get("transport") != "polling" or (sid and expected_digest is None):
            return reject(environ, start_response, 403)

        identity, error = authenticate(environ, request, expected_digest)
        if error is not None:
            return reject(environ, start_response, error)
        digest, username, account = identity
        if previous.get(BROWSER_SOCKET_ACCOUNT, account) != account:
            return reject(environ, start_response, 401)
        environ[BROWSER_SOCKET_ACCOUNT] = account
        environ[BROWSER_SOCKET_SESSION] = digest
        environ[BROWSER_SOCKET_USERNAME] = username

        # Polling GET can block while the session expires or is revoked. Recheck before sending.
        response_status = None
        response_headers = None

        def capture(status, headers, exc_info=None):
            nonlocal response_status, response_headers
            response_status, response_headers = status, headers
            return lambda _: None

        response = engine_app(environ, capture)
        _, error = authenticate(environ, request, digest)
        if error is not None:
            if hasattr(response, "close"):
                response.close()
            return reject(environ, start_response, error)
        response_headers = [(key, value) for key, value in response_headers if key.lower() != "cache-control"]
        response_headers.append(("Cache-Control", "no-store"))
        start_response(response_status, response_headers)
        return response

    app.wsgi_app = middleware
