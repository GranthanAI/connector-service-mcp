"""A fake GitHub-style OAuth server on 127.0.0.1:<random port> (Starlette under uvicorn, started inside the test).

    GET    /login/oauth/authorize        auto-approves (302 back with code and state), or error=access_denied on request
    POST   /login/oauth/access_token     checks client id and secret, the single-use code, redirect_uri and the PKCE S256
                                         verifier; can answer 200 with {"error": ...} like GitHub does
    GET    /user                         {"login", "id"} for a valid bearer token
    DELETE /applications/{id}/grant      basic auth + {"access_token"} in the body: 204, or 404 when already revoked

It also counts every request, so a test can prove that something never reached it. Never talks to github.com.
"""

import asyncio
import base64
import hashlib
import json
import secrets
import socket
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlencode

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response
from starlette.routing import Route

CLIENT_ID = "test-client-id"
CLIENT_SECRET = "test-client-secret"


@dataclass
class FakeOAuthServer:
    client_id: str = CLIENT_ID
    client_secret: str = CLIENT_SECRET
    deny: bool = False  # authorize answers error=access_denied
    token_answer_error: str | None = None  # the token endpoint answers 200 {"error": <this>}
    token_status: int | None = (
        None  # the token endpoint answers this HTTP status with an empty body
    )
    revoke_status: int | None = None  # the grant endpoint answers this status for every call
    user_login: str = "octocat"
    user_id: int = 583231
    counters: dict[str, int] = field(default_factory=dict)
    token_requests: list[dict[str, str]] = field(
        default_factory=list
    )  # form fields as received (test inspection)
    revoke_requests: list[dict[str, Any]] = field(default_factory=list)
    codes: dict[str, dict[str, str]] = field(default_factory=dict)
    tokens: set[str] = field(default_factory=set)
    revoked: set[str] = field(default_factory=set)
    port: int = 0
    _server: uvicorn.Server | None = None
    _task: "asyncio.Task[None] | None" = None

    # --- routes ---

    def _count(self, name: str) -> None:
        self.counters[name] = self.counters.get(name, 0) + 1

    async def authorize(self, request: Request) -> Response:
        self._count("authorize")
        q = request.query_params
        if q.get("client_id") != self.client_id or not q.get("redirect_uri"):
            return JSONResponse({"error": "bad_client"}, status_code=400)
        redirect = q["redirect_uri"]
        if self.deny:
            return RedirectResponse(
                f"{redirect}?{urlencode({'error': 'access_denied', 'state': q.get('state', '')})}",
                status_code=302,
            )
        code = "code_" + secrets.token_hex(8)
        self.codes[code] = {
            "challenge": q.get("code_challenge", ""),
            "method": q.get("code_challenge_method", ""),
            "redirect_uri": redirect,
            "scope": q.get("scope", ""),
            "state": q.get("state", ""),
        }
        return RedirectResponse(
            f"{redirect}?{urlencode({'code': code, 'state': q.get('state', '')})}", status_code=302
        )

    async def access_token(self, request: Request) -> Response:
        self._count("access_token")
        form = dict(parse_qsl((await request.body()).decode()))
        self.token_requests.append(form)
        if self.token_status is not None:
            return Response(status_code=self.token_status)
        if self.token_answer_error is not None:
            return JSONResponse(
                {
                    "error": self.token_answer_error,
                    "error_description": "fake: " + secrets.token_hex(4),
                }
            )
        if (
            form.get("client_id") != self.client_id
            or form.get("client_secret") != self.client_secret
        ):
            return JSONResponse({"error": "incorrect_client_credentials"})
        info = self.codes.pop(form.get("code", ""), None)  # single use
        if info is None:
            return JSONResponse({"error": "bad_verification_code"})
        if form.get("redirect_uri") != info["redirect_uri"]:
            return JSONResponse({"error": "redirect_uri_mismatch"})
        verifier = form.get("code_verifier", "")
        digest = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .rstrip(b"=")
            .decode()
        )
        if info["method"] != "S256" or digest != info["challenge"]:
            return JSONResponse({"error": "bad_verification_code"})
        token = "gho_FAKE" + secrets.token_hex(10)
        self.tokens.add(token)
        return JSONResponse(
            {
                "access_token": token,
                "token_type": "bearer",
                "scope": info["scope"].replace(" ", ","),
            }
        )

    async def user(self, request: Request) -> Response:
        self._count("user")
        token = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if token not in self.tokens or token in self.revoked:
            return JSONResponse({"message": "Bad credentials"}, status_code=401)
        return JSONResponse({"login": self.user_login, "id": self.user_id})

    async def grant(self, request: Request) -> Response:
        self._count("revoke")
        auth = request.headers.get("authorization", "")
        expected = (
            "Basic " + base64.b64encode(f"{self.client_id}:{self.client_secret}".encode()).decode()
        )
        body = json.loads(await request.body() or b"{}")
        self.revoke_requests.append(
            {
                "auth_ok": auth == expected,
                "path_client": request.path_params["client_id"],
                "body": body,
            }
        )
        if auth != expected:
            return JSONResponse({"message": "Bad credentials"}, status_code=401)
        if self.revoke_status is not None:
            return Response(status_code=self.revoke_status)
        token = body.get("access_token")
        if token not in self.tokens or token in self.revoked:
            return JSONResponse({"message": "Not Found"}, status_code=404)
        self.revoked.add(token)
        return Response(status_code=204)

    # --- lifecycle ---

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def start(self) -> str:
        app = Starlette(
            routes=[
                Route("/login/oauth/authorize", self.authorize),
                Route("/login/oauth/access_token", self.access_token, methods=["POST"]),
                Route("/user", self.user),
                Route("/applications/{client_id}/grant", self.grant, methods=["DELETE"]),
            ]
        )
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        config = uvicorn.Config(app, log_level="warning", lifespan="off")
        self._server = uvicorn.Server(config)
        self._task = asyncio.create_task(self._server.serve(sockets=[sock]))
        while not self._server.started:
            await asyncio.sleep(0.01)
        return self.base_url

    async def stop(self) -> None:
        if self._server is not None:
            self._server.should_exit = True
        if self._task is not None:
            await self._task
        self._server = self._task = None

    def total_requests(self) -> int:
        return sum(self.counters.values())
