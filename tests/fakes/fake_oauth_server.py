"""A fake GitHub-style OAuth server on 127.0.0.1:<random port> (Starlette under uvicorn, started inside the test).

    GET    /login/oauth/authorize        auto-approves (302 back with code and state), or error=access_denied on request
    POST   /login/oauth/access_token     checks client id and secret, the single-use code, redirect_uri and the PKCE S256
                                         verifier; can answer 200 with {"error": ...} like GitHub does
    GET    /user                         {"login", "id"} for a valid bearer token
    DELETE /applications/{id}/grant      basic auth + {"access_token"} in the body: 204, or 404 when already revoked

A Notion-style MCP authorization server too (OAuth discovery + dynamic client registration + rotating refresh tokens):
    GET /mcp (401), the protected-resource metadata at the header-named URL, the path-inserted URL or the host root
    (switchable), /.well-known/oauth-authorization-server, POST /register, GET /authorize, POST /token (code and refresh)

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
    # --- Notion-style MCP authorization server ---
    metadata_route: str = (
        "root"  # where the protected-resource metadata is: "header" | "path" | "root" | "none"
    )
    registration_enabled: bool = True
    metadata_other_host: str | None = (
        None  # authorization_servers points to this host instead of ours
    )
    endpoints_other_host: str | None = (
        None  # the AS metadata's endpoints point to this host instead of ours
    )
    scopes_supported: list[str] = field(default_factory=list)
    refresh_error: str | None = (
        None  # "invalid_grant" | "invalid_client" | "temporarily_unavailable" | "500" | "429"
    )
    dcr_token_error: str | None = None  # the code exchange answers 400 {"error": <this>}
    identity: dict[str, str] = field(
        default_factory=lambda: {"workspace_id": "ws-1", "workspace_name": "Acme workspace"}
    )
    access_ttl: int = 28800
    registered: dict[str, dict[str, Any]] = field(
        default_factory=dict
    )  # client id -> {redirect_uris}
    registrations: list[dict[str, Any]] = field(
        default_factory=list
    )  # the bodies of POST /register
    authorize_requests: list[dict[str, str]] = field(default_factory=list)
    dcr_codes: dict[str, dict[str, str]] = field(default_factory=dict)
    grants: dict[str, dict[str, Any]] = field(default_factory=dict)
    refresh_requests: list[dict[str, str]] = field(default_factory=list)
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

    # --- Notion-style discovery, registration and tokens ---

    def _issuer(self) -> str:
        return self.metadata_other_host or self.base_url

    def _resource_doc(self) -> dict[str, Any]:
        return {"resource": f"{self.base_url}/mcp", "authorization_servers": [self._issuer()]}

    async def mcp(self, request: Request) -> Response:
        self._count("probe")
        headers = {}
        if self.metadata_route == "header":
            headers["WWW-Authenticate"] = (
                f'Bearer realm="OAuth", resource_metadata="{self.base_url}/rm-doc"'
            )
        return Response(status_code=401, headers=headers)

    async def rm_doc(self, request: Request) -> Response:
        self._count("wk_header")
        return (
            JSONResponse(self._resource_doc())
            if self.metadata_route == "header"
            else Response(status_code=404)
        )

    async def wk_resource_path(self, request: Request) -> Response:
        self._count("wk_path")
        return (
            JSONResponse(self._resource_doc())
            if self.metadata_route == "path"
            else Response(status_code=404)
        )

    async def wk_resource_root(self, request: Request) -> Response:
        self._count("wk_root")
        return (
            JSONResponse(self._resource_doc())
            if self.metadata_route == "root"
            else Response(status_code=404)
        )

    async def wk_as(self, request: Request) -> Response:
        self._count("wk_as")
        host = self.endpoints_other_host or self.base_url
        doc: dict[str, Any] = {
            "issuer": self._issuer(),
            "authorization_endpoint": f"{host}/authorize",
            "token_endpoint": f"{host}/token",
            "code_challenge_methods_supported": ["S256"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "scopes_supported": self.scopes_supported,
        }
        if self.registration_enabled:
            doc["registration_endpoint"] = f"{host}/register"
        return JSONResponse(doc)

    async def register(self, request: Request) -> Response:
        self._count("register")
        body = json.loads(await request.body() or b"{}")
        self.registrations.append(body)
        uris = body.get("redirect_uris")
        if (
            not isinstance(uris, list)
            or not uris
            or body.get("token_endpoint_auth_method") != "none"
        ):
            return JSONResponse({"error": "invalid_client_metadata"}, status_code=400)
        client_id = "dcr_" + secrets.token_hex(6)
        self.registered[client_id] = {"redirect_uris": list(uris)}
        return JSONResponse(
            {"client_id": client_id, "redirect_uris": uris, "token_endpoint_auth_method": "none"},
            status_code=201,
        )

    async def dcr_authorize(self, request: Request) -> Response:
        self._count("dcr_authorize")
        q = {k: v for k, v in request.query_params.items()}
        self.authorize_requests.append(q)
        client = self.registered.get(q.get("client_id", ""))
        if client is None or q.get("redirect_uri") not in client["redirect_uris"]:
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        redirect = q["redirect_uri"]
        if self.deny:
            return RedirectResponse(
                f"{redirect}?{urlencode({'error': 'access_denied', 'state': q.get('state', '')})}",
                status_code=302,
            )
        code = "ncode_" + secrets.token_hex(8)
        self.dcr_codes[code] = {"client_id": q["client_id"], "challenge": q.get("code_challenge", ""),
                                "method": q.get("code_challenge_method", ""), "redirect_uri": redirect}  # fmt: skip
        return RedirectResponse(
            f"{redirect}?{urlencode({'code': code, 'state': q.get('state', '')})}", status_code=302
        )

    def _issue(self, grant_id: str) -> dict[str, Any]:
        grant = self.grants[grant_id]
        access, refresh = "ntn_ACC_" + secrets.token_hex(8), "ntn_REF_" + secrets.token_hex(8)
        if grant["current"] is not None:
            grant["previous"] = grant["current"]
        grant["current"] = refresh
        grant["history"].append(refresh)
        grant["access"] = access
        return {
            "access_token": access,
            "token_type": "bearer",
            "expires_in": self.access_ttl,
            "refresh_token": refresh,
        }

    async def dcr_token(self, request: Request) -> Response:
        self._count("dcr_token")
        form = dict(parse_qsl((await request.body()).decode()))
        if form.get("grant_type") == "refresh_token":
            return await self._refresh(form)
        self.token_requests.append(form)
        if self.dcr_token_error is not None:
            return JSONResponse({"error": self.dcr_token_error}, status_code=400)
        info = self.dcr_codes.pop(form.get("code", ""), None)
        client = self.registered.get(form.get("client_id", ""))
        if info is None or client is None or info["client_id"] != form["client_id"]:
            return JSONResponse({"error": "invalid_grant"}, status_code=400)
        verifier = form.get("code_verifier", "")
        digest = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .rstrip(b"=")
            .decode()
        )
        if (
            form.get("redirect_uri") != info["redirect_uri"]
            or info["method"] != "S256"
            or digest != info["challenge"]
        ):
            return JSONResponse({"error": "invalid_grant"}, status_code=400)
        grant_id = "grant_" + secrets.token_hex(4)
        self.grants[grant_id] = {
            "client_id": form["client_id"],
            "current": None,
            "previous": None,
            "history": [],
            "revoked": False,
        }
        return JSONResponse({**self._issue(grant_id), **self.identity})

    async def _refresh(self, form: dict[str, str]) -> Response:
        self.refresh_requests.append(form)
        err = self.refresh_error
        if err == "invalid_client":
            return JSONResponse({"error": "invalid_client"}, status_code=401)
        if err == "invalid_grant":
            return JSONResponse({"error": "invalid_grant"}, status_code=400)
        if err == "temporarily_unavailable":
            return JSONResponse({"error": "temporarily_unavailable"}, status_code=503)
        if err == "500":
            return Response(status_code=500)
        if err == "429":
            return Response(status_code=429, headers={"Retry-After": "7"})
        token = form.get("refresh_token", "")
        for grant_id, grant in self.grants.items():
            if token not in grant["history"]:
                continue
            if grant["revoked"] or form.get("client_id") != grant["client_id"]:
                return JSONResponse({"error": "invalid_grant"}, status_code=400)
            if token not in (grant["current"], grant["previous"]):
                grant["revoked"] = True  # reuse of an older token revokes the whole grant
                return JSONResponse({"error": "invalid_grant"}, status_code=400)
            return JSONResponse(self._issue(grant_id))
        return JSONResponse({"error": "invalid_grant"}, status_code=400)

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
                Route("/mcp", self.mcp),
                Route("/rm-doc", self.rm_doc),
                Route("/.well-known/oauth-protected-resource/mcp", self.wk_resource_path),
                Route("/.well-known/oauth-protected-resource", self.wk_resource_root),
                Route("/.well-known/oauth-authorization-server", self.wk_as),
                Route("/register", self.register, methods=["POST"]),
                Route("/authorize", self.dcr_authorize),
                Route("/token", self.dcr_token, methods=["POST"]),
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
