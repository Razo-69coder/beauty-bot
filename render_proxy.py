"""
Пересыльщик на время переезда: Render больше не держит бэкенд,
а только передаёт все запросы на новый сервер (UPSTREAM_URL).

Зачем: старые версии iOS-приложения, разосланные ссылки записи /book/...
и уже выданные карты Apple Wallet обращаются на beauty-bot-44ou.onrender.com.

Запуск на Render: uvicorn render_proxy:app --host 0.0.0.0 --port $PORT
Переменные: UPSTREAM_URL (https://...), PROXY_SECRET (тот же, что в nginx на сервере).
"""
import os

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse
from starlette.routing import Route

UPSTREAM = os.environ["UPSTREAM_URL"].rstrip("/")
SECRET = os.getenv("PROXY_SECRET", "")

# Заголовки, которые нельзя пересылать как есть (hop-by-hop)
HOP = {
    "host", "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "content-length",
}

client = httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=10.0), follow_redirects=False)


async def forward(request: Request):
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP}
    # Настоящий IP клиента (первый в X-Forwarded-For от Render) — для лимитов на сервере
    xff = request.headers.get("x-forwarded-for", "")
    real_ip = xff.split(",")[0].strip() if xff else (request.client.host if request.client else "")
    headers["x-solvo-client-ip"] = real_ip
    headers["x-solvo-proxy"] = SECRET

    url = UPSTREAM + request.url.path
    if request.url.query:
        url += "?" + request.url.query

    body = await request.body()
    req = client.build_request(request.method, url, headers=headers, content=body)
    upstream = await client.send(req, stream=True)

    resp_headers = [(k, v) for k, v in upstream.headers.multi_items() if k.lower() not in HOP]

    async def body_iter():
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()

    resp = StreamingResponse(body_iter(), status_code=upstream.status_code)
    resp.raw_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in resp_headers]
    return resp


async def proxy_health(request: Request):
    return Response("proxy ok", media_type="text/plain")


METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"]
app = Starlette(routes=[
    Route("/__proxy_health", proxy_health),
    Route("/{path:path}", forward, methods=METHODS),
])
