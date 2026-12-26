"""Single-worker restricted EDAP analytical API; no arbitrary SQL endpoint."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import date
import logging
import os
from pathlib import Path
import sys
from time import perf_counter
from uuid import uuid4

import jwt
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel
from prometheus_client import CONTENT_TYPE_LATEST

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from secure_analytics import authorize_store,load_policy,open_restricted_release,store_sales
from telemetry import emit
from api.auth import load_key,verify_token
from api.telemetry import Metrics

logger=logging.getLogger("edap")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler=logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
logger.propagate=False
bearer=HTTPBearer(auto_error=False)

class SalesResponse(BaseModel):
    release_id:str
    store_id:str
    sales_lines:int
    net_sales:str

def create_app(governed_root:Path,scratch:Path,key:bytes):
    if not 32<=len(key)<=1024:raise ValueError("Invalid key length")
    @asynccontextmanager
    async def lifespan(app):
        metrics=Metrics(logger)
        policy=load_policy()
        pool=ThreadPoolExecutor(max_workers=1,thread_name_prefix="edap-reader")
        loop=asyncio.get_running_loop()
        ctx=open_restricted_release(governed_root,scratch)
        opened=False
        try:
            app.state.session=await loop.run_in_executor(pool,ctx.__enter__)
            opened=True
            app.state.pool=pool
            app.state.policy=policy
            app.state.metrics=metrics
            app.state.slot=asyncio.BoundedSemaphore(1)
            yield
        finally:
            try:
                if opened:await loop.run_in_executor(pool,ctx.__exit__,None,None,None)
            finally:pool.shutdown(wait=True)

    app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None,openapi_url=None)

    def subject(credentials: HTTPAuthorizationCredentials|None=Depends(bearer)):
        try:
            if credentials is None or credentials.scheme.lower()!="bearer":
                raise jwt.InvalidTokenError("Missing credentials")
            return verify_token(credentials.credentials,key)
        except (jwt.InvalidTokenError,ValueError,TypeError,OverflowError):
            raise HTTPException(401,"Invalid or missing credentials",headers={"WWW-Authenticate":"Bearer"}) from None

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request,exc):
        return JSONResponse(status_code=422,content={"detail":"Invalid request parameters"})

    @app.middleware("http")
    async def record_request(request:Request,call_next):
        start=perf_counter()
        request.state.request_id=uuid4().hex
        try:
            response=await call_next(request)
        except Exception:
            response=JSONResponse(status_code=500,content={"detail":"Internal service error"})
        route_path=getattr(request.scope.get("route"),"path",None)
        route={"/v1/stores/{store_id}/sales":"store_sales","/healthz":"health",
               "/metrics":"metrics"}.get(route_path,"unknown")
        seconds=perf_counter()-start
        app.state.metrics.request(route,response.status_code,seconds)
        response.headers["X-Request-ID"]=request.state.request_id
        response.headers["Cache-Control"]="no-store"
        emit(logger,"http_request",request_id=request.state.request_id,route=route,
             status=response.status_code,duration_ms=round(seconds*1000,3),
             release_id=app.state.session.release_id)
        return response

    @app.get("/healthz")
    async def health():
        return {"status":"ready"}

    @app.get("/metrics")
    async def metrics(principal:str=Depends(subject)):
        if principal!="edap-monitor":raise HTTPException(403,"Access denied")
        return Response(app.state.metrics.exposition(),headers={"Content-Type":CONTENT_TYPE_LATEST})

    @app.get("/v1/stores/{store_id}/sales",response_model=SalesResponse)
    async def sales(store_id:str,start:date,end:date,request:Request,principal:str=Depends(subject)):
        try:
            authorize_store(principal,store_id,app.state.policy)
        except PermissionError:
            raise HTTPException(403,"Store access denied") from None
        if not 0<(end-start).days<=app.state.policy["max_date_span_days"]:
            raise HTTPException(422,"Invalid date interval")
        slot=app.state.slot
        if slot.locked():raise HTTPException(503,"Analytical capacity busy",headers={"Retry-After":"1"})
        await slot.acquire()
        m=app.state.metrics
        m.inflight.inc()
        began=perf_counter()
        try:
            work=asyncio.get_running_loop().run_in_executor(
                app.state.pool,store_sales,app.state.session,principal,store_id,start,end,app.state.policy)
        except BaseException:
            m.inflight.dec();slot.release();raise
        def complete(future):
            # Release admission only when work actually finishes, even if the HTTP task is cancelled.
            outcome="error" if future.cancelled() or future.exception() is not None else "success"
            seconds=perf_counter()-began
            try:
                m.queries.labels(outcome).inc()
                m.query_latency.observe(seconds)
                emit(logger,"query_completed",request_id=request.state.request_id,release_id=app.state.session.release_id,
                     outcome=outcome,duration_ms=round(seconds*1000,3),result_rows=1 if outcome=="success" else 0)
            finally:
                m.inflight.dec();slot.release()
        work.add_done_callback(complete)
        try:
            result=await asyncio.shield(work)
        except Exception:
            raise HTTPException(500,"Analytical query failed") from None
        return SalesResponse(release_id=app.state.session.release_id,store_id=store_id,
                             sales_lines=result.sales_lines,net_sales=str(result.net_sales))
    return app

def app_factory():
    return create_app(Path(os.environ["EDAP_GOVERNED_ROOT"]),Path(os.environ["EDAP_SCRATCH_ROOT"]),load_key())
