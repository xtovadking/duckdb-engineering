"""Local HS256 issuer/validator; replace with managed asymmetric OIDC in deployed profiles."""
import os
from pathlib import Path
import stat
import time
import jwt

ISSUER="edap-local-issuer"
AUDIENCE="edap-analytics"
MAX_LIFETIME=300

def load_key():
    p=Path(os.environ["EDAP_JWT_KEY_FILE"])
    # The operator controls this path; reject unsafe permissions and non-regular inputs.
    meta=p.stat()
    if not stat.S_ISREG(meta.st_mode) or meta.st_uid!=os.getuid() or (meta.st_mode & 0o077):
        raise ValueError("JWT key must be a private regular file owned by the service user")
    key=p.read_bytes().strip()
    if len(key)<32 or len(key)>1024:
        raise ValueError("Require a strong provisioned HMAC key")
    return key

def verify_token(token: str,key:bytes)->str:
    if not 0<len(token)<=4096:raise jwt.InvalidTokenError("Invalid token")
    claims=jwt.decode(token,key,algorithms=["HS256"],issuer=ISSUER,audience=AUDIENCE,
                      options={"require":["sub","iss","aud","iat","nbf","exp"],"strict_aud":True})
    if (not isinstance(claims["sub"],str) or not 0<len(claims["sub"])<=128
            or any(type(claims[k]) is not int for k in ("iat","nbf","exp"))
            or not claims["iat"]<=claims["nbf"]<claims["exp"]
            or claims["exp"]-claims["iat"]>MAX_LIFETIME):
        raise jwt.InvalidTokenError("Invalid token claims")
    return claims["sub"]

def issue_lab_token(subject,key):
    now=int(time.time())
    return jwt.encode({"sub":subject,"iss":ISSUER,"aud":AUDIENCE,"iat":now,"nbf":now,
                       "exp":now+MAX_LIFETIME},key,algorithm="HS256")
