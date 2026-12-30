"""Admin catalogue and the separate player-only download route."""

from fastapi import APIRouter, Depends, Form, HTTPException, Request, Response, UploadFile

from obs import audio
from obs.api.audit import contract_audit, set_contract_audit_resource_id
from obs.api.auth import get_admin_user
from obs.audio.mp3 import MAX_FILE_BYTES
from obs.db.database import Database, get_db

router = APIRouter(tags=["Audio"])
player_router = APIRouter()
_NO_STORE = {"Cache-Control": "no-store"}


@router.get("")
async def list_clips(_admin: str = Depends(get_admin_user), db: Database = Depends(get_db)):
    return await audio.catalogue(db)


@router.post("", status_code=201, dependencies=[Depends(contract_audit("POST", "/api/v1/audio"), scope="function")])
async def upload(request: Request, file: UploadFile, name: str = Form(...), _admin: str = Depends(get_admin_user), db: Database = Depends(get_db)):
    if len((await request.form()).multi_items()) != 2:
        raise HTTPException(400, "oneFile")
    data = await file.read(MAX_FILE_BYTES + 1)
    try:
        clip = await audio.add(db, name, data)
    except ValueError as exc:
        code = str(exc)
        raise HTTPException({"duplicate": 409, "tooLarge": 413, "quota": 413}.get(code, 400), code) from exc
    set_contract_audit_resource_id(request, clip["media_id"])
    return clip


@router.get("/{media_id}/preview")
async def preview(media_id: str, _admin: str = Depends(get_admin_user), db: Database = Depends(get_db)):
    row = await db.fetchone("SELECT audio FROM audio_clips WHERE media_id=?", (media_id,))
    if not row:
        raise HTTPException(404, "missing")
    return Response(row["audio"], media_type="audio/mpeg", headers=_NO_STORE)


@router.delete("/{media_id}", status_code=204, dependencies=[Depends(contract_audit("DELETE", "/api/v1/audio/{media_id}"), scope="function")])
async def delete(request: Request, media_id: str, _admin: str = Depends(get_admin_user), db: Database = Depends(get_db)):
    cursor = await db.execute("DELETE FROM audio_clips WHERE media_id=?", (media_id,))
    if not cursor.rowcount:
        raise HTTPException(404, "missing")
    set_contract_audit_resource_id(request, media_id)


@player_router.api_route(audio.PLAYER_PATH, methods=["GET", "HEAD"], include_in_schema=False)
async def download(request: Request, token: str = ""):
    data = audio.retrieve(token, request.client.host if request.client else None)
    if data is None:
        return Response(status_code=404, headers=_NO_STORE)
    return Response(data if request.method == "GET" else b"", media_type="audio/mpeg", headers={**_NO_STORE, "Content-Length": str(len(data))})
