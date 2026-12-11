from fastapi import APIRouter

from src.api.documents.v1.router import router as documents_v1_router
from src.api.exports.v1.router import router as exports_v1_router
from src.api.files.v1.router import router as files_v1_router

router = APIRouter(prefix="/api")
v1_router = APIRouter(prefix="/v1")
v1_router.include_router(documents_v1_router)
v1_router.include_router(files_v1_router)
v1_router.include_router(exports_v1_router)
router.include_router(v1_router)
