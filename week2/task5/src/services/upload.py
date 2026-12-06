import json
import logging
import uuid
from pathlib import Path

import aiofiles

from azure.storage.blob import ContentSettings
from azure.storage.blob.aio import BlobServiceClient
from chromadb import Collection
from openai import AsyncOpenAI

from fastapi import HTTPException, Query, Request
from starlette.concurrency import run_in_threadpool

from .extraction import chunk_pages, extract_pages

UPLOAD_DIR = Path("uploads")
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
STORAGE_CONTAINER = "temp-storage"
logger = logging.getLogger(__name__)


class UploadTooLargeError(Exception):
    pass


class IncorrectFileTypeError(Exception):
    pass


async def process_uploaded_file(
    file_id: uuid.UUID,
    temp_path: Path,
    uploads: dict[uuid.UUID, dict],
    blob_service_client: BlobServiceClient,
    chunks_collection: Collection,
    embedding_client: AsyncOpenAI,
    embedding_model: str,
) -> None:
    metadata = uploads[file_id]

    try:
        pages = await run_in_threadpool(extract_pages, temp_path)
        chunks = await run_in_threadpool(chunk_pages, pages)
        stored_chunks = [
            {
                **chunk,
                "file_id": str(file_id),
                "filename": metadata["filename"],
                "content_type": metadata["content_type"],
                "size": metadata["size"],
                "session_id": str(metadata["session_id"]),
            }
            for chunk in chunks
        ]

        if stored_chunks:
            embedding_response = await embedding_client.embeddings.create(
                model=embedding_model,
                input=[chunk["content"] for chunk in stored_chunks],
            )
            embeddings = [
                item.embedding
                for item in sorted(embedding_response.data, key=lambda item: item.index)
            ]

            await run_in_threadpool(
                chunks_collection.upsert,
                ids=[f"{file_id}:{chunk['chunk_index']}" for chunk in stored_chunks],
                embeddings=embeddings,
                documents=[chunk["content"] for chunk in stored_chunks],
                metadatas=[
                    {
                        "session_id": str(metadata["session_id"]),
                        "file_id": str(file_id),
                        "filename": metadata["filename"],
                        "page": chunk["page"],
                        "chunk_index": chunk["chunk_index"]
                    }
                    for chunk in stored_chunks
                ],
            )
        metadata["chunk_count"] = len(stored_chunks)
        metadata["status"] = "ready"


    except Exception as error:
        metadata["status"] = "failed"
        metadata["error"] = str(error)
        logger.exception("Failed to process uploaded file %s", file_id)
    finally:
        await run_in_threadpool(temp_path.unlink, missing_ok=True)




async def upload_file(
    request: Request,
    blob_service_client: BlobServiceClient,
    uploads: dict[uuid.UUID, dict],
    MAX_FILE_SIZE: int,
    filename: str = Query(min_length=5, max_length=255),
) -> dict:
    if Path(filename).suffix.lower() != ".pdf":
        raise HTTPException(status_code=415, detail="Only PDF uploads are supported")

    content_length = request.headers.get("content-length")
    if content_length is not None and content_length.isdigit():
        if int(content_length) > MAX_FILE_SIZE:
            raise HTTPException(
                status_code=413,
                detail="File exceeds the upload size limit",
            )

    file_id = uuid.uuid4()
    temp_path = UPLOAD_DIR / f"{file_id}.tmp"
    blob_name = f"{file_id}.pdf"
    chunks_blob_name = f"chunks/{file_id}.json"
    container_client = blob_service_client.get_container_client(STORAGE_CONTAINER)
    blob_client = container_client.get_blob_client(blob_name)
    content_type = request.headers.get("content-type", "application/octet-stream")
    size_bytes = 0
    metadata = {
        "id": str(file_id),
        "filename": filename,
        "content_type": content_type,
        "size": 0,
        "session_id": None,
        "status": "uploading",
        "temp_path": str(temp_path),
        "blob_name": blob_name,
        "chunks_blob_name": chunks_blob_name,
        "error": None,
    }
    uploads[file_id] = metadata

    async def request_stream():
        nonlocal size_bytes
        async with aiofiles.open(temp_path, "wb") as local_file:
            async for chunk in request.stream():
                size_bytes += len(chunk)
                if size_bytes > MAX_FILE_SIZE:
                    raise UploadTooLargeError
                await local_file.write(chunk)
                yield chunk

    try:
        await blob_client.upload_blob(
            request_stream(),
            overwrite=True,
            content_settings=ContentSettings(content_type=content_type),
        )
    except Exception as error:
        metadata["status"] = "failed"
        metadata["error"] = str(error)
        await run_in_threadpool(temp_path.unlink, missing_ok=True)
        if isinstance(error, UploadTooLargeError) or size_bytes > MAX_FILE_SIZE:
            raise HTTPException(
                status_code=413,
                detail="File exceeds the upload size limit",
            ) from error
        raise HTTPException(
            status_code=502,
            detail=f"Failed to upload file to Azure Blob Storage: {error}",
        ) from error

    metadata["size"] = size_bytes
    metadata["status"] = "uploaded"
    return metadata


def public_upload(upload: dict) -> dict:
    return {key: value for key, value in upload.items() if key != "temp_path"}