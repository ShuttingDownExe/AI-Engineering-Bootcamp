from fastapi import FastAPI, HTTPException
from fastapi import BackgroundTasks
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi import Request, Query

from azure.storage.blob.aio import BlobServiceClient
import chromadb

from openai import AsyncOpenAI

from dotenv import load_dotenv, find_dotenv

from typing import List
from pydantic import BaseModel
from pathlib import Path

from starlette.concurrency import run_in_threadpool

from .models.requestModel import ChatRequest, AttachFilesRequest
from .models.sessionModel import Session, Message

from .services.upload import process_uploaded_file, public_upload
from .services.upload import upload_file as upload_service

import os
import uuid
from datetime import datetime
import json

MAX_FILE_SIZE = 75 * 1024 * 1024
STORAGE_CONTAINER = "temp-storage"

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type"]
)

load_dotenv(find_dotenv())

OPENAI_BASE_URL = os.getenv("OPENAI_BASE_URL")
API_KEY = os.getenv("API_KEY")
MODEL = os.getenv("MODEL")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
CHROMA_HOST = os.getenv("CHROMA_HOST")
CHROMA_PORT = os.getenv("CHROMA_PORT")
EMBEDDING_BASE_URL = os.getenv("EMBEDDING_BASE_URL")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL")

if not EMBEDDING_BASE_URL or not EMBEDDING_MODEL:
    raise RuntimeError("Docker Model Runner embedding model must be configured")


client = AsyncOpenAI(
    base_url=OPENAI_BASE_URL,
    api_key=API_KEY
)
embedding_client = AsyncOpenAI(
    base_url=EMBEDDING_BASE_URL,
    api_key="not-needed",
)

def get_blob_service_client() -> BlobServiceClient:
    if not AZURE_STORAGE_CONNECTION_STRING:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING must be set")

    return BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)

blob_service_client = get_blob_service_client()

chroma_client = chromadb.HttpClient(
    host=CHROMA_HOST,
    port=int(CHROMA_PORT or "8000")
)
chunks_collection = chroma_client.get_or_create_collection(
    "uploaded_chunks",
    embedding_function=None,
)

session_store : List[Session] = []
session_files: dict[uuid.UUID, list[uuid.UUID]] = {}
uploads: dict[uuid.UUID, dict] = {}


@app.post("/session")
async def create_session() -> Session:
    session = Session(
        id=uuid.uuid4(),
        name="temp-name",
        messages=[]
    )
    session_store.append(session)
    return session

class sessionListItem(BaseModel):
    id: uuid.UUID
    name: str

@app.get("/session")
async def get_sessions() -> List[sessionListItem]:
    session_ids = []
    for session in session_store:
        session_ids.append(sessionListItem(id=session.id, name=session.name))
    return session_ids

__SESSION_NAME_PROMPT = """
Write a concise title for this conversation.
Use 3 to 6 words. Return only the title, without quotation marks.
"""

async def generate_title(session: Session, first_prompt: str) -> str | None:
    try:
        response = await client.chat.completions.create(
            model=MODEL,
            messages=[
                {"role": "system", "content": __SESSION_NAME_PROMPT},
                {"role": "user", "content": first_prompt},
            ],
            stream=False,
            max_tokens=1024,
            temperature=0,
        )

        title = response.choices[0].message.content
        if title and title.strip():
            session.name = title.strip()
            return session.name
    except Exception as e:
        print(f"TITLE GENERATION ERROR: {e.__class__.__name__}: {e}")
    return None

async def search_chunks(
    session_id: uuid.UUID,
    question: str,
    limit: int = 4
) -> list[dict]:
    embedding_response = await embedding_client.embeddings.create(
        model=EMBEDDING_MODEL,
        input=question,
    )
    query_embedding = embedding_response.data[0].embedding

    result = await run_in_threadpool(
        chunks_collection.query,
        query_embeddings=[query_embedding],
        n_results=limit,
        where={"session_id": str(session_id)}
    )

    documents = result["documents"][0] or []
    metadatas = result["metadatas"][0] or []

    return [
        {"content": document, **metadata}
        for document, metadata in zip(documents, metadatas)
        if document is not None and metadata is not None
    ]

__SYSTEM_PROMPT = """
You are a helpful assistant that answers questions. You may or may not be provided with the information required to answer the question. The information if provided will be in the form of document excerpts, tool use instructions/outputs, web search results, or any other relevant information. If the information provided is insufficient to answer the question, you should say so. If no information is provided, you should answer the question to the best of your ability based on your own knowledge.
"""


async def llm_stream_chunk(session: Session):
    if len(session.messages) == 1:
        title = await generate_title(
            session=session,
            first_prompt=session.messages[0].content,
        )
        if title:
            yield f"data: {json.dumps({'type': 'title', 'text': title})}\n\n"

    question = session.messages[-1].content
    relevant_chunks = await search_chunks(session_id=session.id, question=question)

    document_context = "\n\n".join(
        f"[Source: {chunk["filename"]}, page: {chunk["page"]}]\n"
        f"{chunk['content']}"
        for chunk in relevant_chunks
    )

    history = [
        {
            "role": "system",
            "content": (
                __SYSTEM_PROMPT+
                f"Document Excerpts: {document_context}"+
                f"Tool Outputs: "+
                f"Web Search Results: "
            )
        },
        *[
            {"role": message.persona, "content": message.content}
            for message in session.messages
        ]
    ]

    stream = await client.chat.completions.create(
        model=MODEL,
        messages=history,
        stream=True,
    )

    response_parts = []
    reasoning_parts = []

    async for chunk in stream:
        if not chunk.choices:
            continue

        delta = chunk.choices[0].delta.model_dump(exclude_none=True)

        reasoning = delta.get("reasoning_content")
        if reasoning:
            reasoning_parts.append(reasoning)
            yield (
                f"data: {json.dumps({'type': 'reasoning', 'text': reasoning})}\n\n"
            )

        content = delta.get("content")
        if content:
            response_parts.append(content)
            yield (
                f"data: {json.dumps({'type': 'answer', 'text': content})}\n\n"
            )

    session.messages.append(
        Message(
            persona="assistant",
            content="".join(response_parts),
            reasoning="".join(reasoning_parts),
            time=datetime.now(),
        )
    )

 

@app.post("/session/{session_id}/chat")
async def chat(session_id: uuid.UUID, prompt: ChatRequest):
    target_session: Session = next(
        (session for session in session_store if session.id == session_id),
        None
    )
    if target_session is None:
        raise HTTPException(status_code=404, detail="SESSION_NOT_FOUND")

    target_session.messages.append(
        Message(persona="user", content=prompt.message, time=datetime.now())
    )

    return StreamingResponse(llm_stream_chunk(target_session), media_type="text/event-stream")

@app.get("/session/{session_id}/chat")
async def get_chat(session_id: uuid.UUID) -> List[Message]:
    target_session: Session = next(
        (session for session in session_store if session.id == session_id),
        None
    )
    if target_session is None:
        raise HTTPException(status_code=404, detail="SESSION_NOT_FOUND")
    return target_session.messages

@app.post("/uploads")
async def upload_file(
    request: Request,
    filename: str = Query(min_length=5, max_length=255),
):
    metadata = await upload_service(
        request=request,
        blob_service_client=blob_service_client,
        uploads=uploads,
        MAX_FILE_SIZE=MAX_FILE_SIZE,
        filename=filename,
    )
    return public_upload(metadata)

@app.get("/uploads/{file_id}")
async def get_upload(file_id: uuid.UUID):
    upload = uploads.get(file_id)
    if upload is None:
        raise HTTPException(status_code=404, detail="UPLOAD_NOT_FOUND")

    return public_upload(upload)

@app.post("/session/{session_id}/files")
async def attach_files(
    session_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    request: AttachFilesRequest
):
    session = next(
        (s for s in session_store if s.id == session_id),
        None,
    )
    if session is None:
        raise HTTPException(status_code=404, detail="SESSION_NOT_FOUND")

    for file_id in request.file_ids:
        upload = uploads.get(file_id)
        if upload is None:
            raise HTTPException(status_code=404, detail="UPLOAD_NOT_FOUND")

        if upload["status"] != "uploaded":
            raise HTTPException(status_code=409, detail="UPLOAD_NOT_READY")

        if upload["session_id"] not in (None, session_id):
            raise HTTPException(status_code=409, detail="UPLOAD_ALREADY_ATTACHED")

    for file_id in request.file_ids:
        uploads[file_id]["session_id"] = session_id
        uploads[file_id]["status"] = "processing"
        attached_files = session_files.setdefault(session_id, [])
        if file_id not in attached_files:
            attached_files.append(file_id)
        background_tasks.add_task(
            process_uploaded_file,
            file_id,
            Path(uploads[file_id]["temp_path"]),
            uploads,
            blob_service_client,
            chunks_collection,
            embedding_client,
            EMBEDDING_MODEL,
        )

    return {"attached": request.file_ids}