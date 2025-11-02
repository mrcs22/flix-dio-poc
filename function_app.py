import base64
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import azure.functions as func
from azure.core.exceptions import ResourceExistsError
from azure.cosmos import CosmosClient, PartitionKey
from azure.cosmos.exceptions import CosmosHttpResponseError
from azure.storage.blob import BlobServiceClient, ContentSettings

app = func.FunctionApp()

BLOB_VIDEO_CONTAINER = os.getenv("VIDEO_CONTAINER_NAME", "videos")
BLOB_THUMB_CONTAINER = os.getenv("THUMB_CONTAINER_NAME", "thumbnails")


def _json_response(payload: Any, status_code: int = 200) -> func.HttpResponse:
    return func.HttpResponse(
        body=json.dumps(payload, ensure_ascii=False),
        status_code=status_code,
        mimetype="application/json",
    )


def _error_response(message: str, status_code: int = 400) -> func.HttpResponse:
    return _json_response({"error": message}, status_code=status_code)


def _load_json_body(req: func.HttpRequest) -> Optional[Dict[str, Any]]:
    try:
        body = req.get_json()
    except ValueError:
        return None

    if not isinstance(body, dict):
        return None

    return body


def _get_value_case_insensitive(data: Dict[str, Any], key: str) -> Any:
    for current_key, value in data.items():
        if current_key.lower() == key.lower():
            return value
    return None


def _decode_file_content(raw_value: Any) -> Optional[bytes]:
    if not isinstance(raw_value, str):
        return None

    payload = raw_value.strip()
    if payload.startswith("data:"):
        try:
            payload = payload.split(",", 1)[1]
        except IndexError:
            return None

    try:
        return base64.b64decode(payload, validate=True)
    except (base64.binascii.Error, ValueError):
        return None


class StorageUploader:
    def __init__(self, connection_string: str) -> None:
        if not connection_string:
            raise ValueError("AzureWebJobsStorage connection string is not configured.")
        self._service_client = BlobServiceClient.from_connection_string(connection_string)

    def _ensure_container(self, container_name: str):
        container_client = self._service_client.get_container_client(container_name)
        try:
            container_client.create_container()
        except ResourceExistsError:
            pass
        return container_client

    def upload(
        self,
        container_name: str,
        blob_name: str,
        content: bytes,
        content_type: Optional[str],
    ) -> str:
        container_client = self._ensure_container(container_name)
        blob_client = container_client.get_blob_client(blob_name)
        settings = ContentSettings(content_type=content_type or "application/octet-stream")
        blob_client.upload_blob(content, overwrite=True, content_settings=settings)
        return blob_client.url


class CosmosMoviesRepository:
    def __init__(self) -> None:
        endpoint = os.getenv("COSMOS_DB_URL")
        key = os.getenv("COSMOS_DB_KEY")
        database_name = os.getenv("COSMOS_DB_DATABASE", "flixdb")
        container_name = os.getenv("COSMOS_DB_CONTAINER", "movies")

        if not endpoint or not key:
            raise ValueError("Cosmos DB credentials are not configured.")

        self._client = CosmosClient(endpoint, credential=key)
        self._database = self._client.create_database_if_not_exists(id=database_name)
        self._container = self._database.create_container_if_not_exists(
            id=container_name,
            partition_key=PartitionKey(path="/tipo"),
        )

    def upsert(self, item: Dict[str, Any]) -> Dict[str, Any]:
        return self._container.upsert_item(item)

    def list_movies(self, tipo: Optional[str] = None) -> list:
        if tipo:
            query = "SELECT * FROM c WHERE c.tipo = @tipo"
            parameters = [{"name": "@tipo", "value": tipo}]
        else:
            query = "SELECT * FROM c"
            parameters = []

        return list(
            self._container.query_items(
                query=query,
                parameters=parameters,
                enable_cross_partition_query=True,
            )
        )

    def get_by_id(self, movie_id: str) -> Optional[Dict[str, Any]]:
        items = list(
            self._container.query_items(
                query="SELECT * FROM c WHERE c.id = @id",
                parameters=[{"name": "@id", "value": movie_id}],
                enable_cross_partition_query=True,
            )
        )
        if not items:
            return None
        return items[0]


_storage_uploader: Optional[StorageUploader] = None
_movies_repository: Optional[CosmosMoviesRepository] = None


def _get_storage_uploader() -> StorageUploader:
    global _storage_uploader
    if _storage_uploader is None:
        connection_string = os.getenv("AzureWebJobsStorage")
        _storage_uploader = StorageUploader(connection_string)
    return _storage_uploader


def _get_movies_repository() -> CosmosMoviesRepository:
    global _movies_repository
    if _movies_repository is None:
        _movies_repository = CosmosMoviesRepository()
    return _movies_repository


def _normalized_movie_payload(raw_payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    normalized = {key.lower(): value for key, value in raw_payload.items()}

    titulo = normalized.get("titulo")
    video = normalized.get("video")
    thumb = normalized.get("thumb")
    tipo = normalized.get("tipo")

    if not all([titulo, video, thumb, tipo]):
        return None

    detalhes = normalized.get("detalhes") or normalized.get("descricao") or ""
    movie_id = normalized.get("id") or str(uuid.uuid4())

    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    created_at = raw_payload.get("createdAt") or normalized.get("createdat") or now_iso

    movie = {
        "id": movie_id,
        "titulo": titulo,
        "video": video,
        "thumb": thumb,
        "detalhes": detalhes,
        "tipo": tipo,
        "createdAt": created_at,
        "updatedAt": now_iso,
    }

    # Preserve any extra fields without clashing with canonical keys
    canonical_keys = {key.lower() for key in movie.keys()}
    for original_key, value in raw_payload.items():
        if original_key.lower() not in canonical_keys:
            movie[original_key] = value

    return movie


@app.route(
    route="fnPostDataStorage/video",
    methods=[func.HttpMethod.POST],
    auth_level=func.AuthLevel.ANONYMOUS,
)
def fn_post_data_storage_video(req: func.HttpRequest) -> func.HttpResponse:
    payload = _load_json_body(req)
    if payload is None:
        return _error_response("O corpo da requisição deve ser um JSON válido.", status_code=400)

    file_name = _get_value_case_insensitive(payload, "fileName") or _get_value_case_insensitive(
        payload, "filename"
    )
    raw_content = _get_value_case_insensitive(payload, "content") or _get_value_case_insensitive(
        payload, "video"
    )
    content_type = _get_value_case_insensitive(payload, "contentType") or _get_value_case_insensitive(
        payload, "mimeType"
    )

    if not file_name or not raw_content:
        return _error_response(
            "Informe os campos 'fileName' e 'content' (base64) para enviar o vídeo.",
            status_code=400,
        )

    file_bytes = _decode_file_content(raw_content)
    if file_bytes is None:
        return _error_response("O campo 'content' deve ser uma string em base64.", status_code=400)

    try:
        uploader = _get_storage_uploader()
        blob_url = uploader.upload(
            container_name=BLOB_VIDEO_CONTAINER,
            blob_name=file_name,
            content=file_bytes,
            content_type=content_type,
        )
    except ValueError as exc:
        logging.error("Erro de configuração de Storage: %s", exc)
        return _error_response(str(exc), status_code=500)
    except Exception as exc:  # pragma: no cover - best effort logging
        logging.exception("Falha ao enviar vídeo para o Blob Storage.")
        return _error_response(f"Não foi possível armazenar o vídeo: {exc}", status_code=500)

    return _json_response({"fileName": file_name, "url": blob_url}, status_code=201)


@app.route(
    route="fnPostDataStorage/thumb",
    methods=[func.HttpMethod.POST],
    auth_level=func.AuthLevel.ANONYMOUS,
)
def fn_post_data_storage_thumb(req: func.HttpRequest) -> func.HttpResponse:
    payload = _load_json_body(req)
    if payload is None:
        return _error_response("O corpo da requisição deve ser um JSON válido.", status_code=400)

    file_name = _get_value_case_insensitive(payload, "fileName") or _get_value_case_insensitive(
        payload, "filename"
    )
    raw_content = _get_value_case_insensitive(payload, "content") or _get_value_case_insensitive(
        payload, "thumb"
    )
    content_type = _get_value_case_insensitive(payload, "contentType") or _get_value_case_insensitive(
        payload, "mimeType"
    )

    if not file_name or not raw_content:
        return _error_response(
            "Informe os campos 'fileName' e 'content' (base64) para enviar a thumbnail.",
            status_code=400,
        )

    file_bytes = _decode_file_content(raw_content)
    if file_bytes is None:
        return _error_response("O campo 'content' deve ser uma string em base64.", status_code=400)

    try:
        uploader = _get_storage_uploader()
        blob_url = uploader.upload(
            container_name=BLOB_THUMB_CONTAINER,
            blob_name=file_name,
            content=file_bytes,
            content_type=content_type or "image/png",
        )
    except ValueError as exc:
        logging.error("Erro de configuração de Storage: %s", exc)
        return _error_response(str(exc), status_code=500)
    except Exception as exc:  # pragma: no cover - best effort logging
        logging.exception("Falha ao enviar thumbnail para o Blob Storage.")
        return _error_response(f"Não foi possível armazenar a thumbnail: {exc}", status_code=500)

    return _json_response({"fileName": file_name, "url": blob_url}, status_code=201)


@app.route(
    route="fnPostDatabase",
    methods=[func.HttpMethod.POST],
    auth_level=func.AuthLevel.ANONYMOUS,
)
def fn_post_database(req: func.HttpRequest) -> func.HttpResponse:
    payload = _load_json_body(req)
    if payload is None:
        return _error_response("O corpo da requisição deve ser um JSON válido.", status_code=400)

    movie = _normalized_movie_payload(payload)
    if movie is None:
        return _error_response(
            "Os campos 'titulo', 'video', 'thumb' e 'tipo' são obrigatórios.",
            status_code=400,
        )

    try:
        repository = _get_movies_repository()
        stored_movie = repository.upsert(movie)
    except ValueError as exc:
        logging.error("Erro de configuração do Cosmos DB: %s", exc)
        return _error_response(str(exc), status_code=500)
    except CosmosHttpResponseError as exc:
        logging.exception("Erro ao gravar dados no Cosmos DB.")
        return _error_response(f"Não foi possível salvar os dados: {exc}", status_code=500)

    return _json_response(stored_movie, status_code=201)


@app.route(
    route="fnGetAllMovies",
    methods=[func.HttpMethod.GET],
    auth_level=func.AuthLevel.ANONYMOUS,
)
def fn_get_all_movies(req: func.HttpRequest) -> func.HttpResponse:
    tipo = req.params.get("tipo")

    try:
        repository = _get_movies_repository()
        movies = repository.list_movies(tipo=tipo)
    except ValueError as exc:
        logging.error("Erro de configuração do Cosmos DB: %s", exc)
        return _error_response(str(exc), status_code=500)
    except CosmosHttpResponseError as exc:
        logging.exception("Erro ao consultar Cosmos DB.")
        return _error_response(f"Não foi possível recuperar os dados: {exc}", status_code=500)

    return _json_response(movies)


@app.route(
    route="fnGetMovieDetail/{movie_id}",
    methods=[func.HttpMethod.GET],
    auth_level=func.AuthLevel.ANONYMOUS,
)
def fn_get_movie_detail(req: func.HttpRequest) -> func.HttpResponse:
    movie_id = req.route_params.get("movie_id")
    if not movie_id:
        return _error_response("Informe o identificador do filme na URL.", status_code=400)

    try:
        repository = _get_movies_repository()
        movie = repository.get_by_id(movie_id)
    except ValueError as exc:
        logging.error("Erro de configuração do Cosmos DB: %s", exc)
        return _error_response(str(exc), status_code=500)
    except CosmosHttpResponseError as exc:
        logging.exception("Erro ao consultar Cosmos DB.")
        return _error_response(f"Não foi possível recuperar os dados: {exc}", status_code=500)

    if movie is None:
        return _error_response("Filme não encontrado.", status_code=404)

    return _json_response(movie)
