from typing import List, Optional
from fastapi import APIRouter, HTTPException, Query, Request, status

from app.schemas.node import (
    BlockSchema,
    BroadcastRequest,
    ConsensusCommitRequest,
    ConsensusProposeRequest,
    CreateBlockRequest,
    FetchBlockRequest,
    NodeEventSchema,
    NodeInfoResponse,
    PeerDeliveryResult,
    PeerRegisterRequest,
    SyncRequest,
)
from app.services.node_service import NodeService, NodeServiceError

router = APIRouter()


def _service(request: Request) -> NodeService:
    return request.app.state.node_service


def _raise_http(exc: NodeServiceError) -> None:
    detail = {"error_code": exc.error_code, "message": exc.message}
    if exc.details is not None:
        detail["details"] = exc.details
    raise HTTPException(status_code=exc.status_code, detail=detail)


# --- Информация о ноде, события/ошибки и валидация ---

@router.get("/node/info", response_model=NodeInfoResponse, tags=["Node"])
async def get_node_info(request: Request):
    return _service(request).get_info()


@router.get("/node/events", response_model=List[NodeEventSchema], tags=["Node"])
async def get_node_events(
    request: Request,
    limit: int = Query(default=50, ge=1, le=120),
    level: Optional[str] = Query(default=None),
):
    return _service(request).get_events(limit=limit, level=level)


@router.delete("/node/events", tags=["Node"])
async def clear_node_events(request: Request):
    _service(request).clear_events()
    return {"status": "cleared"}


@router.get("/chain/validate", tags=["Chain"])
async def validate_chain(request: Request):
    ok, msg, length = _service(request).validate_chain()
    return {"is_valid": ok, "message": msg, "chain_length": length}


# --- Согласование блоков (Лидер + Кворум) ---

@router.get("/consensus/state", tags=["Consensus"])
async def get_consensus_state(request: Request):
    return _service(request).get_consensus_state()


@router.post("/consensus/propose", tags=["Consensus"])
async def propose_block(body: ConsensusProposeRequest, request: Request):
    try:
        return _service(request).handle_proposal(
            proposal_id=body.proposal_id,
            proposer_id=body.proposer_id,
            proposer_url=body.proposer_url,
            block_data=body.block.model_dump(),
        )
    except NodeServiceError as exc:
        _raise_http(exc)


@router.post("/consensus/commit", tags=["Consensus"])
async def commit_block(body: ConsensusCommitRequest, request: Request):
    try:
        return _service(request).handle_commit(
            proposal_id=body.proposal_id,
            proposer_id=body.proposer_id,
            proposer_url=body.proposer_url,
            block_data=body.block.model_dump(),
            approvals=body.approvals,
        )
    except NodeServiceError as exc:
        _raise_http(exc)


# --- Работа с пирами и статусом синхронизации ---

@router.get("/peers", tags=["Peers"])
async def list_peers(request: Request):
    svc = _service(request)
    return {"node_id": svc.settings.node_id, "peers": list(svc.peers)}


@router.get("/peers/status", tags=["Peers"])
async def get_peers_status(request: Request):
    return await _service(request).get_peers_status()


@router.post("/peers/register", status_code=status.HTTP_201_CREATED, tags=["Peers"])
async def register_peer(body: PeerRegisterRequest, request: Request):
    try:
        return await _service(request).register_peer(
            peer_url=body.url,
            verify_connection=body.verify_connection,
            bidirectional=body.bidirectional,
        )
    except NodeServiceError as exc:
        _raise_http(exc)


@router.delete("/peers", tags=["Peers"])
async def delete_peer(request: Request, peer_url: str = Query(...)):
    peers = _service(request).remove_peer(peer_url)
    return {"status": "removed", "peers": peers}


@router.get("/peers/inspect", tags=["Peers"])
async def inspect_peer(request: Request, peer_url: str = Query(...)):
    try:
        return await _service(request).inspect_peer(peer_url)
    except NodeServiceError as exc:
        _raise_http(exc)


# --- Синхронизация сети ---

@router.post("/sync", tags=["Sync"])
async def sync_network(request: Request, body: Optional[SyncRequest] = None):
    peer_url = body.peer_url if body else None
    return await _service(request).sync_with_network(target_peer=peer_url)


# --- Блоки ---

@router.get("/blocks", response_model=List[BlockSchema], tags=["Blocks"])
async def list_blocks(request: Request, from_index: int = Query(default=0, ge=0)):
    return _service(request).get_all_blocks(from_index=from_index)


@router.get("/blocks/latest", response_model=BlockSchema, tags=["Blocks"])
async def get_latest_block(request: Request):
    try:
        return _service(request).get_latest_block()
    except NodeServiceError as exc:
        _raise_http(exc)


@router.get("/blocks/{index}", response_model=BlockSchema, tags=["Blocks"])
async def get_block_by_index(index: int, request: Request):
    try:
        return _service(request).get_block(index)
    except NodeServiceError as exc:
        _raise_http(exc)


@router.post("/blocks", status_code=status.HTTP_201_CREATED, tags=["Blocks"])
async def create_block(body: CreateBlockRequest, request: Request):
    try:
        return await _service(request).submit_transactions(
            [tx.model_dump() for tx in body.transactions],
            broadcast=body.broadcast,
        )
    except NodeServiceError as exc:
        _raise_http(exc)


@router.post("/blocks/receive", status_code=status.HTTP_201_CREATED, tags=["Blocks"])
async def receive_block(body: BlockSchema, request: Request):
    try:
        return _service(request).receive_external_block(body.model_dump())
    except NodeServiceError as exc:
        _raise_http(exc)


@router.post(
    "/blocks/{index}/broadcast",
    response_model=List[PeerDeliveryResult],
    tags=["Blocks"],
)
async def broadcast_block(index: int, body: BroadcastRequest, request: Request):
    try:
        return await _service(request).broadcast_block(index, target_peer=body.peer_url)
    except NodeServiceError as exc:
        _raise_http(exc)


@router.post("/blocks/fetch", status_code=status.HTTP_201_CREATED, tags=["Blocks"])
async def fetch_block(body: FetchBlockRequest, request: Request):
    try:
        return await _service(request).fetch_block_from_peer(
            peer_url=body.peer_url,
            block_index=body.block_index,
        )
    except NodeServiceError as exc:
        _raise_http(exc)