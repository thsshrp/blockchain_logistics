import asyncio
from collections import deque
from datetime import datetime, timezone
import json
import os
import threading
from typing import Any, Deque, Dict, List, Optional, Tuple
import httpx

from app.blockchain.block import Block
from app.blockchain.chain import Blockchain
from app.blockchain.transaction import Transaction
from app.core.config import NodeSettings, normalize_url


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class NodeServiceError(Exception):
    def __init__(
        self,
        status_code: int,
        error_code: str,
        message: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        self.details = details


class NodeService:
    def __init__(
        self,
        settings: NodeSettings,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        self.settings = settings
        self._lock = threading.RLock()
        self._proposal_lock = asyncio.Lock()
        self._http_transport = http_transport
        self._sync_task: Optional[asyncio.Task] = None
        self._events: Deque[dict] = deque(maxlen=120)
        self.last_sync_at: Optional[str] = None
        self.last_sync_status: str = "idle"

        self.blockchain = Blockchain.load_from_file(settings.storage_path)
        if len(self.blockchain) == 0:
            self.blockchain.create_genesis_block()

        self.peers: List[str] = self._load_peers()
        self._save_peers()

        self.consensus_state: dict = self._load_consensus_state()
        if self.settings.consensus_enabled:
            self._recover_consensus_state()
            self._save_consensus_state()

        self.record_event(
            "info",
            "NODE_STARTED",
            (
                f"Нода {self.settings.node_id} запущена "
                f"(роль: {self.settings.role}, согласование: {'вкл' if self.settings.consensus_enabled else 'выкл'}, "
                f"кворум: {self.settings.quorum_size}, высота: {len(self.blockchain)})."
            ),
        )

    def _client(self, timeout: Optional[float] = None) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=timeout if timeout is not None else self.settings.consensus_timeout,
            transport=self._http_transport,
        )

    # --- Журнал событий и ошибок ---

    def record_event(
        self,
        level: str,
        event_type: str,
        message: str,
        error_code: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> dict:
        entry = {
            "timestamp": _utc_now(),
            "level": level,
            "event_type": event_type,
            "message": message,
            "error_code": error_code,
            "details": details,
        }
        with self._lock:
            self._events.appendleft(entry)
        return entry

    def get_events(self, limit: int = 50, level: Optional[str] = None) -> List[dict]:
        with self._lock:
            items = list(self._events)
        if level:
            items = [e for e in items if e["level"] == level]
        return items[:limit]

    def clear_events(self) -> None:
        with self._lock:
            self._events.clear()

    # --- Персистентное хранилище пиров ---

    def _load_peers(self) -> List[str]:
        loaded: List[str] = []
        if self.settings.peers_path and os.path.exists(self.settings.peers_path):
            try:
                with open(self.settings.peers_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                raw_list = data.get("peers", []) if isinstance(data, dict) else data
                if isinstance(raw_list, list):
                    loaded.extend(raw_list)
            except (json.JSONDecodeError, OSError) as exc:
                self.record_event(
                    "warning",
                    "PEERS_LOAD_ERROR",
                    f"Не удалось прочитать файл пиров {self.settings.peers_path}: {exc}",
                )

        merged: List[str] = []
        candidates = [*loaded, *self.settings.initial_peers]
        if self.settings.leader_url:
            candidates.append(self.settings.leader_url)
        for url in candidates:
            norm = normalize_url(str(url))
            if norm and norm != self.settings.address and norm not in merged:
                merged.append(norm)
        return merged

    def _save_peers(self) -> None:
        if not self.settings.peers_path:
            return
        parent = os.path.dirname(os.path.abspath(self.settings.peers_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        tmp_path = f"{self.settings.peers_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"node_id": self.settings.node_id, "peers": self.peers}, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, self.settings.peers_path)

    # --- Персистентное хранилище состояния согласования ---

    def _default_consensus_state(self) -> dict:
        return {
            "node_id": self.settings.node_id,
            "role": self.settings.role,
            "leader_url": self.settings.leader_url,
            "voted_blocks": {},
            "active_proposal": None,
            "history": [],
        }

    def _load_consensus_state(self) -> dict:
        state = self._default_consensus_state()
        path = self.settings.consensus_path
        if path and os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    state["voted_blocks"] = loaded.get("voted_blocks", {})
                    state["active_proposal"] = loaded.get("active_proposal")
                    state["history"] = loaded.get("history", [])[-30:]
            except (json.JSONDecodeError, OSError) as exc:
                self.record_event(
                    "warning",
                    "CONSENSUS_LOAD_ERROR",
                    f"Не удалось прочитать файл состояния согласования {path}: {exc}",
                )
        return state

    def _save_consensus_state(self) -> None:
        path = self.settings.consensus_path
        if not path:
            return
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.consensus_state["node_id"] = self.settings.node_id
        self.consensus_state["role"] = self.settings.role
        self.consensus_state["leader_url"] = self.settings.leader_url
        self.consensus_state["history"] = self.consensus_state.get("history", [])[-30:]
        tmp_path = f"{path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self.consensus_state, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)

    def _recover_consensus_state(self) -> None:
        """Восстанавливает незавершённые операции согласования после перезапуска ноды."""
        with self._lock:
            voted = self.consensus_state.setdefault("voted_blocks", {})

            # Синхронизируем статусы уже зафиксированных блоков с локальной цепочкой
            for idx_str, record in list(voted.items()):
                idx = int(idx_str)
                if idx < len(self.blockchain) and self.blockchain.get_block(idx).hash == record.get("block_hash"):
                    record["status"] = "committed"

            active = self.consensus_state.get("active_proposal")
            if self.settings.role == "leader" and active:
                phase = active.get("phase")
                approvals = active.get("approvals", [])
                block_data = active.get("block")

                if phase == "committing" and len(approvals) >= self.settings.quorum_size and block_data:
                    block = Block.from_dict(block_data)
                    already_in_chain = (
                        block.index < len(self.blockchain)
                        and self.blockchain.get_block(block.index).hash == block.hash
                    )
                    if not already_in_chain:
                        ok, msg, _ = self.blockchain.receive_block(block)
                        if ok:
                            self.record_event(
                                "warning",
                                "CONSENSUS_RECOVERED_COMMIT",
                                f"После перезапуска завершён commit Блока #{block.index} (кворум был достигнут до сбоя).",
                            )
                        else:
                            self.record_event(
                                "error",
                                "CONSENSUS_RECOVERY_ERROR",
                                f"Не удалось завершить commit Блока #{block.index} после перезапуска: {msg}",
                            )
                    voted[str(block.index)] = {
                        "block_hash": block.hash,
                        "proposal_id": active.get("proposal_id"),
                        "proposer_url": self.settings.address,
                        "status": "committed",
                        "block": block.to_dict(),
                        "updated_at": _utc_now(),
                    }
                    active["phase"] = "committed"
                    active["updated_at"] = _utc_now()
                    self.consensus_state.setdefault("history", []).append(active)
                    self.consensus_state["active_proposal"] = None
                else:
                    # Лидер перезапустился до достижения кворума — отменяем незавершённый раунд
                    active["phase"] = "aborted"
                    active["abort_reason"] = "Лидер был перезапущен до достижения кворума."
                    active["updated_at"] = _utc_now()
                    self.consensus_state.setdefault("history", []).append(active)
                    self.consensus_state["active_proposal"] = None
                    self.record_event(
                        "warning",
                        "CONSENSUS_RECOVERED_ABORT",
                        f"Незавершённое предложение {active.get('proposal_id')} отменено после перезапуска лидера.",
                    )

            pending_prepared = [k for k, v in voted.items() if v.get("status") == "prepared"]
            if pending_prepared:
                self.record_event(
                    "info",
                    "CONSENSUS_PREPARED_RESTORED",
                    f"Восстановлены сохранённые незавершённые голоса (prepared) для позиций: {', '.join(pending_prepared)}.",
                )

    def get_consensus_state(self) -> dict:
        with self._lock:
            voted = self.consensus_state.get("voted_blocks", {})
            prepared = {k: v for k, v in voted.items() if v.get("status") == "prepared"}
            return {
                "node_id": self.settings.node_id,
                "role": self.settings.role,
                "leader_url": self.settings.leader_url,
                "consensus_enabled": self.settings.consensus_enabled,
                "quorum_size": self.settings.quorum_size,
                "consensus_path": self.settings.consensus_path,
                "active_proposal": self.consensus_state.get("active_proposal"),
                "prepared_blocks": prepared,
                "voted_blocks": voted,
                "history": list(reversed(self.consensus_state.get("history", []))),
            }

    # --- Фоновая синхронизация (lifespan) ---

    def start_background_sync(self) -> None:
        if self._sync_task and not self._sync_task.done():
            return
        if self.settings.auto_sync_on_startup or self.settings.sync_interval > 0:
            self._sync_task = asyncio.create_task(self._background_sync_loop())

    async def stop_background_sync(self) -> None:
        if self._sync_task and not self._sync_task.done():
            self._sync_task.cancel()
            try:
                await self._sync_task
            except asyncio.CancelledError:
                pass
        self._sync_task = None

    async def _background_sync_loop(self) -> None:
        try:
            if self.settings.auto_sync_on_startup and self.peers:
                await asyncio.sleep(0.3)
                await self.sync_with_network()

            while self.settings.sync_interval > 0:
                await asyncio.sleep(self.settings.sync_interval)
                if self.peers:
                    await self.sync_with_network()
        except asyncio.CancelledError:
            raise

    # --- Состояние локальной ноды ---

    def get_info(self) -> dict:
        with self._lock:
            is_valid, msg = self.blockchain.validate_chain()
            last = self.blockchain.get_last_block()
            genesis = self.blockchain.get_block(0)
            error_count = sum(1 for e in self._events if e["level"] == "error")
            voted = self.consensus_state.get("voted_blocks", {})
            pending_count = sum(1 for v in voted.values() if v.get("status") == "prepared")
            if self.consensus_state.get("active_proposal"):
                pending_count += 1
            return {
                "node_id": self.settings.node_id,
                "address": self.settings.address,
                "role": self.settings.role,
                "leader_url": self.settings.leader_url,
                "consensus_enabled": self.settings.consensus_enabled,
                "quorum_size": self.settings.quorum_size,
                "storage_path": self.settings.storage_path,
                "peers_path": self.settings.peers_path or "",
                "consensus_path": self.settings.consensus_path or "",
                "chain_length": len(self.blockchain),
                "last_block_index": last.index if last else -1,
                "last_block_hash": last.hash if last else "",
                "genesis_hash": genesis.hash,
                "is_valid": is_valid,
                "validation_message": msg,
                "peers": list(self.peers),
                "sync_interval": self.settings.sync_interval,
                "last_sync_at": self.last_sync_at,
                "last_sync_status": self.last_sync_status,
                "pending_proposals_count": pending_count,
                "error_count": error_count,
            }

    def get_all_blocks(self, from_index: int = 0) -> List[dict]:
        with self._lock:
            return [b.to_dict() for b in self.blockchain.get_blocks_from(from_index)]

    def get_block(self, index: int) -> dict:
        with self._lock:
            if index < 0 or index >= len(self.blockchain):
                raise NodeServiceError(404, "BLOCK_NOT_FOUND", f"Блок с индексом {index} не найден.")
            return self.blockchain.get_block(index).to_dict()

    def get_latest_block(self) -> dict:
        with self._lock:
            last = self.blockchain.get_last_block()
            if not last:
                raise NodeServiceError(404, "CHAIN_EMPTY", "Цепочка пуста.")
            return last.to_dict()

    def validate_chain(self) -> Tuple[bool, str, int]:
        with self._lock:
            ok, msg = self.blockchain.validate_chain()
            if not ok:
                self.record_event("error", "CHAIN_VALIDATION_FAILED", msg, error_code="INVALID_CHAIN")
            return ok, msg, len(self.blockchain)

    # --- Создание блоков: точка входа (согласование или legacy) ---

    def _build_transactions(self, tx_inputs: List[dict]) -> List[Transaction]:
        transactions: List[Transaction] = []
        try:
            for item in tx_inputs:
                transactions.append(
                    Transaction(
                        event_type=item["event_type"],
                        shipment_number=item["shipment_number"],
                        from_user_id=item.get("from_user_id"),
                        to_user_id=item.get("to_user_id"),
                        document_hash=item.get("document_hash"),
                    )
                )
        except (KeyError, TypeError, ValueError) as exc:
            self.record_event("error", "BLOCK_CREATE_ERROR", str(exc), error_code="INVALID_TRANSACTION")
            raise NodeServiceError(400, "INVALID_TRANSACTION", str(exc)) from exc
        return transactions

    def create_local_block(self, tx_inputs: List[dict]) -> dict:
        with self._lock:
            transactions = self._build_transactions(tx_inputs)
            block = self.blockchain.add_block(transactions)
            self.record_event(
                "info",
                "BLOCK_CREATED",
                f"Создан локальный Блок #{block.index} (транзакций: {len(block.transactions)}).",
            )
            return block.to_dict()

    async def submit_transactions(self, tx_inputs: List[dict], broadcast: bool = True) -> dict:
        if not self.settings.consensus_enabled:
            block = self.create_local_block(tx_inputs)
            delivery = await self.broadcast_block(block["index"]) if broadcast else []
            return {"block": block, "broadcast_results": delivery}

        if self.settings.role == "follower":
            return await self._forward_transactions_to_leader(tx_inputs)

        return await self._propose_and_commit_block(tx_inputs)

    async def _forward_transactions_to_leader(self, tx_inputs: List[dict]) -> dict:
        leader = self.settings.leader_url
        if not leader:
            msg = "Адрес лидера не задан. Создание блоков невозможно."
            self.record_event("error", "LEADER_NOT_CONFIGURED", msg, error_code="LEADER_NOT_CONFIGURED")
            raise NodeServiceError(503, "LEADER_NOT_CONFIGURED", msg)

        # Проверяем корректность транзакций до пересылки
        self._build_transactions(tx_inputs)

        self.record_event(
            "info",
            "FORWARD_TO_LEADER",
            f"Пересылка {len(tx_inputs)} записи(ей) лидеру {leader}.",
        )

        try:
            async with self._client(timeout=self.settings.consensus_timeout * 2.5) as client:
                resp = await client.post(
                    f"{leader}/api/v1/blocks",
                    json={"transactions": tx_inputs, "broadcast": True},
                )
        except httpx.TimeoutException as exc:
            msg = f"Тайм-аут при обращении к лидеру {leader}. Создание новых подтверждённых блоков приостановлено."
            self.record_event("error", "LEADER_TIMEOUT", msg, error_code="LEADER_UNAVAILABLE")
            raise NodeServiceError(503, "LEADER_UNAVAILABLE", msg) from exc
        except httpx.HTTPError as exc:
            msg = f"Лидер {leader} недоступен ({exc}). Создание новых подтверждённых блоков приостановлено."
            self.record_event("error", "LEADER_UNAVAILABLE", msg, error_code="LEADER_UNAVAILABLE")
            raise NodeServiceError(503, "LEADER_UNAVAILABLE", msg) from exc

        payload = resp.json() if resp.content else {}
        if resp.status_code not in (200, 201):
            detail = payload.get("detail", payload)
            err_code = detail.get("error_code", "LEADER_REJECTED") if isinstance(detail, dict) else "LEADER_REJECTED"
            err_msg = detail.get("message", str(detail)) if isinstance(detail, dict) else str(detail)
            err_details = detail.get("details") if isinstance(detail, dict) else None
            self.record_event("error", "LEADER_REQUEST_FAILED", err_msg, error_code=err_code)
            raise NodeServiceError(resp.status_code, err_code, err_msg, details=err_details)

        payload["forwarded_by"] = self.settings.address
        payload["forwarded_to"] = leader
        return payload

    async def _propose_and_commit_block(self, tx_inputs: List[dict]) -> dict:
        """Двухфазное согласование на лидере: PROPOSE -> кворум -> COMMIT."""
        async with self._proposal_lock:
            # 1. Формируем кандидата БЕЗ записи в подтверждённую цепочку
            with self._lock:
                transactions = self._build_transactions(tx_inputs)
                last = self.blockchain.get_last_block()
                candidate = Block(
                    index=len(self.blockchain),
                    transactions=transactions,
                    prev_hash=last.hash,
                )
                proposal_id = f"prop-{candidate.index}-{candidate.hash[:8]}"
                now = _utc_now()
                proposal_record = {
                    "proposal_id": proposal_id,
                    "index": candidate.index,
                    "block_hash": candidate.hash,
                    "block": candidate.to_dict(),
                    "phase": "proposing",
                    "quorum_required": self.settings.quorum_size,
                    "approvals": [self.settings.address],
                    "rejections": [],
                    "unreachable": [],
                    "started_at": now,
                    "updated_at": now,
                }
                self.consensus_state["active_proposal"] = proposal_record
                self._save_consensus_state()
                targets = list(self.peers)

            self.record_event(
                "info",
                "PROPOSAL_STARTED",
                f"Лидер предложил Блок #{candidate.index} ({proposal_id}). Опрос {len(targets)} участника(ов)...",
            )

            # 2. Фаза PROPOSE: отправляем кандидата всем участникам
            propose_body = {
                "proposal_id": proposal_id,
                "proposer_id": self.settings.node_id,
                "proposer_url": self.settings.address,
                "block": candidate.to_dict(),
            }

            async def ask_vote(peer: str) -> dict:
                try:
                    async with self._client() as client:
                        resp = await client.post(f"{peer}/api/v1/consensus/propose", json=propose_body)
                    payload = resp.json() if resp.content else {}
                    if resp.status_code in (200, 201) and payload.get("vote") == "approve":
                        return {
                            "peer_url": peer,
                            "vote": "approve",
                            "message": payload.get("message", "Подтверждён."),
                            "error_code": None,
                        }
                    detail = payload.get("detail", payload)
                    err_code = detail.get("error_code", "PROPOSAL_REJECTED") if isinstance(detail, dict) else "PROPOSAL_REJECTED"
                    err_msg = detail.get("message", str(detail)) if isinstance(detail, dict) else str(detail)
                    return {
                        "peer_url": peer,
                        "vote": "reject",
                        "message": err_msg,
                        "error_code": err_code,
                    }
                except httpx.TimeoutException:
                    return {
                        "peer_url": peer,
                        "vote": "unreachable",
                        "message": f"Тайм-аут ответа от {peer} ({self.settings.consensus_timeout}с).",
                        "error_code": "PEER_TIMEOUT",
                    }
                except httpx.HTTPError as exc:
                    return {
                        "peer_url": peer,
                        "vote": "unreachable",
                        "message": f"Узел {peer} недоступен: {exc}",
                        "error_code": "PEER_UNREACHABLE",
                    }

            vote_results = list(await asyncio.gather(*(ask_vote(p) for p in targets)))

            approvals = [self.settings.address]
            rejections: List[dict] = []
            unreachable: List[dict] = []
            for vr in vote_results:
                if vr["vote"] == "approve":
                    approvals.append(vr["peer_url"])
                elif vr["vote"] == "reject":
                    rejections.append(vr)
                else:
                    unreachable.append(vr)

            # 3. Проверка кворума
            if len(approvals) < self.settings.quorum_size:
                with self._lock:
                    proposal_record["phase"] = "aborted"
                    proposal_record["approvals"] = approvals
                    proposal_record["rejections"] = rejections
                    proposal_record["unreachable"] = unreachable
                    proposal_record["updated_at"] = _utc_now()
                    self.consensus_state.setdefault("history", []).append(proposal_record)
                    self.consensus_state["active_proposal"] = None
                    self._save_consensus_state()

                reason_parts = [f"подтверждений {len(approvals)} из {self.settings.quorum_size}"]
                if rejections:
                    reason_parts.append(f"отклонений: {len(rejections)}")
                if unreachable:
                    reason_parts.append(f"недоступно: {len(unreachable)}")
                msg = (
                    f"Кворум не достигнут для Блока #{candidate.index} ({', '.join(reason_parts)}). "
                    f"Блок НЕ добавлен в подтверждённую цепочку."
                )
                details = {
                    "proposal_id": proposal_id,
                    "approvals": approvals,
                    "rejections": rejections,
                    "unreachable": unreachable,
                }
                self.record_event("error", "CONSENSUS_QUORUM_FAILED", msg, error_code="QUORUM_NOT_REACHED", details=details)
                status_code = 409 if rejections and not unreachable else 503
                raise NodeServiceError(status_code, "QUORUM_NOT_REACHED", msg, details=details)

            # 4. Чекпоинт "committing" и локальная фиксация на лидере
            with self._lock:
                proposal_record["phase"] = "committing"
                proposal_record["approvals"] = approvals
                proposal_record["rejections"] = rejections
                proposal_record["unreachable"] = unreachable
                proposal_record["updated_at"] = _utc_now()
                self._save_consensus_state()

                ok, msg, err_code = self.blockchain.receive_block(candidate)
                if not ok:
                    proposal_record["phase"] = "aborted"
                    self.consensus_state.setdefault("history", []).append(proposal_record)
                    self.consensus_state["active_proposal"] = None
                    self._save_consensus_state()
                    raise NodeServiceError(409, err_code or "COMMIT_FAILED", msg)

                self.consensus_state.setdefault("voted_blocks", {})[str(candidate.index)] = {
                    "block_hash": candidate.hash,
                    "proposal_id": proposal_id,
                    "proposer_url": self.settings.address,
                    "status": "committed",
                    "block": candidate.to_dict(),
                    "updated_at": _utc_now(),
                }
                proposal_record["phase"] = "committed"
                proposal_record["updated_at"] = _utc_now()
                self.consensus_state.setdefault("history", []).append(proposal_record)
                self.consensus_state["active_proposal"] = None
                self._save_consensus_state()

            self.record_event(
                "info",
                "BLOCK_COMMITTED",
                f"Кворум достигнут ({len(approvals)}/{1 + len(targets)}). Блок #{candidate.index} зафиксирован лидером.",
            )

            # 5. Фаза COMMIT: уведомляем всех участников
            commit_body = {
                "proposal_id": proposal_id,
                "proposer_id": self.settings.node_id,
                "proposer_url": self.settings.address,
                "block": candidate.to_dict(),
                "approvals": approvals,
            }

            async def send_commit(peer: str) -> dict:
                try:
                    async with self._client() as client:
                        resp = await client.post(f"{peer}/api/v1/consensus/commit", json=commit_body)
                    payload = resp.json() if resp.content else {}
                    if resp.status_code in (200, 201):
                        return {
                            "peer_url": peer,
                            "status": "committed",
                            "http_status": resp.status_code,
                            "message": payload.get("message", "Блок зафиксирован."),
                            "error_code": None,
                        }
                    detail = payload.get("detail", payload)
                    err_code = detail.get("error_code", "COMMIT_REJECTED") if isinstance(detail, dict) else "COMMIT_REJECTED"
                    err_msg = detail.get("message", str(detail)) if isinstance(detail, dict) else str(detail)
                    return {
                        "peer_url": peer,
                        "status": "rejected",
                        "http_status": resp.status_code,
                        "message": err_msg,
                        "error_code": err_code,
                    }
                except httpx.TimeoutException:
                    self.record_event(
                        "warning",
                        "COMMIT_TIMEOUT",
                        f"Тайм-аут доставки COMMIT Блока #{candidate.index} на {peer} (синхронизируется при восстановлении).",
                        error_code="PEER_TIMEOUT",
                    )
                    return {
                        "peer_url": peer,
                        "status": "unreachable",
                        "http_status": None,
                        "message": "Тайм-аут при доставке commit.",
                        "error_code": "PEER_TIMEOUT",
                    }
                except httpx.HTTPError as exc:
                    self.record_event(
                        "warning",
                        "COMMIT_UNREACHABLE",
                        f"Узел {peer} недоступен для COMMIT Блока #{candidate.index} (синхронизируется при восстановлении).",
                        error_code="PEER_UNREACHABLE",
                    )
                    return {
                        "peer_url": peer,
                        "status": "unreachable",
                        "http_status": None,
                        "message": f"Узел недоступен: {exc}",
                        "error_code": "PEER_UNREACHABLE",
                    }

            commit_results = list(await asyncio.gather(*(send_commit(p) for p in targets)))

            return {
                "block": candidate.to_dict(),
                "broadcast_results": commit_results,
                "consensus": {
                    "proposal_id": proposal_id,
                    "status": "committed",
                    "quorum_required": self.settings.quorum_size,
                    "approvals_count": len(approvals),
                    "approvals": approvals,
                    "rejections": rejections,
                    "unreachable": unreachable,
                    "commit_results": commit_results,
                },
            }

    # --- Обработчики PROPOSE и COMMIT на участниках согласования ---

    def handle_proposal(
        self,
        proposal_id: str,
        proposer_id: str,
        proposer_url: str,
        block_data: dict,
    ) -> dict:
        normalized_proposer = normalize_url(proposer_url)
        with self._lock:
            if self.settings.consensus_enabled and self.settings.leader_url:
                if normalized_proposer != self.settings.leader_url:
                    msg = (
                        f"Предложение отклонено: предлагать блоки может только лидер "
                        f"({self.settings.leader_url}), получен запрос от {normalized_proposer}."
                    )
                    self.record_event("error", "PROPOSAL_REJECTED", msg, error_code="UNAUTHORIZED_PROPOSER")
                    raise NodeServiceError(403, "UNAUTHORIZED_PROPOSER", msg)

            try:
                block = Block.from_dict(block_data)
            except (KeyError, TypeError, ValueError) as exc:
                msg = f"Некорректный формат предложенного блока: {exc}"
                self.record_event("error", "PROPOSAL_REJECTED", msg, error_code="INVALID_BLOCK_FORMAT")
                raise NodeServiceError(400, "INVALID_BLOCK_FORMAT", msg) from exc

            voted = self.consensus_state.setdefault("voted_blocks", {})
            key = str(block.index)
            existing = voted.get(key)

            # Запрет подтверждения двух разных блоков на одну позицию (включая после перезапуска)
            if existing is not None:
                if existing.get("block_hash") != block.hash:
                    msg = (
                        f"Конфликт на позиции #{block.index}: нода уже подтвердила блок "
                        f"{existing.get('block_hash', '')[:12]}... ({existing.get('status')}). "
                        f"Отклонён конфликтующий блок {block.hash[:12]}...."
                    )
                    self.record_event("error", "CONFLICTING_PROPOSAL", msg, error_code="CONFLICTING_BLOCK_FOR_INDEX")
                    raise NodeServiceError(409, "CONFLICTING_BLOCK_FOR_INDEX", msg)
                return {
                    "vote": "approve",
                    "node_id": self.settings.node_id,
                    "node_url": self.settings.address,
                    "proposal_id": proposal_id,
                    "block_index": block.index,
                    "block_hash": block.hash,
                    "status": existing.get("status", "prepared"),
                    "message": f"Блок #{block.index} уже был подтверждён ранее.",
                }

            ok, msg, err_code = self.blockchain.validate_incoming_block(block)
            if not ok:
                self.record_event("error", "PROPOSAL_REJECTED", msg, error_code=err_code)
                status = 409 if err_code in {"DUPLICATE_BLOCK", "INVALID_BLOCK_INDEX", "PREV_HASH_MISMATCH"} else 400
                raise NodeServiceError(status, err_code or "INVALID_BLOCK", msg)

            # Сохраняем голос отдельно от подтверждённой цепочки!
            voted[key] = {
                "block_hash": block.hash,
                "proposal_id": proposal_id,
                "proposer_id": proposer_id,
                "proposer_url": normalized_proposer,
                "status": "prepared",
                "block": block.to_dict(),
                "updated_at": _utc_now(),
            }
            self._save_consensus_state()
            self.record_event(
                "info",
                "PROPOSAL_APPROVED",
                f"Подтверждён кандидат Блок #{block.index} ({proposal_id}). Ожидается commit.",
            )
            return {
                "vote": "approve",
                "node_id": self.settings.node_id,
                "node_url": self.settings.address,
                "proposal_id": proposal_id,
                "block_index": block.index,
                "block_hash": block.hash,
                "status": "prepared",
                "message": f"Блок #{block.index} валиден и подтверждён (prepared).",
            }

    def handle_commit(
        self,
        proposal_id: str,
        proposer_id: str,
        proposer_url: str,
        block_data: dict,
        approvals: List[str],
    ) -> dict:
        normalized_proposer = normalize_url(proposer_url)
        with self._lock:
            if self.settings.consensus_enabled and self.settings.leader_url:
                if normalized_proposer != self.settings.leader_url:
                    msg = f"COMMIT отклонён: источник {normalized_proposer} не является лидером ({self.settings.leader_url})."
                    self.record_event("error", "COMMIT_REJECTED", msg, error_code="UNAUTHORIZED_PROPOSER")
                    raise NodeServiceError(403, "UNAUTHORIZED_PROPOSER", msg)

            unique_approvals = list(dict.fromkeys(normalize_url(a) for a in approvals if a))
            if len(unique_approvals) < self.settings.quorum_size:
                msg = (
                    f"COMMIT отклонён: недостаточно подтверждений для кворума "
                    f"({len(unique_approvals)} < {self.settings.quorum_size})."
                )
                self.record_event("error", "COMMIT_REJECTED", msg, error_code="INSUFFICIENT_QUORUM")
                raise NodeServiceError(400, "INSUFFICIENT_QUORUM", msg)

            try:
                block = Block.from_dict(block_data)
            except (KeyError, TypeError, ValueError) as exc:
                msg = f"Некорректный формат блока в COMMIT: {exc}"
                self.record_event("error", "COMMIT_REJECTED", msg, error_code="INVALID_BLOCK_FORMAT")
                raise NodeServiceError(400, "INVALID_BLOCK_FORMAT", msg) from exc

            voted = self.consensus_state.setdefault("voted_blocks", {})
            key = str(block.index)
            existing = voted.get(key)

            # Идемпотентный commit, если блок уже зафиксирован
            if block.index < len(self.blockchain) and self.blockchain.get_block(block.index).hash == block.hash:
                voted[key] = {
                    "block_hash": block.hash,
                    "proposal_id": proposal_id,
                    "proposer_id": proposer_id,
                    "proposer_url": normalized_proposer,
                    "status": "committed",
                    "block": block.to_dict(),
                    "updated_at": _utc_now(),
                }
                self._save_consensus_state()
                return {
                    "status": "committed",
                    "block_index": block.index,
                    "block_hash": block.hash,
                    "message": f"Блок #{block.index} уже зафиксирован в цепочке.",
                }

            if existing is not None and existing.get("block_hash") != block.hash:
                msg = (
                    f"COMMIT отклонён: блок {block.hash[:12]}... конфликтует с ранее "
                    f"подтверждённым блоком {existing.get('block_hash', '')[:12]}... на позиции #{block.index}."
                )
                self.record_event("error", "COMMIT_CONFLICT", msg, error_code="CONFLICTING_BLOCK_FOR_INDEX")
                raise NodeServiceError(409, "CONFLICTING_BLOCK_FOR_INDEX", msg)

            ok, msg, err_code = self.blockchain.receive_block(block)
            if not ok:
                self.record_event("error", "COMMIT_REJECTED", msg, error_code=err_code)
                status = 409 if err_code in {"DUPLICATE_BLOCK", "INVALID_BLOCK_INDEX", "PREV_HASH_MISMATCH"} else 400
                raise NodeServiceError(status, err_code or "INVALID_BLOCK", msg)

            voted[key] = {
                "block_hash": block.hash,
                "proposal_id": proposal_id,
                "proposer_id": proposer_id,
                "proposer_url": normalized_proposer,
                "status": "committed",
                "block": block.to_dict(),
                "updated_at": _utc_now(),
            }
            self.consensus_state.setdefault("history", []).append(
                {
                    "proposal_id": proposal_id,
                    "index": block.index,
                    "block_hash": block.hash,
                    "phase": "committed",
                    "approvals": unique_approvals,
                    "updated_at": _utc_now(),
                }
            )
            self._save_consensus_state()
            self.record_event(
                "info",
                "BLOCK_COMMITTED",
                f"Блок #{block.index} окончательно принят по кворуму ({len(unique_approvals)} подтверждений).",
            )
            return {
                "status": "committed",
                "block_index": block.index,
                "block_hash": block.hash,
                "message": f"Блок #{block.index} окончательно зафиксирован в цепочке.",
            }

    # --- Приём внешнего блока (Спринт 4/5) ---

    def receive_external_block(self, block_data: dict) -> dict:
        with self._lock:
            if self.settings.consensus_enabled:
                msg = (
                    "Прямое добавление блока без согласования отключено. "
                    "Используйте двухфазный протокол (/api/v1/consensus/propose и /commit)."
                )
                self.record_event("error", "DIRECT_RECEIVE_BLOCKED", msg, error_code="CONSENSUS_REQUIRED")
                raise NodeServiceError(403, "CONSENSUS_REQUIRED", msg)

            try:
                block = Block.from_dict(block_data)
            except (KeyError, TypeError, ValueError) as exc:
                msg = f"Некорректный формат блока или транзакции: {exc}"
                self.record_event("error", "BLOCK_REJECTED", msg, error_code="INVALID_BLOCK_FORMAT")
                raise NodeServiceError(400, "INVALID_BLOCK_FORMAT", msg) from exc

            ok, msg, err_code = self.blockchain.receive_block(block)
            if not ok:
                level = "warning" if err_code == "DUPLICATE_BLOCK" else "error"
                self.record_event(level, "BLOCK_REJECTED", msg, error_code=err_code)
                status = 409 if err_code in {"DUPLICATE_BLOCK", "INVALID_BLOCK_INDEX", "PREV_HASH_MISMATCH"} else 400
                raise NodeServiceError(status, err_code or "INVALID_BLOCK", msg)

            self.record_event("info", "BLOCK_ACCEPTED", msg)
            return {"status": "accepted", "message": msg, "block": block.to_dict()}

    # --- Работа с пирами и статусом синхронизации ---

    async def register_peer(
        self,
        peer_url: str,
        verify_connection: bool = True,
        bidirectional: bool = False,
    ) -> dict:
        normalized = normalize_url(peer_url)
        if not normalized.startswith(("http://", "https://")):
            raise NodeServiceError(400, "INVALID_PEER_URL", "URL пира должен начинаться с http:// или https://")
        if normalized == self.settings.address:
            raise NodeServiceError(400, "SELF_PEER_FORBIDDEN", "Нельзя добавить текущую ноду саму к себе в пиры.")

        peer_info = None
        if verify_connection:
            peer_info = await self.inspect_peer(normalized)
            local_genesis = self.blockchain.get_block(0).hash
            if peer_info["genesis_hash"] != local_genesis:
                msg = "Несовместимая сеть: генезис-блок удалённой ноды не совпадает с локальным."
                self.record_event("error", "GENESIS_MISMATCH", msg, error_code="GENESIS_MISMATCH")
                raise NodeServiceError(409, "GENESIS_MISMATCH", msg)

        with self._lock:
            if normalized not in self.peers:
                self.peers.append(normalized)
                self._save_peers()
                self.record_event("info", "PEER_REGISTERED", f"Подключён пир {normalized}.")

        if bidirectional:
            try:
                async with self._client() as client:
                    await client.post(
                        f"{normalized}/api/v1/peers/register",
                        json={
                            "url": self.settings.address,
                            "verify_connection": False,
                            "bidirectional": False,
                        },
                    )
            except httpx.HTTPError:
                pass

        return {
            "status": "registered",
            "peer_url": normalized,
            "peers": list(self.peers),
            "peer_info": peer_info,
        }

    def remove_peer(self, peer_url: str) -> List[str]:
        normalized = normalize_url(peer_url)
        with self._lock:
            self.peers = [p for p in self.peers if p != normalized]
            self._save_peers()
            self.record_event("info", "PEER_REMOVED", f"Удалён пир {normalized}.")
            return list(self.peers)

    async def inspect_peer(self, peer_url: str) -> dict:
        normalized = normalize_url(peer_url)
        try:
            async with self._client() as client:
                resp = await client.get(f"{normalized}/api/v1/node/info")
        except httpx.HTTPError as exc:
            msg = f"Не удалось подключиться к ноде {normalized}: {exc}"
            self.record_event("warning", "PEER_UNREACHABLE", msg, error_code="PEER_UNREACHABLE")
            raise NodeServiceError(502, "PEER_UNREACHABLE", msg) from exc

        if resp.status_code != 200:
            raise NodeServiceError(
                502,
                "PEER_BAD_RESPONSE",
                f"Нода {normalized} вернула HTTP {resp.status_code}",
            )

        data = resp.json()
        with self._lock:
            local_genesis = self.blockchain.get_block(0).hash
            local_len = len(self.blockchain)

        data["compatible_genesis"] = data.get("genesis_hash") == local_genesis
        data["height_diff"] = data.get("chain_length", 0) - local_len
        data["is_ahead"] = data["compatible_genesis"] and data["height_diff"] > 0
        return data

    async def get_peers_status(self) -> dict:
        with self._lock:
            peers_snapshot = list(self.peers)
            local_len = len(self.blockchain)
            local_genesis = self.blockchain.get_block(0).hash

        async def check_one(url: str) -> dict:
            try:
                async with self._client() as client:
                    resp = await client.get(f"{url}/api/v1/node/info")
                if resp.status_code != 200:
                    return {
                        "peer_url": url,
                        "reachable": False,
                        "status": "error",
                        "error": f"HTTP {resp.status_code}",
                        "lag": 0,
                    }
                info = resp.json()
                compatible = info.get("genesis_hash") == local_genesis
                peer_len = info.get("chain_length", 0)
                diff = peer_len - local_len
                if not compatible:
                    sync_state = "incompatible"
                elif diff > 0:
                    sync_state = "behind"
                elif diff < 0:
                    sync_state = "ahead"
                else:
                    sync_state = "synced"
                return {
                    "peer_url": url,
                    "reachable": True,
                    "node_id": info.get("node_id"),
                    "role": info.get("role", "leader"),
                    "chain_length": peer_len,
                    "last_block_index": info.get("last_block_index"),
                    "last_block_hash": info.get("last_block_hash"),
                    "is_valid": info.get("is_valid"),
                    "compatible_genesis": compatible,
                    "lag": max(diff, 0) if compatible else 0,
                    "height_diff": diff,
                    "status": sync_state,
                    "error": None,
                }
            except httpx.HTTPError as exc:
                return {
                    "peer_url": url,
                    "reachable": False,
                    "role": "leader" if url == self.settings.leader_url else "follower",
                    "status": "offline",
                    "lag": 0,
                    "error": str(exc),
                }

        results = list(await asyncio.gather(*(check_one(u) for u in peers_snapshot)))
        max_lag = max((r.get("lag", 0) for r in results if r.get("reachable")), default=0)
        return {
            "node_id": self.settings.node_id,
            "role": self.settings.role,
            "local_chain_length": local_len,
            "is_behind": max_lag > 0,
            "max_lag": max_lag,
            "peers": results,
        }

    # --- Синхронизация (догоняющее восстановление подтверждённой цепочки) ---

    async def sync_with_peer(self, peer_url: str) -> dict:
        normalized = normalize_url(peer_url)
        try:
            peer_info = await self.inspect_peer(normalized)
        except NodeServiceError as exc:
            return {
                "peer_url": normalized,
                "status": "unreachable",
                "added_blocks": 0,
                "error_code": exc.error_code,
                "message": exc.message,
            }

        if not peer_info.get("compatible_genesis"):
            msg = f"Нода {normalized} имеет несовместимый генезис-блок."
            self.record_event("error", "SYNC_GENESIS_MISMATCH", msg, error_code="GENESIS_MISMATCH")
            return {
                "peer_url": normalized,
                "status": "incompatible",
                "added_blocks": 0,
                "error_code": "GENESIS_MISMATCH",
                "message": msg,
            }

        with self._lock:
            local_len = len(self.blockchain)

        peer_len = peer_info.get("chain_length", 0)
        lag = peer_len - local_len
        if lag <= 0:
            return {
                "peer_url": normalized,
                "status": "up_to_date",
                "added_blocks": 0,
                "lag_detected": 0,
                "new_chain_length": local_len,
                "message": "Локальная цепочка актуальна.",
            }

        self.record_event(
            "info",
            "SYNC_LAG_DETECTED",
            f"Обнаружено отставание от {normalized} на {lag} блок(ов). Запрашиваю подтверждённые блоки с #{local_len}.",
        )

        try:
            async with self._client() as client:
                resp = await client.get(
                    f"{normalized}/api/v1/blocks",
                    params={"from_index": local_len},
                )
        except httpx.HTTPError as exc:
            msg = f"Сбой при загрузке блоков с {normalized}: {exc}"
            self.record_event("error", "SYNC_NETWORK_ERROR", msg, error_code="PEER_UNREACHABLE")
            return {
                "peer_url": normalized,
                "status": "unreachable",
                "added_blocks": 0,
                "error_code": "PEER_UNREACHABLE",
                "message": msg,
            }

        if resp.status_code != 200:
            msg = f"Нода {normalized} вернула HTTP {resp.status_code} при запросе блоков."
            self.record_event("error", "SYNC_BAD_RESPONSE", msg, error_code="PEER_BAD_RESPONSE")
            return {
                "peer_url": normalized,
                "status": "error",
                "added_blocks": 0,
                "error_code": "PEER_BAD_RESPONSE",
                "message": msg,
            }

        raw_blocks = resp.json()
        if not isinstance(raw_blocks, list):
            msg = f"Нода {normalized} вернула некорректный формат списка блоков."
            self.record_event("error", "SYNC_INVALID_FORMAT", msg, error_code="INVALID_BLOCK_FORMAT")
            return {
                "peer_url": normalized,
                "status": "rejected",
                "added_blocks": 0,
                "error_code": "INVALID_BLOCK_FORMAT",
                "message": msg,
            }

        try:
            parsed_blocks = [Block.from_dict(item) for item in raw_blocks]
        except (KeyError, TypeError, ValueError) as exc:
            msg = f"Некорректный формат блоков от {normalized}: {exc}"
            self.record_event("error", "SYNC_REJECTED", msg, error_code="INVALID_BLOCK_FORMAT")
            return {
                "peer_url": normalized,
                "status": "rejected",
                "added_blocks": 0,
                "error_code": "INVALID_BLOCK_FORMAT",
                "message": msg,
            }

        with self._lock:
            current_len = len(self.blockchain)
            filtered_blocks = [b for b in parsed_blocks if b.index >= current_len]
            if not filtered_blocks:
                return {
                    "peer_url": normalized,
                    "status": "up_to_date",
                    "added_blocks": 0,
                    "new_chain_length": current_len,
                    "message": "Блоки уже были получены ранее.",
                }

            ok, msg, err_code = self.blockchain.receive_blocks(filtered_blocks)
            if not ok:
                self.record_event(
                    "error",
                    "SYNC_REJECTED",
                    f"Отклонены блоки от {normalized}: {msg}",
                    error_code=err_code,
                )
                return {
                    "peer_url": normalized,
                    "status": "rejected",
                    "added_blocks": 0,
                    "error_code": err_code,
                    "message": msg,
                }

            if self.settings.consensus_enabled:
                voted = self.consensus_state.setdefault("voted_blocks", {})
                for blk in filtered_blocks:
                    voted[str(blk.index)] = {
                        "block_hash": blk.hash,
                        "proposal_id": f"sync-{blk.index}-{blk.hash[:8]}",
                        "proposer_url": self.settings.leader_url or normalized,
                        "status": "committed",
                        "block": blk.to_dict(),
                        "updated_at": _utc_now(),
                    }
                self._save_consensus_state()

            new_len = len(self.blockchain)
            self.record_event(
                "info",
                "SYNC_COMPLETED",
                f"Синхронизировано {len(filtered_blocks)} подтверждённых блок(ов) от {normalized}. Высота: {new_len}.",
            )
            return {
                "peer_url": normalized,
                "status": "synced",
                "added_blocks": len(filtered_blocks),
                "lag_detected": lag,
                "new_chain_length": new_len,
                "message": msg,
            }

    async def sync_with_network(self, target_peer: Optional[str] = None) -> dict:
        if target_peer:
            targets = [normalize_url(target_peer)]
        else:
            # В режиме согласования сначала опрашиваем лидера (источник подтверждённой истории), затем остальных пиров
            targets = list(self.peers)
            if self.settings.leader_url and self.settings.leader_url in targets:
                targets.remove(self.settings.leader_url)
                targets.insert(0, self.settings.leader_url)

        results: List[dict] = []
        total_added = 0
        for peer in targets:
            res = await self.sync_with_peer(peer)
            results.append(res)
            total_added += res.get("added_blocks", 0)

        self.last_sync_at = _utc_now()
        if total_added > 0:
            self.last_sync_status = f"synced (+{total_added})"
        elif any(r["status"] == "rejected" for r in results):
            self.last_sync_status = "rejected_invalid_blocks"
        elif results and all(r["status"] == "unreachable" for r in results):
            self.last_sync_status = "peers_unreachable"
        else:
            self.last_sync_status = "up_to_date"

        return {
            "node_id": self.settings.node_id,
            "chain_length": len(self.blockchain),
            "added_blocks": total_added,
            "status": self.last_sync_status,
            "synced_at": self.last_sync_at,
            "results": results,
        }

    # --- Legacy Push и точечный Pull (Спринт 4) ---

    async def broadcast_block(self, block_index: int, target_peer: Optional[str] = None) -> List[dict]:
        block_dict = self.get_block(block_index)
        targets = [normalize_url(target_peer)] if target_peer else list(self.peers)
        results: List[dict] = []

        async with self._client() as client:
            for peer in targets:
                try:
                    resp = await client.post(f"{peer}/api/v1/blocks/receive", json=block_dict)
                    payload = resp.json() if resp.content else {}
                    if resp.status_code in (200, 201):
                        results.append(
                            {
                                "peer_url": peer,
                                "status": "accepted",
                                "http_status": resp.status_code,
                                "message": payload.get("message", "Блок принят."),
                                "error_code": None,
                            }
                        )
                    else:
                        detail = payload.get("detail", payload)
                        msg = detail.get("message") if isinstance(detail, dict) else str(detail)
                        code = detail.get("error_code") if isinstance(detail, dict) else "REJECTED"
                        results.append(
                            {
                                "peer_url": peer,
                                "status": "rejected",
                                "http_status": resp.status_code,
                                "message": msg,
                                "error_code": code,
                            }
                        )
                except httpx.HTTPError as exc:
                    self.record_event(
                        "warning",
                        "BROADCAST_UNREACHABLE",
                        f"Пир {peer} недоступен при рассылке Блока #{block_index}.",
                        error_code="PEER_UNREACHABLE",
                    )
                    results.append(
                        {
                            "peer_url": peer,
                            "status": "unreachable",
                            "http_status": None,
                            "message": f"Нода недоступна: {exc}",
                            "error_code": "PEER_UNREACHABLE",
                        }
                    )
        return results

    async def fetch_block_from_peer(self, peer_url: str, block_index: Optional[int] = None) -> dict:
        normalized = normalize_url(peer_url)
        target_index = block_index if block_index is not None else len(self.blockchain)

        try:
            async with self._client() as client:
                resp = await client.get(f"{normalized}/api/v1/blocks/{target_index}")
        except httpx.HTTPError as exc:
            raise NodeServiceError(
                502,
                "PEER_UNREACHABLE",
                f"Не удалось запросить блок у {normalized}: {exc}",
            ) from exc

        if resp.status_code == 404:
            raise NodeServiceError(
                404,
                "REMOTE_BLOCK_NOT_FOUND",
                f"На ноде {normalized} отсутствует блок с индексом {target_index}.",
            )
        if resp.status_code != 200:
            raise NodeServiceError(
                502,
                "PEER_BAD_RESPONSE",
                f"Нода {normalized} вернула HTTP {resp.status_code} при запросе блока {target_index}.",
            )

        remote_block = resp.json()
        with self._lock:
            block = Block.from_dict(remote_block)
            ok, msg, err_code = self.blockchain.receive_block(block)
            if not ok:
                status = 409 if err_code in {"DUPLICATE_BLOCK", "INVALID_BLOCK_INDEX", "PREV_HASH_MISMATCH"} else 400
                raise NodeServiceError(status, err_code or "INVALID_BLOCK", msg)
            return {"status": "accepted", "message": msg, "block": block.to_dict()}