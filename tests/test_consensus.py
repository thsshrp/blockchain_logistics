import asyncio
import copy
import json
import httpx

from app.blockchain.block import Block
from app.blockchain.transaction import Transaction
from app.core.config import NodeSettings
from app.main import create_app


class ConsensusTransport(httpx.AsyncBaseTransport):
    """Маршрутизирует HTTP-запросы между 3 нодами с симуляцией offline и timeout."""

    def __init__(self) -> None:
        self.transports = {}
        self.offline_origins = set()
        self.timeout_origins = set()

    def register(self, origin: str, app) -> None:
        self.transports[origin] = httpx.ASGITransport(app=app)
        self.offline_origins.discard(origin)
        self.timeout_origins.discard(origin)

    def set_offline(self, origin: str) -> None:
        self.offline_origins.add(origin)

    def set_online(self, origin: str) -> None:
        self.offline_origins.discard(origin)
        self.timeout_origins.discard(origin)

    def set_timeout(self, origin: str) -> None:
        self.timeout_origins.add(origin)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        origin = f"{request.url.scheme}://{request.url.host}"
        if request.url.port:
            origin += f":{request.url.port}"
        if origin in self.timeout_origins:
            raise httpx.ReadTimeout(f"Simulated timeout: {origin}", request=request)
        if origin in self.offline_origins or origin not in self.transports:
            raise httpx.ConnectError(f"Node offline: {origin}", request=request)
        return await self.transports[origin].handle_async_request(request)


def build_consensus_cluster(tmp_path):
    transport = ConsensusTransport()
    leader_addr = "http://127.0.0.1:8001"
    addrs = [leader_addr, "http://127.0.0.1:8002", "http://127.0.0.1:8003"]
    cfgs, apps = [], []

    for idx, port in enumerate([8001, 8002, 8003], start=1):
        origin = f"http://127.0.0.1:{port}"
        peers = [a for a in addrs if a != origin]
        cfg = NodeSettings(
            node_id=f"node-{idx}",
            host="127.0.0.1",
            port=port,
            storage_path=str(tmp_path / f"node{idx}.json"),
            initial_peers=peers,
            sync_interval=0.0,
            auto_sync_on_startup=False,
            role="leader" if idx == 1 else "follower",
            leader_url=leader_addr,
            consensus_enabled=True,
            quorum_size=2,
            consensus_timeout=1.0,
        )
        app = create_app(cfg, http_transport=transport)
        transport.register(origin, app)
        cfgs.append(cfg)
        apps.append(app)

    return cfgs, apps, transport


def make_tx(num: int, create: bool = False) -> dict:
    return {
        "event_type": "CREATE_SHIPMENT" if create else "TRANSFER_SHIPMENT",
        "shipment_number": f"SH-{num}",
        "from_user_id": None if create else num,
        "to_user_id": num + 1,
    }


def test_leader_creates_block_and_follower_forwards_to_leader(tmp_path):
    """Записи через лидера и через любого участника проходят 2-фазное согласование."""
    async def run():
        cfgs, _, transport = build_consensus_cluster(tmp_path)
        async with httpx.AsyncClient(transport=transport) as client:
            # 1. Создание напрямую через лидера (node-1)
            r1 = await client.post(
                f"{cfgs[0].address}/api/v1/blocks",
                json={"transactions": [make_tx(1, create=True)]},
            )
            assert r1.status_code == 201
            body1 = r1.json()
            assert body1["consensus"]["status"] == "committed"
            assert body1["consensus"]["approvals_count"] == 3

            # 2. Запись поступает на follower (node-2) -> пересылается лидеру -> кворум -> commit
            r2 = await client.post(
                f"{cfgs[1].address}/api/v1/blocks",
                json={"transactions": [make_tx(2)]},
            )
            assert r2.status_code == 201
            body2 = r2.json()
            assert body2["forwarded_to"] == cfgs[0].address
            assert body2["consensus"]["status"] == "committed"
            assert body2["block"]["index"] == 2

            # Все 3 ноды имеют идентичную подтверждённую цепочку длины 3
            chains = [(await client.get(f"{c.address}/api/v1/blocks")).json() for c in cfgs]
            assert len(chains[0]) == 3
            assert chains[0] == chains[1] == chains[2]

    asyncio.run(run())


def test_one_follower_offline_quorum_succeeds_and_node_recovers_via_sync(tmp_path):
    """При падении одного участника кворум 2/3 сохраняется; после возврата нода синхронизируется."""
    async def run():
        cfgs, _, transport = build_consensus_cluster(tmp_path)
        async with httpx.AsyncClient(transport=transport) as client:
            transport.set_offline(cfgs[2].address)

            r = await client.post(
                f"{cfgs[0].address}/api/v1/blocks",
                json={"transactions": [make_tx(10, create=True)]},
            )
            assert r.status_code == 201
            cons = r.json()["consensus"]
            assert cons["approvals_count"] == 2  # Лидер + node-2
            assert len(cons["unreachable"]) == 1

            # Лидер и node-2 зафиксировали Блок #1
            assert (await client.get(f"{cfgs[0].address}/api/v1/node/info")).json()["chain_length"] == 2
            assert (await client.get(f"{cfgs[1].address}/api/v1/node/info")).json()["chain_length"] == 2

            # Возвращаем node-3 и запускаем синхронизацию
            transport.set_online(cfgs[2].address)
            sync_res = (await client.post(f"{cfgs[2].address}/api/v1/sync")).json()
            assert sync_res["added_blocks"] == 1
            assert sync_res["chain_length"] == 2

            chains = [(await client.get(f"{c.address}/api/v1/blocks")).json() for c in cfgs]
            assert chains[0] == chains[1] == chains[2]

    asyncio.run(run())


def test_no_quorum_when_both_followers_offline_block_not_committed(tmp_path):
    """Без кворума (1/3) блок НЕ попадает в подтверждённую цепочку."""
    async def run():
        cfgs, _, transport = build_consensus_cluster(tmp_path)
        async with httpx.AsyncClient(transport=transport) as client:
            transport.set_offline(cfgs[1].address)
            transport.set_offline(cfgs[2].address)

            r = await client.post(
                f"{cfgs[0].address}/api/v1/blocks",
                json={"transactions": [make_tx(20, create=True)]},
            )
            assert r.status_code == 503
            assert r.json()["detail"]["error_code"] == "QUORUM_NOT_REACHED"

            # Подтверждённая цепочка лидера не изменилась (только генезис)
            info1 = (await client.get(f"{cfgs[0].address}/api/v1/node/info")).json()
            assert info1["chain_length"] == 1

            # После возврата хотя бы одного участника создание блоков возобновляется
            transport.set_online(cfgs[1].address)
            r_ok = await client.post(
                f"{cfgs[0].address}/api/v1/blocks",
                json={"transactions": [make_tx(21, create=True)]},
            )
            assert r_ok.status_code == 201
            assert r_ok.json()["block"]["index"] == 1

    asyncio.run(run())


def test_leader_offline_suspends_block_creation(tmp_path):
    """При недоступности лидера создание новых подтверждённых блоков приостанавливается."""
    async def run():
        cfgs, _, transport = build_consensus_cluster(tmp_path)
        async with httpx.AsyncClient(transport=transport) as client:
            transport.set_offline(cfgs[0].address)

            r = await client.post(
                f"{cfgs[1].address}/api/v1/blocks",
                json={"transactions": [make_tx(30, create=True)]},
            )
            assert r.status_code == 503
            assert r.json()["detail"]["error_code"] == "LEADER_UNAVAILABLE"

            # Цепочки follower-нод не изменились
            assert (await client.get(f"{cfgs[1].address}/api/v1/node/info")).json()["chain_length"] == 1
            assert (await client.get(f"{cfgs[2].address}/api/v1/node/info")).json()["chain_length"] == 1

    asyncio.run(run())


def test_prepared_block_not_in_chain_and_equivocation_rejected_after_restart(tmp_path):
    """До commit блок не входит в цепочку; после перезапуска участник не подтвердит другой блок на ту же позицию."""
    async def run():
        cfgs, apps, transport = build_consensus_cluster(tmp_path)
        genesis_hash = apps[0].state.node_service.blockchain.get_block(0).hash

        block_a = Block(
            index=1,
            transactions=[Transaction("CREATE_SHIPMENT", "SH-A", None, 1)],
            prev_hash=genesis_hash,
        )
        block_b = Block(
            index=1,
            transactions=[Transaction("CREATE_SHIPMENT", "SH-B", None, 2)],
            prev_hash=genesis_hash,
        )

        async with httpx.AsyncClient(transport=transport) as client:
            # 1. Предлагаем Block A участнику node-2 (фаза PROPOSE)
            prop_a = await client.post(
                f"{cfgs[1].address}/api/v1/consensus/propose",
                json={
                    "proposal_id": "prop-1-a",
                    "proposer_id": "node-1",
                    "proposer_url": cfgs[0].address,
                    "block": block_a.to_dict(),
                },
            )
            assert prop_a.status_code == 200
            assert prop_a.json()["vote"] == "approve"
            assert prop_a.json()["status"] == "prepared"

            # До commit блок НЕ входит в подтверждённую цепочку
            assert (await client.get(f"{cfgs[1].address}/api/v1/node/info")).json()["chain_length"] == 1

            # 2. Перезапускаем node-2 (новый экземпляр с теми же файлами на диске)
            restarted_app2 = create_app(cfgs[1], http_transport=transport)
            transport.register(cfgs[1].address, restarted_app2)

            # После перезапуска цепочка всё ещё длины 1, но голос за Block A сохранён
            assert (await client.get(f"{cfgs[1].address}/api/v1/node/info")).json()["chain_length"] == 1

            # 3. Попытка предложить ДРУГОЙ Block B на ту же позицию #1 -> отказ
            prop_b = await client.post(
                f"{cfgs[1].address}/api/v1/consensus/propose",
                json={
                    "proposal_id": "prop-1-b",
                    "proposer_id": "node-1",
                    "proposer_url": cfgs[0].address,
                    "block": block_b.to_dict(),
                },
            )
            assert prop_b.status_code == 409
            assert prop_b.json()["detail"]["error_code"] == "CONFLICTING_BLOCK_FOR_INDEX"

            # 4. Финальный COMMIT для исходного Block A проходит успешно
            commit_a = await client.post(
                f"{cfgs[1].address}/api/v1/consensus/commit",
                json={
                    "proposal_id": "prop-1-a",
                    "proposer_id": "node-1",
                    "proposer_url": cfgs[0].address,
                    "block": block_a.to_dict(),
                    "approvals": [cfgs[0].address, cfgs[1].address],
                },
            )
            assert commit_a.status_code == 200
            assert (await client.get(f"{cfgs[1].address}/api/v1/node/info")).json()["chain_length"] == 2

    asyncio.run(run())


def test_timeout_and_invalid_proposal_rejection(tmp_path):
    """Обработка тайм-аутов и отклонение поддельного блока/неавторизованного пропозитора."""
    async def run():
        cfgs, apps, transport = build_consensus_cluster(tmp_path)
        genesis_hash = apps[0].state.node_service.blockchain.get_block(0).hash

        async with httpx.AsyncClient(transport=transport) as client:
            # 1. Один участник уходит в тайм-аут, но второй отвечает -> кворум 2/3 достигнут
            transport.set_timeout(cfgs[2].address)
            r = await client.post(
                f"{cfgs[0].address}/api/v1/blocks",
                json={"transactions": [make_tx(40, create=True)]},
            )
            assert r.status_code == 201
            assert r.json()["consensus"]["unreachable"][0]["error_code"] == "PEER_TIMEOUT"

            # 2. Неавторизованный узел (follower) пытается предложить блок -> 403
            fake_block = Block(
                index=2,
                transactions=[Transaction("TRANSFER_SHIPMENT", "SH-40", 1, 2)],
                prev_hash=apps[0].state.node_service.blockchain.get_last_block().hash,
            )
            unauth = await client.post(
                f"{cfgs[1].address}/api/v1/consensus/propose",
                json={
                    "proposal_id": "fake-prop",
                    "proposer_id": "node-3",
                    "proposer_url": cfgs[2].address,
                    "block": fake_block.to_dict(),
                },
            )
            assert unauth.status_code == 403
            assert unauth.json()["detail"]["error_code"] == "UNAUTHORIZED_PROPOSER"

            # 3. Поддельный хеш блока от имени лидера -> 400 INVALID_BLOCK_HASH
            tampered = copy.deepcopy(fake_block.to_dict())
            tampered["hash"] = "0" * 64
            bad = await client.post(
                f"{cfgs[1].address}/api/v1/consensus/propose",
                json={
                    "proposal_id": "bad-hash",
                    "proposer_id": "node-1",
                    "proposer_url": cfgs[0].address,
                    "block": tampered,
                },
            )
            assert bad.status_code == 400
            assert bad.json()["detail"]["error_code"] == "INVALID_BLOCK_HASH"

    asyncio.run(run())


def test_leader_crash_recovery_completes_committing_proposal(tmp_path):
    """Если лидер перезапустился в фазе committing (после кворума), при старте он завершает commit."""
    cfgs, apps, transport = build_consensus_cluster(tmp_path)
    genesis_hash = apps[0].state.node_service.blockchain.get_block(0).hash

    block = Block(
        index=1,
        transactions=[Transaction("CREATE_SHIPMENT", "SH-RECOVER", None, 1)],
        prev_hash=genesis_hash,
    )

    # Имитируем файл consensus.json, оставшийся после падения лидера ровно перед записью в blockchain.json
    crashed_state = {
        "node_id": "node-1",
        "role": "leader",
        "leader_url": cfgs[0].address,
        "voted_blocks": {},
        "active_proposal": {
            "proposal_id": "prop-1-crash",
            "index": 1,
            "block_hash": block.hash,
            "block": block.to_dict(),
            "phase": "committing",
            "approvals": [cfgs[0].address, cfgs[1].address],
            "rejections": [],
            "unreachable": [],
        },
        "history": [],
    }
    with open(cfgs[0].consensus_path, "w", encoding="utf-8") as f:
        json.dump(crashed_state, f, ensure_ascii=False, indent=2)

    # Перезапускаем лидера
    recovered_app = create_app(cfgs[0], http_transport=transport)
    svc = recovered_app.state.node_service

    assert len(svc.blockchain) == 2
    assert svc.blockchain.get_block(1).hash == block.hash
    assert svc.consensus_state["active_proposal"] is None
    assert svc.consensus_state["voted_blocks"]["1"]["status"] == "committed"