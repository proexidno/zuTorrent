from asyncio.futures import Future
from asyncio.locks import Event, Lock, Semaphore
from asyncio.tasks import Task
from pathlib import Path
from typing import Optional
from globalVars import (
    MAX_BLOCK_LENGTH,
    MAX_OPEN_SOCKET_FILES,
    MIN_BLOCK_LENGTH,
    PORT,
)
from peer import Peer
from peerServer import PeerServer
from pieceManager import PieceManager
from torrent import Torrent
import asyncio
from trackerAnnouncer import Announcer
from random import randrange
import secrets

from utils import run_with_semaphore


class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    _peers_lock: Lock = Lock()

    _connected_peers: list[Peer] = []

    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None
    _peer_id: bytes

    _downloaded_future: Future[bool]

    _keep_alive_loop: Task

    _uploaded: int = 0
    _downloaded: int = 0

    _peer_server: PeerServer

    _socket_semaphore: Semaphore = Semaphore(MAX_OPEN_SOCKET_FILES)

    _running_requests: dict[tuple[int, int], Task] = dict()
    _running_requests_lock: Lock = Lock()
    _request_completed: Event = Event()

    def __init__(self) -> None:
        self._peer_id = b"-Zu0005-" + secrets.token_bytes(12)
        self._peer_server = PeerServer(
            self._peer_id,
            self.handle_add_peer,
            self.handle_peer_request,
            self.handle_peer_piece,
        )

    async def add_torrent(self, path: str, torrent_root: str):
        self._torrent = Torrent()
        torrent_path: Path = Path(path)
        self._torrent.open(torrent_path)

        self._piece_manager = PieceManager(self._torrent, torrent_root)
        await self._piece_manager.scan()

        self._announcer = Announcer(
            self._torrent._info_hash, self._peer_id, self._torrent._announce_list
        )
        self._keep_alive_loop = asyncio.create_task(self.keep_alive_loop())

    async def start_server(self):
        await self._peer_server.start()
        print("DEBUG: TCP server started on port", PORT)

    async def reannounce_trackers(self):
        if self._torrent is None or self._announcer is None:
            return
        response = await self._announcer.announce(
            self._uploaded, self._downloaded, self._torrent._length
        )

        connections: list = []

        seen_peers = set()

        for _, peers in response.items():
            for peer in peers:
                if peer in seen_peers:
                    continue
                seen_peers.add(peer)

                async with self._peers_lock:
                    if peer in self._peers and not self._peers[peer]._healthy:
                        # Give a chance to reconnect
                        rand = randrange(10)
                        if rand != 0:
                            continue

                newPeer = await self.handle_add_peer(peer)
                if newPeer is None:
                    raise Exception("Torrent is gone unexpextidly")

                connections.append(
                    run_with_semaphore(
                        self._socket_semaphore,
                        newPeer.restart(
                            self.handle_peer_request, self.handle_peer_piece
                        ),
                    )
                )

        asyncio.gather(*connections)

    async def request_timeout(self, peer: Peer, piece_index: int, block_offset: int):
        await asyncio.sleep(60)
        key = (piece_index, block_offset)

        async with self._running_requests_lock:
            if key in self._running_requests:
                await peer.remove_running_request(piece_index, block_offset)
                del self._running_requests[key]
                self._request_completed.set()
                self._request_completed.clear()

    async def request_piece_from_peer(
        self, peer: Peer, piece_index: int, block_offset: int
    ) -> bool:
        if self._torrent is None:
            return False

        if await self._piece_manager.get_piece_available(piece_index):
            return False

        if not peer.available_for_request(piece_index):
            return False

        key = (piece_index, block_offset)

        async with self._running_requests_lock:
            if key in self._running_requests:
                return False

        await self._piece_manager.init_blocks_pieces_index(piece_index)

        success = await peer.send_request(piece_index, block_offset)
        if not success:
            return False

        async with self._running_requests_lock:
            self._running_requests[key] = asyncio.create_task(
                self.request_timeout(peer, piece_index, block_offset)
            )
        return True

    async def request_piece_from_first_available_peer(
        self, piece_index: int, block_offset: int
    ) -> bool:
        if self._torrent is None:
            return False

        if await self._piece_manager.get_piece_available(piece_index):
            return False

        await self._piece_manager.init_blocks_pieces_index(piece_index)

        async with self._peers_lock:
            for peer in self._peers.values():
                if peer.available_for_request(piece_index):
                    success = await self.request_piece_from_peer(
                        peer, piece_index, block_offset
                    )
                    if not success:
                        continue
                    return True
        return False

    async def send_have(self, piece_index: int):
        async with self._peers_lock:
            for peer in self._peers.values():
                peer.send_have(piece_index)

    async def keep_alive_loop(self):
        while True:
            await asyncio.sleep(120)

            asyncio.create_task(self.send_keep_alive_all_peers())

    async def send_keep_alive_all_peers(self):
        async with self._peers_lock:
            for peer in self._peers.values():
                peer.send_keep_alive()

    def cancel_peer_loops(self):
        for peer in self._peers.values():
            peer.cancel_loop()

    async def handle_add_peer(self, peer: tuple[str, int]) -> Optional[Peer]:
        if self._torrent is None:
            return None

        async with self._peers_lock:
            if peer not in self._peers:
                newPeer = Peer(
                    *peer,
                    self._torrent,
                    self._peer_id,
                    self._piece_manager.get_bitfield,
                )
                self._peers[peer] = newPeer
            return self._peers[peer]

    async def handle_peer_request(
        self, piece_index: int, block_offset: int, length: int
    ) -> Optional[bytes]:
        if self._torrent is None:
            return

        if (
            length > MAX_BLOCK_LENGTH
            or length < MIN_BLOCK_LENGTH
            or self._torrent._piece_length % length != 0
        ):
            return

        data = await self._piece_manager.get_block(piece_index, block_offset, length)

        if data is None or len(data) == 0:
            return

        return data

    async def handle_peer_piece(
        self, piece_index: int, block_offset: int, data: bytes
    ) -> Optional[bool]:
        if self._torrent is None:
            return

        await self._piece_manager.set_block(piece_index, block_offset, data)

        key = (piece_index, block_offset)
        async with self._running_requests_lock:
            if key in self._running_requests:
                timeout_task = self._running_requests[key]
                timeout_task.cancel()
                del self._running_requests[key]
                self._request_completed.set()
                self._request_completed.clear()

        have_piece = await self._piece_manager.check_write_piece(piece_index)

        if have_piece:
            await self.send_have(piece_index)

        return True
