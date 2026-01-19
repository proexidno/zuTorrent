from asyncio.locks import Lock
from typing import Optional
from peer import Peer
from torrent import Torrent
import asyncio
from trackerAnnouncer import Announcer
from math import ceil

MAX_CONNECTIONS = 400

class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    # _peers_by_tracker: dict[str, set[tuple[str, int]]] = {}
    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None
    _peer_id: bytes

    _my_bifield: bytes
    _my_bifield_lock: Lock = Lock()

    def __init__(self) -> None:
        self._peer_id = b'-Zu0001-000000000000'

    def add_torrent(self, path: str):
        self._torrent = Torrent()
        self._torrent.open(path)
        self._my_bitfield = b"\0" * ceil(ceil(self._torrent._length / self._torrent._piece_length) / 8)

        self._announcer = Announcer(self._torrent._info_hash, self._peer_id, self._torrent._announce_list)

    async def reannounce_trackers(self):
        if self._torrent is None or self._announcer is None:
            return
        print("DEBUG: Started announcing to trackers")
        response = await self._announcer.announce(self._torrent._uploaded, self._torrent._downloaded, self._torrent._length)

        connections: list = []

        seen_peers = set()
        for tracker, peers in response.items():
            print("DEBUG:", tracker, peers)
            for peer in peers:

                if len(seen_peers) >= MAX_CONNECTIONS:
                    continue

                if peer in seen_peers:
                    continue
                seen_peers.add(peer)

                if peer not in self._peers:
                    newPeer = Peer(*peer, self._torrent._info_hash, self._peer_id, self._torrent._length, self._torrent._piece_length)
                    self._peers[peer] = newPeer

                connections.append(self._peers[peer].restart(self.handle_peer_request, self.handle_peer_piece))
        print(f"Found {len(seen_peers)} peers")
        await asyncio.gather(*connections)

        return response

    async def handle_peer_request(self, index: int, brgin: int, length: int) -> bytes:
        raise NotImplementedError()

    async def handle_peer_piece(self, message_id: int, data: bytes) -> bool:
        raise NotImplementedError()
