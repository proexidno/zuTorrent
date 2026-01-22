from asyncio.locks import Lock
from typing import Optional
from peer import Peer
from peerServer import PeerServer
from torrent import Torrent
import asyncio
from trackerAnnouncer import Announcer
from random import randrange
from math import ceil

MAX_CONNECTIONS = 1000

class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    _peers_lock: Lock = Lock()
    # _peers_by_tracker: dict[str, set[tuple[str, int]]] = {}
    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None
    _peer_id: bytes

    _my_bitfield: bytearray
    _my_bifield_lock: Lock = Lock()

    _peer_server: PeerServer

    def __init__(self) -> None:
        self._peer_id = b'-Zu0002-000000000000'
        self._peer_server = PeerServer(self._peer_id, self.handle_add_peer, self.get_bitfield, self.handle_peer_request, self.handle_peer_piece)


    def add_torrent(self, path: str):
        self._torrent = Torrent()
        self._torrent.open(path)
        self._my_bitfield = bytearray(ceil(ceil(self._torrent._length / self._torrent._piece_length) / 8))

        self._announcer = Announcer(self._torrent._info_hash, self._peer_id, self._torrent._announce_list)

    @property
    async def get_bitfield(self):
        async with self._my_bifield_lock:
            return self._my_bitfield

    async def start_server(self):
        await self._peer_server.start()

    async def reannounce_trackers(self):
        if self._torrent is None or self._announcer is None:
            return
        print("DEBUG: Started announcing to trackers")
        response = await self._announcer.announce(self._torrent._uploaded, self._torrent._downloaded, self._torrent._length)

        connections: list = []

        seen_peers = set()

        connected_peers = 0

        for tracker, peers in response.items():
            for peer in peers:
                if connected_peers >= MAX_CONNECTIONS:
                    break

                if peer in seen_peers:
                    continue
                seen_peers.add(peer)

                if peer in self._peers and not self._peers[peer]._healthy:
                    # Give a chance to reconnect
                    rand = randrange(10)
                    if rand != 0:
                        continue
                connected_peers += 1

                newPeer = await self.handle_add_peer(peer)
                if newPeer is None:
                    raise Exception("Torrent is gone unexpextidly")

                connections.append(newPeer.restart(self._my_bitfield, self.handle_peer_request, self.handle_peer_piece)) # This doesnt run untill gather(*connections)

        print(f"Trying to connect to {len(seen_peers)} peers")
        await asyncio.gather(*connections)
        print("Tried to connect to all peers")

        return response

    async def request_piece_from_all_peers(self, index: int, offset: int):
        tasks = []
        async with self._peers_lock:
            for peer in self._peers.values():
                tasks.append(peer.send_request(index, offset))
        await asyncio.gather(*tasks)

    def cancel_peer_loops(self):
        for peer in self._peers.values():
            peer.cancel_loop()

    async def handle_add_peer(self, peer: tuple[str, int]) -> Optional[Peer]:
        if self._torrent is None:
            return None

        async with self._peers_lock:
            if peer not in self._peers:
                newPeer = Peer(*peer, self._torrent._info_hash, self._peer_id, self._torrent._length, self._torrent._piece_length)
                self._peers[peer] = newPeer
            return self._peers[peer]

    async def handle_peer_request(self, index: int, brgin: int, length: int) -> bytes:
        raise NotImplementedError()

    async def handle_peer_piece(self, message_id: int, data: bytes) -> bool:
        raise NotImplementedError()
