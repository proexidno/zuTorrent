from typing import Optional
from peer import Peer
from torrent import Torrent
from trackerAnnouncer import Announcer


class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    # _peers_by_tracker: dict[str, set[tuple[str, int]]] = {}
    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None

    def __init__(self) -> None:
        pass

    def add_torrent(self, path: str):
        self._torrent = Torrent()
        self._torrent.open(path)

        self._announcer = Announcer(self._torrent._info_hash, self._torrent._peer_id, self._torrent._announce_list)

    async def reannounce_trackers(self):
        if self._torrent is None or self._announcer is None:
            return
        print("DEBUG: Started announcing to trackers")
        response = await self._announcer.announce(self._torrent._uploaded, self._torrent._downloaded, self._torrent._length)

        for tracker, peers in response.items():
            print("DEBUG:", tracker, peers)
            for peer in peers:
                if peer not in self._peers:
                    newPeer = Peer(*peer)
                    response = newPeer.connect()
                    self._peers[peer] = newPeer
                else:
                    response = self._peers[peer].reconnect()

        return response
