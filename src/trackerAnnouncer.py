import asyncio
from datetime import datetime
import aiohttp
from typing import cast
import urllib.parse as parse
from struct import unpack
import udpMessage
from bencodeTypes import bencodeDictType, bencodeStrType
from datetime import datetime
from dataclasses import dataclass

PORT = 6881

from utils import debencode

"""
Class to get list of peers from annoce_list
"""

MAX_ANNOUNCES = 50

@dataclass
class TrackerInfo:
    url: parse.ParseResult
    connection_id: int
    valid_until: float

class Announcer:

    _trackers: list[TrackerInfo] = []
    _info_hash: bytes
    _peer_id: bytes
    # Fro now peers are just ip + port
    _peers = []

    def __init__(self, info_hash, peer_id, announce_list: list[list[bytes]]) -> None:
        for tracker in announce_list:
            self._trackers.append(TrackerInfo(parse.urlparse(tracker[0].decode()), 0, 0))

        assert len(info_hash) == 20
        self._info_hash = info_hash

        assert len(peer_id) == 20
        self._peer_id = peer_id

        self._loop = asyncio.get_event_loop()

    async def fetch_peers(self, uploaded: int, downloaded: int, left: int):
        tasks = []

        for i in range(min(len(self._trackers), MAX_ANNOUNCES)):
            tracker = self._trackers[i]
            if tracker.url.scheme.startswith("udp"):
                tasks.append(self.announce_udp(i, uploaded, downloaded, left))
            elif tracker.url.scheme.startswith("http"):
                tasks.append(self.announce_http(i, uploaded, downloaded, left))
            else:
                raise Exception("Unknown announce protocol")
        responses = await asyncio.gather(*tasks)
        return responses

    async def announce_http(
        self,
        tracker_index: int,
        uploaded: int,
        downloaded: int,
        left: int,
    ) -> list[tuple[bytes, int]]:
        tracker = self._trackers[tracker_index]

        params = {
            "info_hash": self._info_hash,
            "peer_id": self._peer_id,
            "uploaded": uploaded,
            "downloaded": downloaded,
            "port": PORT,
            "left": left,
            "event": b"started",
        }

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                async with session.get(
                    tracker.url._replace(query=parse.urlencode(params)).geturl()
                ) as res:
                    response = await res.read()

                    if len(response) < 1 or response[0] != ord(b"d"):
                        return []
                    debencoded = cast(bencodeDictType, debencode(response))

                    if b"peers" not in debencoded:
                        return []

                    debencoded[b"peers"] = cast(bencodeStrType, debencoded[b"peers"])
                    if len(debencoded[b"peers"]) < 6:
                        return []

                    result = []
                    for i in range(0, len(debencoded[b"peers"]), 6):
                        i1, i2, i3, i4 = debencoded[b"peers"][i : i + 4]
                        ip: bytes = f"{i1}.{i2}.{i3}.{i4}".encode()

                        port: int = unpack("!H", debencoded[b"peers"][i + 4 : i + 6])[0]
                        result.append((ip, port))

                    return result
            except (
                TimeoutError,
                aiohttp.ClientConnectorDNSError,
                aiohttp.ClientConnectorError,
                aiohttp.InvalidUrlClientError,
            ):
                return []

    async def announce_udp(
        self,
        tracker_index: int,
        uploaded: int,
        downloaded: int,
        left: int,
    ) -> list[tuple[bytes, int]]:
        tracker = self._trackers[tracker_index]
        host = tracker.url.hostname
        port = tracker.url.port

        if host is None:
            raise ValueError()
        if port is None:
            raise ValueError()

        try:
            transport, protocol = await self._loop.create_datagram_endpoint(
                udpMessage.DatagramReaderProtocol,
                remote_addr=(host, port),
            )
        except:
            return []

        try:
            if datetime.now().timestamp() > tracker.valid_until:
                message = udpMessage.TrackerConnectRequest()
                packet = message.to_bytes()

                response = await udpMessage.send_message(packet, transport, protocol, 2)
                if len(response) <= 0:
                    return []

                connection_id, valid_until = message.unpack(response)

                self._trackers[tracker_index].connection_id = connection_id
                self._trackers[tracker_index].valid_until= valid_until

                tracker = self._trackers[tracker_index]

            message = udpMessage.TrackerAnnounceRequest(
                tracker.connection_id,
                self._info_hash,
                self._peer_id,
                downloaded,
                uploaded,
                left,
                udpMessage.TrackerAnnnounceEvent.NONE
            )
            packet = message.to_bytes()

            response = await udpMessage.send_message(packet, transport, protocol, 2)
            if len(response) <= 0:
                return []

            return message.unpack(response)
        finally:
            transport.close()
        return []
