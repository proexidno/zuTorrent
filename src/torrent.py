from bencodeTypes import (
    bencodeDictType,
    bencodeStrType,
    bencodeIntType,
    bencodeListType,
)
from utils import debencode
from typing import cast, Optional
from hashlib import sha1
from trackerAnnouncer import Announcer


class Torrent:

    _torrent: Optional[bencodeDictType]
    _length: bencodeIntType
    _piece_length: bencodeIntType
    _info_hash: bencodeStrType
    _peer_id: bencodeStrType
    _announce_list: list[list[bytes]] = []
    _announcer: Announcer

    _uploaded: int
    _downloaded: int

    def __init__(self) -> None:
        self._uploaded = 0
        self._downloaded = 0
        self._torrent = None

    def open(self, path):
        with open(path, "rb") as f:
            r = f.read()

            self._torrent = cast(bencodeDictType, debencode(r))

            bencodedInfo = cast(
                bencodeStrType,
                cast(bencodeDictType, debencode(r, 1))[b"info"],
            )
            self._info_hash = sha1(bencodedInfo).digest()

            if b"announce-list" in self._torrent.keys():
                self._announce_list = cast(
                    list[list[bencodeStrType]], self._torrent[b"announce-list"]
                )
            elif b"announce" in self._torrent.keys():
                announce = cast(bytes, self._torrent[b"announce"])
                self._announce_list = [[announce]]
            else:
                raise Exception("Announce of torrent was not defined")
            # TODO: Start announce loop

            self._torrent[b"info"] = cast(bencodeDictType, self._torrent[b"info"])

            length: bencodeIntType = 0
            if b"files" in self._torrent[b"info"].keys():
                self._torrent[b"info"][b"files"] = cast(
                    bencodeListType, self._torrent[b"info"][b"files"]
                )

                for i in range(len(self._torrent[b"info"][b"files"])):
                    currentFile = self._torrent[b"info"][b"files"][i]
                    currentFile = cast(bencodeDictType, currentFile)

                    currentFile[b"length"] = cast(
                        bencodeIntType, currentFile[b"length"]
                    )
                    length += currentFile[b"length"]
            elif b"length" in self._torrent[b"info"].keys():
                length = cast(bencodeIntType, self._torrent[b"info"][b"length"])
            else:
                raise Exception("Length of torrent was not defined")
            self._length = length

            if b"piece length" not in self._torrent[b"info"].keys():
                raise Exception("Piece length of torrent was not defined")

            self._piece_length = cast(
                bencodeIntType, self._torrent[b"info"][b"piece length"]
            )

            self._peer_id = self.generate_peer_id()

    def generate_peer_id(self) -> bytes:
        if self._torrent is None:
            return b""
        return sha1(self._info_hash + b"zuTorrent").digest()
