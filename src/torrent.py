from bencodeTypes import (
    bencodeDictType,
    bencodeStrType,
    bencodeIntType,
    bencodeListType,
)
from globalVars import BLOCK_LENGTH
from utils import debencode
from typing import cast
from math import ceil
from hashlib import sha1
from trackerAnnouncer import Announcer
from dataclasses import dataclass
from pathlib import Path


@dataclass
class torrentFile:
    path: Path
    length: int


class Torrent:

    _length: int
    _piece_length: int
    _info_hash: bytes
    _announce_list: list[list[bytes]] = []
    _announcer: Announcer
    _piece_count: int

    _files: list[torrentFile]

    def __init__(self) -> None:
        pass

    def open(self, torrent_path: Path):
        with open(torrent_path, "rb") as f:
            r = f.read()

            torrent = cast(bencodeDictType, debencode(r))

            bencodedInfo = cast(
                bencodeStrType,
                cast(bencodeDictType, debencode(r, 1))[b"info"],
            )
            self._info_hash = sha1(bencodedInfo).digest()

            if b"announce-list" in torrent.keys():
                self._announce_list = cast(
                    list[list[bencodeStrType]], torrent[b"announce-list"]
                )
            elif b"announce" in torrent.keys():
                announce = cast(bytes, torrent[b"announce"])
                self._announce_list = [[announce]]
            else:
                raise Exception("Announce of torrent was not defined")

            torrent[b"info"] = cast(bencodeDictType, torrent[b"info"])

            self._name = cast(bencodeStrType, torrent[b"info"][b"name"])

            length: bencodeIntType = 0
            if b"files" in torrent[b"info"].keys():
                torrent[b"info"][b"files"] = cast(
                    bencodeListType, torrent[b"info"][b"files"]
                )
                self._files = []

                for i in range(len(torrent[b"info"][b"files"])):
                    currentFile = torrent[b"info"][b"files"][i]
                    currentFile = cast(bencodeDictType, currentFile)

                    currLength = cast(bencodeIntType, currentFile[b"length"])
                    path = b"/".join(cast(list[bencodeStrType], currentFile[b"path"]))

                    self._files.append(
                        torrentFile(Path(path.decode("utf-8")), currLength)
                    )
                    length += currLength
            elif b"length" in torrent[b"info"].keys():
                length = cast(bencodeIntType, torrent[b"info"][b"length"])
                path = self._name
                self._files = [torrentFile(Path(path.decode("utf-8")), length)]
            else:
                raise Exception("Length of torrent was not defined")
            self._length = length

            if b"piece length" not in torrent[b"info"].keys():
                raise Exception("Piece length of torrent was not defined")

            self._piece_length = cast(bencodeIntType, torrent[b"info"][b"piece length"])

            self._piece_count = ceil(self._length / self._piece_length)

            self._last_piece_length = self._length % self._piece_length

            self._last_block_offset = (
                self._last_piece_length // BLOCK_LENGTH
            ) * BLOCK_LENGTH
            self._last_block_length = self._last_piece_length % BLOCK_LENGTH

            self._bitfield_length = ceil(self._piece_count / 8)

            self._pieces = cast(bencodeStrType, torrent[b"info"][b"pieces"])

        def __hash__(self):
            if not self._info_hash:
                return 0
            return hash(self._info_hash)
