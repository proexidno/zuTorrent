from requests import request
from bencodeTypes import (
    bencodeDictType,
    bencodeStrType,
    bencodeIntType,
    bencodeListType,
)
from utils import debencode
from typing import cast
from hashlib import sha1
from trackerAnnouncer import Announcer

PORT = 6881


class Torrent:

    torrent: bencodeDictType
    length: bencodeIntType
    piece_length: bencodeIntType
    info_hash: bencodeStrType
    peer_id: bencodeStrType
    announce_list: list[list[bytes]] = []
    announcer: Announcer

    def __init__(self, torrentfile: str) -> None:
        """Gets path to a file"""
        with open(torrentfile, "rb") as f:
            r = f.read()
            self.torrent = cast(bencodeDictType, debencode(r))

            bencodedInfo = cast(
                bencodeStrType,
                cast(bencodeDictType, debencode(r, 1))[b"info"],
            )
            self.info_hash = sha1(bencodedInfo).digest()

            if b"announce-list" in self.torrent.keys():
                self.announce_list = cast(
                    list[list[bencodeStrType]], self.torrent[b"announce-list"]
                )
            elif b"announce" in self.torrent.keys():
                announce = cast(bytes, self.torrent[b"announce"])
                self.announce_list = [[announce]]
            else:
                raise Exception("Announce of torrent was not defined")

            self.torrent[b"info"] = cast(bencodeDictType, self.torrent[b"info"])

            length: bencodeIntType = 0
            if b"files" in self.torrent[b"info"].keys():
                self.torrent[b"info"][b"files"] = cast(
                    bencodeListType, self.torrent[b"info"][b"files"]
                )

                for i in range(len(self.torrent[b"info"][b"files"])):
                    currentFile = self.torrent[b"info"][b"files"][i]
                    currentFile = cast(bencodeDictType, currentFile)

                    currentFile[b"length"] = cast(
                        bencodeIntType, currentFile[b"length"]
                    )
                    length += currentFile[b"length"]
            elif b"length" in self.torrent[b"info"].keys():
                length = cast(bencodeIntType, self.torrent[b"info"][b"length"])
            else:
                raise Exception("Length of torrent was not defined")
            self.length = length

            if b"piece length" not in self.torrent[b"info"].keys():
                raise Exception("Piece length of torrent was not defined")

            self.piece_length = cast(
                bencodeIntType, self.torrent[b"info"][b"piece length"]
            )

            self.peer_id = self.generate_peer_id()

    def get_announced_peers(self):
        if self.announcer is None:
            self.announcer = Announcer(self.announce_list)
        self.announcer.refresh_peers()

    def generate_peer_id(self) -> bytes:
        return sha1(self.info_hash + b"zuTorrent").digest()
