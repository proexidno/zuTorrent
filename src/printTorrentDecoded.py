from typing import cast
import utils
from bencodeTypes import *
from math import log2
from datetime import datetime
import os
import urllib.parse
from hashlib import sha1

infoKeys = set()
fileTreeArray = []

for dirpath, _, filenames in os.walk("torrents/"):
    for filename in filenames:
        with open(f"{dirpath}/{filename}", "rb") as f:
            r = f.read()
            torrent: utils.bencodeDictType = cast(
                utils.bencodeDictType, utils.debencode(r)
            )
            print("\n\n\n")
            if b"info" not in torrent.keys():
                print("No info in torrent, skipping")
                continue

            torrent[b"info"] = cast(utils.bencodeDictType, torrent[b"info"])
            print(filename)
            print("Root Name:", torrent[b"info"][b"name"])
            print()

            # debencoding with maxdepth of 1 to get bencoded string of dictionary info
            bencodedInfo = cast(
                bytes,
                cast(utils.bencodeDictType, utils.debencodeDict(r, 0, 1)[0])[b"info"],
            )
            print("BENCODED INFO HASH:", sha1(bencodedInfo).digest())
            print(
                "BENCODED INFO HASH URI:",
                urllib.parse.quote(sha1(bencodedInfo).digest()),
            )
            print()

            infoKeys |= set(torrent[b"info"].keys())
            print("torrent keys:", torrent.keys())

            if b"announce" in torrent.keys():
                print("announce", torrent[b"announce"])
            if b"comment" in torrent.keys():
                print("comment", torrent[b"comment"])
            if b"created by" in torrent.keys():
                print("created by", torrent[b"created by"])
            if b"announce-list" in torrent.keys():
                print("announce-list:", torrent[b"announce-list"])
            if b"url-list" in torrent.keys():
                print("url-list:", torrent[b"url-list"])
            if b"creation date" in torrent.keys():
                torrent[b"creation date"] = cast(
                    utils.bencodeIntType, torrent[b"creation date"]
                )
                print(
                    "creation date:", datetime.fromtimestamp(torrent[b"creation date"])
                )
            print()

            if b"file tree" in torrent[b"info"].keys():
                fileTreeArray.append(
                    tuple([torrent[b"info"][b"name"], tuple(torrent[b"info"].keys())])
                )
                print("File Tree")
                print(torrent[b"info"][b"file tree"])

            torrent[b"info"][b"piece length"] = cast(
                utils.bencodeIntType, torrent[b"info"][b"piece length"]
            )
            torrent[b"info"][b"pieces"] = cast(
                utils.bencodeStrType, torrent[b"info"][b"pieces"]
            )

            print("info:", torrent[b"info"].keys())
            if b"length" in torrent[b"info"].keys():
                torrent[b"info"][b"length"] = cast(
                    utils.bencodeIntType, torrent[b"info"][b"length"]
                )
                print("length:", torrent[b"info"][b"length"])

            elif b"files" in torrent[b"info"].keys():
                torrent[b"info"][b"files"] = cast(
                    utils.bencodeListType, torrent[b"info"][b"files"]
                )
                totalLength = 0

                for i in range(len(torrent[b"info"][b"files"])):
                    currentFile = torrent[b"info"][b"files"][i]
                    currentFile = cast(utils.bencodeDictType, currentFile)

                    currentFile[b"path"] = cast(
                        utils.bencodeListType, currentFile[b"path"]
                    )
                    currentFile[b"length"] = cast(
                        utils.bencodeIntType, currentFile[b"length"]
                    )
                    totalLength += currentFile[b"length"]

                    if len(currentFile[b"path"]) == 0:
                        raise Exception("List of length 0 is an error case")

                print("files length:", len(torrent[b"info"][b"files"]))
                # print("files:", torrent[b"info"][b"files"])
                print("length:", totalLength)

            print()
            if b"file-duration" in torrent[b"info"].keys():
                print("file-duration:", torrent[b"info"][b"file-duration"])

            if b"file-media" in torrent[b"info"].keys():
                print("file-media:", torrent[b"info"][b"file-media"])

            if b"profiles" in torrent[b"info"].keys():
                print("profiles:", torrent[b"info"][b"profiles"])

            print("log of piece length:", log2(torrent[b"info"][b"piece length"]))
            print("pieces count:", len(torrent[b"info"][b"pieces"]) / 20)
            print("Raw:", torrent[b"info"][b"pieces"][:20])
            print(urllib.parse.quote(torrent[b"info"][b"pieces"][:20]))
            print("0x" + torrent[b"info"][b"pieces"][:20].hex())
            print("0x" + torrent[b"info"][b"pieces"][20:40].hex())

print(infoKeys)
for i in fileTreeArray:
    print(i)
