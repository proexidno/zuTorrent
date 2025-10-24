from typing import Dict, List


def bencodeDict(inp: Dict[str, str | int | List | Dict]) -> bytes:
    res: bytes = b"d"
    byteDict = {}
    for key, val in inp.items():
        byteDict[key.encode("utf-8")] = val

    for key in sorted(byteDict.keys()):
        res += bencodeBytes(key)
        val = byteDict[key]
        if type(val) is int:
            res += bencodeInt(val)
        elif type(val) is str:
            res += bencodeStr(val)
        elif type(val) is bytes:
            res += bencodeBytes(val)
        elif type(val) is list:
            res += bencodeList(val)
        elif type(val) is dict:
            res += bencodeDict(val)
        else:
            raise TypeError(
                f"Bencode expects values of type int, str, bytes, list or dict, got {type(val).__name__} at key {key.decode()}"
            )
    res += b"e"
    return res


def bencodeList(inp: List[int | str | bytes | list | Dict]) -> bytes:
    res = b"l"
    for ind, val in enumerate(inp):
        if type(val) is int:
            res += bencodeInt(val)
        elif type(val) is str:
            res += bencodeStr(val)
        elif type(val) is bytes:
            res += bencodeBytes(val)
        elif type(val) is list:
            res += bencodeList(val)
        elif type(val) is dict:
            res += bencodeDict(val)
        else:
            raise TypeError(
                f"Bencode expects values of type int, str, bytes, list or dict, got {type(val).__name__} at index {ind}"
            )
    res += b"e"
    return res


def bencodeStr(inp: str) -> bytes:
    byteStr: bytes = inp.encode("utf-8")
    res = bencodeBytes(byteStr)
    return res


def bencodeBytes(inp: bytes) -> bytes:
    res: bytes = str(len(inp)).encode("utf-8") + b":" + inp
    return res


def bencodeInt(inp: int) -> bytes:
    res = f"i{inp}e".encode("utf-8")
    return res
