from asyncio import Semaphore
from typing import Coroutine, Any, Dict, List
from bencodeTypes import *


def format_bytes(bytes_val):
    if bytes_val == 0:
        return "0 KiB"
    units = ["KiB", "MiB", "GiB", "TiB"]
    size = bytes_val
    unit_index = -1
    size /= 1024
    while size >= 1024 and unit_index < len(units) - 2:
        size /= 1024
        unit_index += 1
    unit = units[unit_index + 1] if unit_index >= -1 else "KiB"
    if size >= 100:
        return f"{size:.1f} {unit}"
    if size >= 10:
        return f"{size:.2f} {unit}"
    return f"{size:.3f} {unit}"


async def run_with_semaphore(semaphore: Semaphore, task: Coroutine[Any, Any, Any]):
    async with semaphore:
        return await task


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


allowedStarts = {
    ord("0"),
    ord("1"),
    ord("2"),
    ord("3"),
    ord("4"),
    ord("5"),
    ord("6"),
    ord("7"),
    ord("8"),
    ord("9"),
    ord("l"),
    ord("d"),
    ord("i"),
}


def debencode(inp: bytes, maxdepth: int = 100) -> bencodeType:
    if len(inp) <= 0 or inp[0] not in allowedStarts:
        raise UnicodeDecodeError("bencode", inp, 0, 1, "Invalid bencode string")
    res = None

    if inp[0] == ord("d"):
        res, end = debencodeDict(inp, 0, maxdepth)
    elif inp[0] == ord("l"):
        res, end = debencodeList(inp, 0, maxdepth)
    elif inp[0] == ord("i"):
        res, end = debencodeInt(inp, 0)
    else:
        res, end = debencodeString(inp, 0)

    if len(inp) < end:
        # TODO: raise exception if end is too far
        pass

    return res


def debencodeStackSearchNext(inp: bytes, start: int) -> int:
    """Gets bytes of inp and index of start of list or dict
    Returns index of element after the end(character e) of the list or dict"""
    stack = []
    i = start + 1
    while i < len(inp):
        if inp[i] == ord(b"e"):
            i += 1
            if len(stack) > 0:
                stack.pop()
            else:
                return i
        if inp[i] == ord(b"d"):
            stack.append(b"d")
            i += 1
        elif inp[i] == ord(b"l"):
            stack.append(b"l")
            i += 1
        elif inp[i] in range(ord(b"0"), ord(b"9") + 1):
            stringStart, stringLength = getBencodeStringLength(inp, i)
            i = stringStart + stringLength
        elif inp[i] == ord(b"i"):
            intStart = i
            while i < len(inp) and inp[i] != ord(b"e"):
                i += 1
            if inp[i] != ord(b"e"):
                raise UnicodeDecodeError(
                    "bencode",
                    inp,
                    intStart,
                    i,
                    "Invalid bencode string integer encoding",
                )
            i += 1
    raise UnicodeDecodeError(
        "bencode", inp, start, i, "Didnt find close character for dict or list"
    )


def debencodeDict(
    inp: bytes, start: int, maxdepth: int = 100
) -> tuple[Dict[bytes, bencodeType] | bytes, int]:
    if maxdepth <= 0:
        end = debencodeStackSearchNext(inp, start)
        return inp[start:end], end

    res = {}
    if inp[start] != ord("d"):
        raise UnicodeDecodeError(
            "bencode", inp, start, start, "Bencode list decoding error, expected l"
        )
    currIndex = start + 1

    while len(inp) > currIndex and inp[currIndex] != ord("e"):
        reskey, end = debencodeString(inp, currIndex)
        if len(inp) <= end:
            raise UnicodeDecodeError(
                "bencode",
                inp,
                start,
                start,
                "Bencode expected value after key, got end",
            )
        currIndex = end

        if inp[currIndex] == ord("d"):
            subres, end = debencodeDict(inp, currIndex, maxdepth - 1)
        elif inp[currIndex] == ord("l"):
            subres, end = debencodeList(inp, currIndex, maxdepth - 1)
        elif inp[currIndex] == ord("i"):
            subres, end = debencodeInt(inp, currIndex)
        else:
            subres, end = debencodeString(inp, currIndex)

        res[reskey] = subres
        currIndex = end

    if inp[currIndex] != ord("e"):
        raise UnicodeDecodeError(
            "bencode", inp, start, currIndex, "Bencode list decoding error, expected e"
        )
    currIndex += 1
    return res, currIndex


def debencodeList(
    inp: bytes, start: int, maxdepth: int = 100
) -> tuple[List[bencodeType] | bytes, int]:
    if maxdepth <= 0:
        end = debencodeStackSearchNext(inp, start)
        return inp[start:end], end

    res = []
    if inp[start] != ord("l"):
        raise UnicodeDecodeError(
            "bencode", inp, start, start, "Bencode list decoding error, expected l"
        )

    currIndex = start + 1
    while len(inp) > currIndex and inp[currIndex] != ord("e"):
        if inp[currIndex] == ord("d"):
            subres, end = debencodeDict(inp, currIndex)
        elif inp[currIndex] == ord("l"):
            subres, end = debencodeList(inp, currIndex)
        elif inp[currIndex] == ord("i"):
            subres, end = debencodeInt(inp, currIndex)
        else:
            subres, end = debencodeString(inp, currIndex)

        res.append(subres)
        currIndex = end

    if inp[currIndex] != ord("e"):
        raise UnicodeDecodeError(
            "bencode", inp, start, currIndex, "Bencode list decoding error, expected e"
        )
    currIndex += 1
    return res, currIndex


def getBencodeStringLength(inp: bytes, start: int) -> tuple[int, int]:
    """Returns 2 elements: length of string and an index of element after colon(:)"""
    lenLength = 0
    while len(inp) > start + lenLength and inp[start + lenLength] in range(
        ord("0"), ord("9") + 1
    ):
        lenLength += 1

    if lenLength <= 0:
        raise UnicodeDecodeError(
            "bencode",
            inp,
            start,
            start + lenLength,
            "Bencode string decode error, expected start of string",
        )

    if inp[start + lenLength] != ord(":"):
        raise UnicodeDecodeError(
            "bencode",
            inp,
            start,
            start + lenLength,
            "Bencode string decode error, expected column after string length",
        )
    return int(inp[start : start + lenLength]), start + lenLength + 1


def debencodeString(inp: bytes, start: int) -> tuple[bytes, int]:
    res = None
    if len(inp) - start < 3:
        raise UnicodeDecodeError(
            "bencode", inp, start, start, "Bencode string is too small"
        )

    stringLength, stringStart = getBencodeStringLength(inp, start)

    res = inp[stringStart : stringStart + stringLength]
    if len(res) < stringLength:
        raise UnicodeDecodeError(
            "bencode",
            inp,
            stringStart,
            stringStart + len(res),
            f"Bencode unexpected end of the string",
        )
    end = stringStart + stringLength

    return res, end


def debencodeInt(inp: bytes, start: int) -> tuple[int, int]:
    """Tuple of 2 elements in return is integer starting at index start
    and index of next character after end of integer"""
    res = None
    if len(inp) - start < 3:
        raise UnicodeDecodeError(
            "bencode", inp, start, start, "Bencode string is too small"
        )
    if inp[start] != ord("i"):
        raise UnicodeDecodeError(
            "bencode", inp, start, start, "Bencode integer decoding error, expected i"
        )
    currIndex = start + 1

    if inp[currIndex] == ord("-"):
        currIndex += 1
    while len(inp) - currIndex > 1 and inp[currIndex] in range(ord("0"), ord("9") + 1):
        currIndex += 1

    if inp[currIndex] != ord("e"):
        raise UnicodeDecodeError(
            "bencode", inp, start, currIndex, "Invalid bencode string integer encoding"
        )

    res = int(inp[start + 1 : currIndex])

    return res, currIndex + 1
