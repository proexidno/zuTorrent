from __future__ import annotations
from typing import Union, Dict, List

type bencodeStrType = bytes
type bencodeIntType = int
type bencodeListType = List[bencodeType]
type bencodeDictType = Dict[bytes, bencodeType]
type bencodeType = Union[
    bencodeIntType, bencodeStrType, bencodeListType, bencodeDictType
]
