import utils

print(utils.bencodeList([1, 2, "aboba", b"aboba", {"aboba": "aboba2"}]))

print(
    utils.bencodeDict(
        {
            "abobф1": [1, 2, "aboba", b"aboba", {"aboba": "aboba2"}],
            "aboba2": "aboba",
            "aboba0": 2,
        }
    )
)
