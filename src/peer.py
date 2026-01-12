from asyncio import DatagramTransport
import asyncio
from udpMessage import DatagramReaderProtocol
import udpMessage


class Peer:
    _healthy: bool

    _am_chocking: bool
    _am_interested: bool
    _peer_choking: bool
    _peer_interested: bool
    _addr: str
    _port: int
    _transport: DatagramTransport
    _protocol: DatagramReaderProtocol

    def __init__(self, addr: str, port: int) -> None:
        self._loop = asyncio.get_event_loop()

        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        self._addr = addr
        self._port = port

        try:
            pass
        except:
            pass

    def __hash__(self) -> int:
        return hash(self._addr + str(self._port))

    async def connect(self) -> None:
        self._healthy = True
        try:
            self._transport, self._protocol = await self._loop.create_datagram_endpoint(DatagramReaderProtocol, remote_addr=(self._addr, self._port))
        except Exception as e:
            print(e)

    async def reconnect(self):
        if self._healthy:
            return
        await self.connect()
