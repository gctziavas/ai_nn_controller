# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""How east-west messages travel between AICs.

A message is a ``urn:ai-nnc:envelope:1`` envelope on a topic, sent as the frame
``{topic};{envelope JSON}``, as on the node broker. Topics are ``to.<aic>``,
``status.<aic>`` and ``event.<aic>``.

``ZmqBus`` is one AIC's Inter-AI broker: a PUB socket its peers subscribe to,
and a SUB socket on its peers' PUB sockets. ``LocalBus`` carries the messages
of several AICs within one process, for tests.

A subscription matches by prefix, as ZeroMQ's does, against ``{topic};``. So
``"to.a;"`` matches only ``to.a``, and ``"status."`` matches every AIC's status.
"""

from __future__ import annotations

import json
import re
import threading
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import zmq

from ..observability import structured_log

Message = Dict[str, Any]
Receiver = Callable[[str, Message], None]

POLL_MS = 100  # how often the listening thread looks for a stop

_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def check_name(name: str) -> str:
    """Return ``name`` if it can be an AIC's name in a topic, else raise ValueError.

    Letters, digits, ``_`` and ``-`` only: no ``.`` or ``;``, which delimit topics.
    """
    if not isinstance(name, str) or not _NAME.match(name):
        raise ValueError(f"not a valid AIC name for east-west: {name!r}")
    return name


def encode_frame(topic: str, message: Message) -> str:
    return f"{topic};{json.dumps(message, default=str)}"


def decode_frame(frame: str) -> Tuple[str, Message]:
    """Split a frame into its topic and message. ValueError if it isn't one."""
    topic, separator, body = frame.partition(";")
    if not separator:
        raise ValueError("no ';' after the topic")
    message = json.loads(body)
    if not isinstance(message, dict):
        raise ValueError("the message is not a JSON object")
    return topic, message


def _matches(topic: str, prefixes: List[str]) -> bool:
    frame = topic + ";"
    return any(frame.startswith(prefix) for prefix in prefixes)


class Bus:
    """Carries messages between AICs."""

    def subscribe(self, prefixes: Iterable[str], receiver: Receiver) -> None:
        """Hand ``receiver(topic, message)`` every message whose ``{topic};`` starts
        with one of ``prefixes``. It runs on the bus's thread, so it must return quickly."""
        raise NotImplementedError

    def publish(self, topic: str, message: Message) -> None:
        raise NotImplementedError

    def start(self) -> None:
        """Start delivering, once every subscription is made."""

    def close(self) -> None:
        """Stop delivering and free what the bus holds."""


class LocalBus(Bus):
    """The AICs of one process on one bus, for tests.

    A message reaches its subscribers at once, in the publisher's thread, after a
    trip through JSON as over the network. ``drop(topic, message)``, if set, loses
    the messages it returns True for.
    """

    def __init__(self) -> None:
        self._receivers: List[Tuple[List[str], Receiver]] = []
        self.drop: Optional[Callable[[str, Message], bool]] = None

    def subscribe(self, prefixes, receiver):
        self._receivers.append((list(prefixes), receiver))

    def publish(self, topic, message):
        if self.drop is not None and self.drop(topic, message):
            return
        delivered = decode_frame(encode_frame(topic, message))[1]
        for prefixes, receiver in list(self._receivers):
            if _matches(topic, prefixes):
                receiver(topic, json.loads(json.dumps(delivered)))


class ZmqBus(Bus):
    """One AIC's Inter-AI broker over ZeroMQ.

    ``pub`` is where it binds the PUB socket its peers subscribe to, such as
    ``tcp://*:6564`` (``tcp://127.0.0.1:*`` picks a free port; see ``pub_address``).
    ``peers`` are the addresses of its peers' PUB sockets; ``connect`` adds more.
    """

    def __init__(self, pub: str, peers: Iterable[str] = ()) -> None:
        self._context = zmq.Context()
        self._pub = self._context.socket(zmq.PUB)
        self._pub.setsockopt(zmq.LINGER, 0)
        self._sub = self._context.socket(zmq.SUB)
        self._sub.setsockopt(zmq.LINGER, 0)
        try:
            self._pub.bind(pub)
        except zmq.ZMQError:
            self._context.destroy(linger=0)
            raise
        self.pub_address = self._pub.getsockopt_string(zmq.LAST_ENDPOINT)
        self._receivers: List[Tuple[List[str], Receiver]] = []
        self._pub_lock = threading.Lock()  # a ZeroMQ socket serves one thread at a time
        self._sub_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        for address in peers:
            self.connect(address)

    def connect(self, address: str) -> None:
        """Subscribe to one more peer's PUB socket."""
        with self._sub_lock:
            self._sub.connect(address)

    def subscribe(self, prefixes, receiver):
        prefixes = list(prefixes)
        with self._sub_lock:
            for prefix in prefixes:
                self._sub.setsockopt_string(zmq.SUBSCRIBE, prefix)
        self._receivers.append((prefixes, receiver))

    def publish(self, topic, message):
        frame = encode_frame(topic, message)
        with self._pub_lock:
            if not self._stop.is_set():
                self._pub.send_string(frame)

    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._listen, name="east-west-listen", daemon=True
            )
            self._thread.start()

    def close(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        with self._pub_lock, self._sub_lock:
            self._context.destroy(linger=0)

    def _listen(self) -> None:
        poller = zmq.Poller()
        poller.register(self._sub, zmq.POLLIN)
        while not self._stop.is_set():
            with self._sub_lock:
                if not poller.poll(POLL_MS):
                    continue
                raw = self._sub.recv_string()
            try:
                topic, message = decode_frame(raw)
            except ValueError as error:
                structured_log("ew_frame_invalid", level="WARN", error=str(error))
                continue
            for prefixes, receiver in list(self._receivers):
                if _matches(topic, prefixes):
                    try:
                        receiver(topic, message)
                    except Exception as error:  # keep listening
                        structured_log(
                            "ew_receiver_failed", level="ERROR", topic=topic, error=repr(error)
                        )
