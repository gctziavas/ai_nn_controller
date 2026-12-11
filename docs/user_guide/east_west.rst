East-West: Messages Between AICs
================================

Several controllers (AICs) can talk to each other: one asks another to do
something and gets a reply, and each tells the others its status and what
happened. Each controller runs its own Inter-AI broker, a ZeroMQ PUB socket its
peers subscribe to, so no extra container is needed.

East-west is off unless the controller has a name.

Configuration
-------------

.. list-table::
   :header-rows: 1

   * - Setting
     - Argument of ``AicController``
     - Default
   * - ``AIC_EW_NAME``: this AIC's name, as its peers address it (letters,
       digits, ``_`` and ``-``)
     - ``ew_name``
     - none: east-west is off
   * - ``AIC_EW_BIND``: where its broker binds
     - ``ew_bind``
     - ``tcp://*:6564``
   * - ``AIC_EW_PEERS``: the peers' brokers, comma-separated
     - ``ew_peers``
     - none

For example, in Docker Compose:

.. code-block:: yaml

   aic-operator-a:
     environment:
       AIC_EW_NAME: operator-a
       AIC_EW_PEERS: tcp://aic-operator-b:6564,tcp://aic-planner:6564

Asking a Peer
-------------

``cls.peers.request(peer, op, payload)`` returns at once with a
``concurrent.futures.Future``. Its result is the reply: ``{"ok": True, ...}``,
or ``{"ok": False, "reason": ...}`` if the peer refused. It fails with
``NoReply`` if no reply comes within ``timeout`` seconds (5 by default).

In ``process()``, keep the future and look at it on a later cycle.
``cls.peers.call()`` waits for the reply and raises ``Refused`` or
``NoReply``. Use it in a background job, not on the control loop.

.. code-block:: python

   @classmethod
   def process(cls, measurements):
       if cls.pending is None and cls.overloaded(measurements):
           cls.pending = cls.peers.request("operator-a", "admit", {"cell": "corridor", "ues": 2})
       elif cls.pending is not None and cls.pending.done():
           reply, cls.pending = cls.pending.result(), None
           if reply["ok"]:
               cls.hand_over(reply)

A request is sent again until it is answered, and the peer answers a repeat
without handling it twice. Every request carries the ``lineage_id`` of the
decision behind it: within ``bind_context(lineage_id=...)``, or while handling
another request, it carries that one's.

Answering Peers
---------------

A ``@peer_handler`` method answers one operation. It runs on the app's
control-loop thread, as ``on_command_result`` does. It returns the reply's
fields, or raises ``Refused`` to refuse:

.. code-block:: python

   from ai_nn_controller import AicApp, Refused, aic_app, background_job, peer_handler

   @aic_app(name="RanAic")
   class RanAic(AicApp):

       @classmethod
       @peer_handler("admit")
       def admit(cls, peer, payload):
           if cls.held(payload["cell"]):
               raise Refused(f"{payload['cell']} is held by hand")
           return {"lease_s": 30}

       @classmethod
       @peer_handler("enter_off", long=True)
       def enter_off(cls, peer, payload):
           return cls.hand_over_and_mute(payload["radio"])

       @classmethod
       @background_job
       def hand_over_and_mute(cls, radio):
           ...
           return {"depth": "mute"}

For slow work, return a background ``Job`` (or a ``Future``): the reply is its
result, or its ``Refused``. Mark the operation ``long=True`` so the peer is
acknowledged at once and keeps waiting. Each operation is handled by one app
of the controller. An app that isn't running refuses, and stopping it refuses
what it hasn't answered yet; but an app that hasn't been started since its
controller came up doesn't answer at all, so the peer keeps asking (see
Restarts).

Restarts
--------

A request outlives its peer restarting, as long as the peer is back before
the request's ``timeout``: it is sent again until then, and the new peer
answers it once its app is started. Until then the request gets no answer
rather than "stopped".

The new peer doesn't remember what it answered before. An operation it was
handling when it went down is handled again, so make handlers safe to repeat:
check the state they would change (a profile already applied, a fallback
already committed) before changing it. A requester that restarts loses its
pending requests; ask again.

``tests/multi_aic`` plays this with three AICs in Docker
(``AIC_DOCKER_TESTS=1 pytest tests/multi_aic``).

Status and Events
-----------------

``cls.peers.publish_status(payload)`` tells the peers this AIC's status;
publish it periodically, as it isn't sent again. ``cls.peers.status(peer,
max_age=...)`` reads a peer's last status, or None if it is older than
``max_age`` seconds.

``cls.peers.publish_event(kind, payload)`` tells the peers something happened.
An app that defines ``on_peer_event(cls, peer, event)`` receives the peers'
events on its control loop.

Metrics
-------

``aic_ew_messages_total`` (by direction and type), ``aic_ew_requests_total``
and ``aic_ew_request_seconds`` (the requests this AIC sent, by peer, operation
and outcome: ``ok``, ``refused``, ``no_reply``), and ``aic_ew_handled_total``
(the requests it answered, by operation and outcome; ``not_ready`` counts
those left unanswered as the controller came up).
