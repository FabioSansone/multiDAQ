import zmq
from typing import Optional
import time
import threading
import queue

from client.utils.logger import get_logger
from client.core.client_runtime import ClientRunTime
from common.message_handler import (
    MessageHandler,
    ProtocolMessage,
    MessageStatus,
    MessageType,
    Channel,
)
from common.constants import ACQUISITION_MODES
from client.communication.client_command_map import COMMAND_MAP

from client.communication.connection_monitor import ConnectionMonitor


MAX_RETRIES = 10
# After a rejection (MAC not in the registry of the server) do not hammer the server
REJECTED_RETRY_DELAY_S = 30.0


class ControlPlaneManager:
    def __init__(self, context: zmq.Context, runtime: ClientRunTime,) -> None:

        self.plane_name = "control"

        self.context = context
        self.socket: Optional[zmq.Socket] = None
        self.recv_poller = zmq.Poller()
        self.server_endpoint: Optional[str] = None

        self.runtime = runtime
        self.server_ip = runtime.server_ip
        self.identity = runtime.identity
        self.rejected_by_server = False

        self.stop_listening = threading.Event()
        self.incoming_queue = queue.Queue()
        self.outgoing_queue = queue.Queue()
        self.listener_thread: Optional[threading.Thread] = None
        self.reconnect_requested = threading.Event()

        self.command_map = COMMAND_MAP

        self.message_handler = MessageHandler(
            logger=get_logger("message_handler")
        )

        self.hv_warning_thread: Optional[threading.Thread] = None

        self.socket_monitor: ConnectionMonitor | None = None

        self.logger = get_logger("control_manager")
        self.logger.info("ZMQ Control Client Manager initialized")

    def start_connection(self, port: int) -> bool:
        """Start a ZMQ connection with ROUTER server (ROUTER - DEALER)."""

        if self.socket is not None:
            try:
                self.recv_poller.unregister(self.socket)
            except KeyError:
                pass

            self.socket.setsockopt(zmq.LINGER, 0)
            self.socket.close()
            self.socket = None
            self.server_endpoint = None

        try:
            server_address = f"tcp://{self.server_ip}:{port}"

            self.socket = self.context.socket(zmq.DEALER)

            routing_identity = self.runtime.zmq_identity()
            identity_bytes = routing_identity.encode("utf-8")

            self.logger.info(f"Using ZMQ identity: {routing_identity}")

            self.socket.setsockopt(zmq.LINGER, 0)
            self.socket.setsockopt(zmq.IDENTITY, identity_bytes)
            self.socket.setsockopt(zmq.HEARTBEAT_IVL, 30000)
            self.socket.setsockopt(zmq.HEARTBEAT_TIMEOUT, 60000)
            self.socket.setsockopt(zmq.HEARTBEAT_TTL, 60000)

            self.socket.connect(server_address)
            self.recv_poller.register(self.socket, zmq.POLLIN)
            self.server_endpoint = server_address

            return True

        except zmq.ZMQError as e:
            self.socket = None
            self.server_endpoint = None
            self.logger.error(
                f"ZMQ Exception: failed to connect socket on port {port}: "
                f"{e} with server: {server_address}"
            )
            return False

        except Exception as e:
            self.socket = None
            self.server_endpoint = None
            self.logger.error(
                f"Generic Exception: failed to connect socket on port {port}: "
                f"{e} with server: {server_address}"
            )
            return False

    def receive_message(
        self,
        timeout_ms: int,
    ) -> tuple[Optional[ProtocolMessage], str]:
        """
        Receive one message from the DEALER socket.

        Returns:
            (message, reason)
        """

        if self.socket is None:
            self.logger.error("Cannot receive message: client socket not initialized")
            return None, "client socket not initialized"

        try:
            deadline = time.monotonic() + timeout_ms / 1000

            while True:
                socks = dict(self.recv_poller.poll(timeout=max(0, int((deadline - time.monotonic()) * 1000))))

                if self.socket not in socks:
                    return None, "timeout elapsed"

                raw_message = self.socket.recv()

                if raw_message:
                    break

                # An empty message is the liveness probe of the server: nothing to do, keep waiting
                self.logger.debug("Liveness probe received from the server")


            message, reason = self.message_handler.deserialize(raw_message)

            if message is None:
                self.logger.error(
                    f"Failed to deserialize message from server: {reason}"
                )
                return None, reason

            self.logger.debug(
                f"Received message from server: "
                f"type={message.msg_type.value}, request_id={message.request_id}"
            )

            return message, "ok"

        except zmq.ZMQError as e:
            self.logger.error(f"ZMQ error while receiving message: {e}")
            return None, f"zmq error: {e}"

        except Exception as e:
            self.logger.error(f"Unexpected error while receiving message: {e}")
            return None, f"unexpected error: {e}"

    def send_message(self, message: ProtocolMessage) -> bool:
        """
        Send a ProtocolMessage to the server via DEALER socket.
        """

        if self.socket is None:
            self.logger.error("Cannot send message: client socket not initialized")
            return False

        if self.listener_thread is not None and self.listener_thread.is_alive():
            if threading.current_thread() != self.listener_thread:
                self.logger.error("send_message called outside IO thread")
                return False

        try:
            message_raw = self.message_handler.serialize(message)

            if not message_raw:
                self.logger.error(
                    f"Serialization failed for message "
                    f"with request_id={message.request_id}"
                )
                return False

            self.socket.send(message_raw)

            self.logger.debug(
                f"Sent message to server: "
                f"type={message.msg_type.value}, request_id={message.request_id}"
            )

            return True

        except zmq.ZMQError as e:
            self.logger.error(f"ZMQ error while sending message to server: {e}")
            return False

        except Exception as e:
            self.logger.error(f"Unexpected error while sending message to server: {e}")
            return False

    def _drain_stale_messages(self) -> int:
        """Discard the messages already received before a new hello (answers to earlier
        handshake attempts). Returns how many were discarded."""
        dropped = 0
        while True:
            message, _ = self.receive_message(0)
            if message is None:
                break
            dropped += 1

        if dropped:
            self.logger.info(f"Discarded {dropped} message(s) of earlier handshake attempts")

        return dropped

    def _receive_handshake_reply(self, expected_in_reply_to: str, timeout_ms: int) -> tuple[Optional[ProtocolMessage], str]:
        """Next message answering expected_in_reply_to, within timeout_ms. Handshake messages
        answering an earlier attempt are skipped instead of failing this attempt: otherwise the
        client stays one answer behind the server for ever."""
        deadline = time.monotonic() + timeout_ms / 1000

        while True:
            remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
            message, reason = self.receive_message(remaining_ms)

            if message is None:
                return None, reason

            if message.msg_type == MessageType.HANDSHAKE and message.in_reply_to != expected_in_reply_to:
                self.logger.debug(
                    f"Ignoring handshake {message.phase!r} answering an earlier attempt "
                    f"({message.in_reply_to})"
                )
                continue

            return message, reason

    def handshake_core(self, timeout_ms: int = 20000) -> bool:
        if self.socket is None:
            self.logger.error(
                "Communication not yet established. Cannot perform handshake."
            )
            return False

        ping_message = self.message_handler.create_handshake(
            phase="hello",
            payload={"message": "Ping"},
            sender="client",
            status=MessageStatus.OK,
        )

        # Whatever is already waiting can only answer earlier attempts: the hellos sent while the
        # server was not listening reach it all together and it answers each of them
        self._drain_stale_messages()

        if not self.send_message(message=ping_message):
            self.logger.error("Failed to send Ping response")
            return False

        message, reason = self._receive_handshake_reply(ping_message.request_id, timeout_ms)

        if message is None:
            self.logger.error(
                f"Handshake failed while waiting for server alive: {reason}"
            )
            return False

        if message.msg_type != MessageType.HANDSHAKE:
            self.logger.error(
                f"Unexpected message type during handshake from server "
                f"{self.server_endpoint}: {message.msg_type}"
            )
            return False

        if message.phase != "hello_ack":
            self.logger.error(
                f"Unexpected handshake phase from server "
                f"{self.server_endpoint}: {message.phase}"
            )
            return False

        if message.payload.get("message") != "Alive":
            self.logger.error(
                f"Unexpected handshake payload from server "
                f"{self.server_endpoint}: {message.payload}"
            )
            return False

        if message.in_reply_to != ping_message.request_id:
            self.logger.error(
                f"Alive message does not match expected Ping request: "
                f"{message.in_reply_to} != {ping_message.request_id}"
            )
            return False

        ready_message = self.message_handler.create_handshake(
            phase="ready",
            payload={"message": "Ready"},
            in_reply_to=message.request_id,
            sender="client",
            status=MessageStatus.OK,
        )

        if not self.send_message(message=ready_message):
            self.logger.error("Failed to send Ready response")
            return False

        message, reason = self._receive_handshake_reply(ready_message.request_id, timeout_ms)

        if message is None:
            self.logger.error(
                f"Handshake failed while waiting for server startup: {reason}"
            )
            return False

        if message.msg_type != MessageType.HANDSHAKE:
            self.logger.error(
                f"Unexpected message type during handshake from server "
                f"{self.server_endpoint}: {message.msg_type}"
            )
            return False

        if message.phase != "startup":
            self.logger.error(
                f"Unexpected handshake phase from server "
                f"{self.server_endpoint}: {message.phase}"
            )
            return False

        if message.payload.get("message") != "Startup":
            self.logger.error(
                f"Unexpected handshake payload from server "
                f"{self.server_endpoint}: {message.payload}"
            )
            return False

        if message.in_reply_to != ready_message.request_id:
            self.logger.error(
                f"Startup message does not match expected Ready request: "
                f"{message.in_reply_to} != {ready_message.request_id}"
            )
            return False

        acq_mode = message.payload.get("acq_mode")

        if acq_mode not in ACQUISITION_MODES:
            self.logger.error(f"Invalid acquisition mode received: {acq_mode}")
            return False

        self.runtime.set_acquisition_mode(
            acq_mode=acq_mode,
            acq_info=None,
            start_thr=None,
        )

        try:
            identity_payload = self.identity.to_dict_identity()
        except Exception as e:
            self.logger.error(f"Cannot build client identity payload: {e}")
            return False

        identity_message = self.message_handler.create_handshake(
            phase="startup_ack",
            payload={
                "message": "Identity",
                "identity": identity_payload,
            },
            in_reply_to=message.request_id,
            sender="client",
            status=MessageStatus.OK,
        )

        if not self.send_message(identity_message):
            self.logger.error("Failed to send client identity to server")
            return False
        
        message, reason = self._receive_handshake_reply(identity_message.request_id, timeout_ms)
        
        if message is None:
            self.logger.error(
                f"Handshake failed while waiting for server end: {reason}"
            )
            return False

        if message.msg_type != MessageType.HANDSHAKE:
            self.logger.error(
                f"Unexpected message type during handshake from server "
                f"{self.server_endpoint}: {message.msg_type}"
            )
            return False

        if message.phase != "end":
            self.logger.error(
                f"Unexpected handshake phase from server "
                f"{self.server_endpoint}: {message.phase}"
            )
            return False

        if message.status == MessageStatus.REJECTED or message.payload.get("message") == "Rejected":
            self.rejected_by_server = True
            self.logger.error(
                f"Server {self.server_endpoint} rejected this client "
                f"(MAC {self.identity.mac}): {message.payload.get('reason', 'no reason given')}"
            )
            return False

        if message.payload.get("message") != "End":
            self.logger.error(
                f"Unexpected handshake payload from server "
                f"{self.server_endpoint}: {message.payload}"
            )
            return False

        if message.in_reply_to != identity_message.request_id:
            self.logger.error(
                f"End message does not match expected Identity request: "
                f"{message.in_reply_to} != {identity_message.request_id}"
            )
            return False
        
        mac_to_id = message.payload.get("mac_client_id")
        if mac_to_id is None:
            self.logger.error(
                f"Missing mac_client_id in handshake End payload: {message.payload}"
            )
            return False
        try:
            self.identity.set_from_server(message.payload.get("identity") or {})
        except ValueError as e:
            self.logger.error(f"Invalid identity in handshake End payload: {e}")
            return False

        self.runtime.set_mac_to_id(mac_to_id=mac_to_id)
        
        conclusion_message = self.message_handler.create_handshake(
            phase="end",
            payload={
                "message": "Conclusion_ack",
            },
            in_reply_to=message.request_id,
            sender="client",
            status=MessageStatus.OK,
        )

        if not self.send_message(conclusion_message):
            self.logger.error("Failed to send client identity to server")
            return False

        

        self.logger.info(
            f"Handshake completed successfully with server {self.server_endpoint}. "
            f"Acquisition mode: {self.runtime.acq_mode}, "
            f"identity: {self.identity.multipmt_id}/{self.identity.batch_id} "
            f"(MAC {self.identity.mac}, host {self.identity.hostname})"
        )

        return True

    def handshake(
        self,
        timeout_ms: int = 20000,
        retry_delay_s: float = 1.0,
        max_retries: Optional[int] = MAX_RETRIES,
    ) -> bool:
        """
        Attempt the control-plane handshake repeatedly.

        If max_retries is None, retry indefinitely.
        """

        if self.socket is None:
            self.logger.error("Cannot start handshake: control socket not initialized")
            return False

        attempt = 0

        while max_retries is None or attempt < max_retries:
            attempt += 1

            if max_retries is None:
                self.logger.info(
                    f"Handshake attempt {attempt} (retrying until success)"
                )
            else:
                self.logger.info(f"Handshake attempt {attempt}/{max_retries}")

            self.rejected_by_server = False
            if self.handshake_core(timeout_ms=timeout_ms):
                # return self.runtime.acquisition_service.apply_acquisition_mode(
                #     new_mode=self.runtime.acq_mode,
                #     acq_info=self.runtime.acq_info,
                #     pe_thr=self.runtime.start_thr,
                # )
                return True

            if self.rejected_by_server:
                self.logger.warning(
                    f"Rejected by the server: retrying in {REJECTED_RETRY_DELAY_S:.0f} s "
                    "(the server reads its multiPMT registry again when it changes)"
                )
                time.sleep(REJECTED_RETRY_DELAY_S)
            else:
                self.logger.warning("Handshake attempt failed, retrying...")
                time.sleep(retry_delay_s)

        self.logger.error("Handshake failed after maximum number of attempts")
        return False

    def queue_message(self, message: ProtocolMessage) -> None:
        self.outgoing_queue.put(message)

    def _control_io_loop(self) -> None:
        """
        Owns the control socket after the handshake.
        Receives messages and sends queued outgoing messages.
        """

        while not self.stop_listening.is_set():

            message, reason = self.receive_message(timeout_ms=100)

            if message is not None:
                self.incoming_queue.put((message, reason))

            elif reason != "timeout elapsed":
                self.logger.warning(f"Receive problem: {reason}")

            while True:
                try:
                    outgoing_message = self.outgoing_queue.get_nowait()
                except queue.Empty:
                    break

                if not self.send_message(outgoing_message):
                    self.logger.error(
                        f"Failed to send queued message: "
                        f"request_id={outgoing_message.request_id}"
                    )

    def _hv_warning_loop(self) -> None:
        while not self.stop_listening.is_set():

            if self.runtime.hv_service is None:
                time.sleep(0.5)
                continue

            try:
                warning = self.runtime.hv_service.warning_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            event_message = self.message_handler.create_event(
                channel=Channel.HV,
                payload=warning,
                sender="client",
                status=MessageStatus.ERROR,
            )

            self.queue_message(event_message)

    def start_listener(self) -> bool:

        if self.socket is None:
            self.logger.error("Cannot start listener: socket not initialized")
            return False

        if self.listener_thread and self.listener_thread.is_alive():
            self.logger.warning("Control listener already running")
            return True

        self.stop_listening.clear()

        self.listener_thread = threading.Thread(
            target=self._control_io_loop,
            daemon=True,
        )
        self.listener_thread.start()

        if self.hv_warning_thread is None or not self.hv_warning_thread.is_alive():
            self.hv_warning_thread = threading.Thread(
                target=self._hv_warning_loop,
                daemon=True,
            )
            self.hv_warning_thread.start()

        if self.socket_monitor is None:
            self.socket_monitor = ConnectionMonitor(socket=self.socket, name="control", on_disconnected=self.disconnect_client)
            self.socket_monitor.start()
    
        
        self.logger.info("Control listener started")
        return True

    def stop_listener(self) -> None:
        self.stop_listening.set()

        if self.listener_thread and self.listener_thread.is_alive():
            self.listener_thread.join(timeout=2.0)

        if self.hv_warning_thread and self.hv_warning_thread.is_alive():
            self.hv_warning_thread.join(timeout=2.0)

        if self.socket_monitor:
            self.socket_monitor.stop()
            self.socket_monitor = None

        self.logger.info("Control listener stopped")

    def handle_commands(self) -> None:
        """
        Main command dispatcher.
        Reads messages from incoming_queue and handles server commands.
        """

        while not self.stop_listening.is_set():
            try:
                message, reason = self.incoming_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            if message is None:
                self.logger.warning(f"Invalid queued message: {reason}")
                continue

            if message.msg_type != MessageType.COMMAND:
                self.logger.warning(
                    f"Unexpected message type in command handler: {message.msg_type}"
                )
                continue

            handler = self.command_map.get(message.command)

            if handler is None:
                self.logger.warning(f"Unknown command: {message.command}")
                continue

            try:
                handler(self, message)
            except Exception as e:
                self.logger.error(f"Error handling command {message.command}: {e}")

    def clear_queues(self) -> None:
        while not self.incoming_queue.empty():
            try:
                self.incoming_queue.get_nowait()
            except queue.Empty:
                break

        while not self.outgoing_queue.empty():
            try:
                self.outgoing_queue.get_nowait()
            except queue.Empty:
                break

    def close_connection(self) -> None:
        """Close only the current control socket connection."""

        self.stop_listener()
        

        if self.socket is not None:
            try:
                self.recv_poller.unregister(self.socket)
            except Exception:
                pass

            try:
                self.socket.setsockopt(zmq.LINGER, 0)
                self.socket.close()
            except Exception as e:
                self.logger.warning(f"Error while closing socket: {e}")
            finally:
                self.socket = None
                self.server_endpoint = None

        self.logger.info("Control connection closed")

    def close(self) -> None:
        self.close_connection()
        self.logger.info("ControlPlaneManager closed")


    def disconnect_client(self,) -> None:
        self.logger.error("Control connection lost: entering safe state")
        self.stop_listening.set() 
        self._disconnect_thread = threading.Thread(target=self._safe_state_then_reconnect, daemon=True)
        self._disconnect_thread.start()


    def wait_disconnect_handling(self, timeout_s: float = 60.0) -> None:
        """Wait for the safe state started by a lost control connection, which ends by
        requesting a reconnect. Called by the main loop before it clears the requests of the
        previous session: a request arriving after the clear would end the next session as
        soon as it is established (the server then sees the client lost during its startup
        configuration)."""
        thread = getattr(self, "_disconnect_thread", None)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            self.logger.info("Waiting for the safe state of the lost connection before reconnecting")
            thread.join(timeout=timeout_s)

    def _safe_state_then_reconnect(self) -> None:
        try:
            self.runtime.enter_safe_state()
        except Exception:
            self.logger.exception("Safe state failed")
        self.reconnect_requested.set()