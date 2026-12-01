import zmq
from typing import Optional
import threading
import queue
import time

from client.core.client_runtime import ClientRunTime
from client.communication.client_command_map import COMMAND_MAP
from client.communication.connection_monitor import ConnectionMonitor
from common.message_handler import (
    Channel,
    MessageHandler,
    ProtocolMessage,
    MessageStatus,
    MessageType,
)
from client.utils.logger import get_logger


MAX_RETRIES = 10


class MonitoringPlaneManager:

    def __init__(self, context: zmq.Context, runtime: ClientRunTime) -> None:

        self.plane_name = "monitoring"
        
        self.context = context
        self.socket: Optional[zmq.Socket] = None
        self.recv_poller = zmq.Poller()
        self.mon_endpoint: Optional[str] = None

        self.runtime = runtime
        self.server_ip = runtime.server_ip
        self.identity = runtime.identity

        self.stop_listening = threading.Event()
        self.incoming_queue = queue.Queue()
        self.outgoing_queue = queue.Queue()
        self.listener_thread: Optional[threading.Thread] = None
        self.reconnect_requested = threading.Event()
        self.socket_monitor: ConnectionMonitor | None = None
        
        self.event_thread: Optional[threading.Thread] = None

        self.command_map = COMMAND_MAP

        self.message_handler = MessageHandler(
            logger=get_logger("message_handler")
        )
        
        self.sample_thread: Optional[threading.Thread] = None
        self.latest_samples = {
            Channel.RC: None,
            Channel.HV: None,
            Channel.MAIN: None,
        }
        self.sample_lock = threading.Lock()

        self.port: int | None = None
        self.command_thread: Optional[threading.Thread] = None
        self._recovery_stop = threading.Event()
        # Set only while the whole client is connected (main loop): a plane lost during a full
        # reconnection must not be rebuilt on its own (its hellos would pile up on the server)
        self._recovery_enabled = threading.Event()
        self._recovery_thread: Optional[threading.Thread] = None

        self.logger = get_logger("mon_manager")
        self.logger.info("ZMQ Monitoring Client Manager initialized")

    
    
    
    def _is_time_sync_reply(
        self,
        message: ProtocolMessage,
    ) -> bool:

        if message.msg_type != MessageType.REPLY:
            return False

        if message.channel != Channel.MONITORING:
            return False

        payload = message.payload or {}

        return (
            payload.get("time_sync_protocol_version") == 1
        )
    
    
    def _is_time_sync_probe(
        self,
        message: ProtocolMessage,
    ) -> bool:

        return (
            message.msg_type == MessageType.COMMAND
            and message.channel == Channel.MONITORING
            and message.command == "time_sync_probe"
        )
        
    def start_connection(self, port: int) -> bool:
        self.port = port
        if self.socket is not None:
            try:
                self.recv_poller.unregister(self.socket)
            except KeyError:
                pass

            self.socket.setsockopt(zmq.LINGER, 0)
            self.socket.close()
            self.socket = None
            self.mon_endpoint = None

        try:
            server_address = f"tcp://{self.server_ip}:{port}"

            self.socket = self.context.socket(zmq.DEALER)

            routing_identity = self.runtime.zmq_identity()
            identity_bytes = routing_identity.encode("utf-8")

            self.logger.info(f"Using monitoring ZMQ identity: {routing_identity}")

            self.socket.setsockopt(zmq.LINGER, 0)
            self.socket.setsockopt(zmq.IDENTITY, identity_bytes)
            self.socket.setsockopt(zmq.HEARTBEAT_IVL, 30000)
            self.socket.setsockopt(zmq.HEARTBEAT_TIMEOUT, 60000)
            self.socket.setsockopt(zmq.HEARTBEAT_TTL, 60000)

            self.socket.connect(server_address)
            self.recv_poller.register(self.socket, zmq.POLLIN)
            self.mon_endpoint = server_address

            self.logger.info(
                f"Monitoring client socket connected to {self.mon_endpoint}"
            )
            return True

        except zmq.ZMQError as e:
            self.socket = None
            self.mon_endpoint = None
            self.logger.error(
                f"ZMQ exception: failed to connect monitoring socket on port {port}: "
                f"{e} with server: {server_address}"
            )
            return False

        except Exception as e:
            self.socket = None
            self.mon_endpoint = None
            self.logger.error(
                f"Generic exception: failed to connect monitoring socket on port {port}: "
                f"{e} with server: {server_address}"
            )
            return False

    def receive_message(self, timeout_ms: int) -> tuple[Optional[ProtocolMessage], str, Optional[int],]:

        if self.socket is None:
            self.logger.error("Cannot receive message: monitoring socket not initialized")
            return None, "monitoring socket not initialized", None

        try:
            deadline = time.monotonic() + timeout_ms / 1000

            while True:
                socks = dict(self.recv_poller.poll(timeout=max(0, int((deadline - time.monotonic()) * 1000))))

                if self.socket not in socks:
                    return None, "timeout elapsed", None

                raw_message = self.socket.recv()

                if raw_message:
                    break

                # An empty message is the liveness probe of the server: nothing to do, keep waiting
                self.logger.debug("Liveness probe received from the server")

            client_c2_monotonic_ns = time.monotonic_ns()

            message, reason = self.message_handler.deserialize(raw_message)

            if message is None:
                self.logger.error(
                    f"Failed to deserialize monitoring message from server: {reason}"
                )
                return None, reason, None

            self.logger.debug(
                f"Received monitoring message from server: "
                f"type={message.msg_type.value}, request_id={message.request_id}"
            )

            return message, "ok", client_c2_monotonic_ns

        except zmq.ZMQError as e:
            self.logger.error(f"ZMQ error while receiving monitoring message: {e}")
            return None, f"zmq error: {e}", None

        except Exception as e:
            self.logger.error(f"Unexpected error while receiving monitoring message: {e}")
            return None, f"unexpected error: {e}", None

    def send_message(self, message: ProtocolMessage) -> bool:
                
        if self.socket is None:
            self.logger.error("Cannot send message: monitoring socket not initialized")
            return False

        if self.listener_thread is not None and self.listener_thread.is_alive():
            if threading.current_thread() != self.listener_thread:
                self.logger.error("send_message called outside monitoring IO thread")
                return False
        

        try:
            if self._is_time_sync_reply(message=message):
                c3_client_monotonic_ns = time.monotonic_ns()
                message.payload["client_send_monotonic_ns"] = c3_client_monotonic_ns
            message_raw = self.message_handler.serialize(message)

            if not message_raw:
                self.logger.error(
                    f"Serialization failed for monitoring message "
                    f"with request_id={message.request_id}"
                )
                return False
            
                
            self.socket.send(message_raw)

            self.logger.debug(
                f"Sent monitoring message to server: "
                f"type={message.msg_type.value}, request_id={message.request_id}"
            )

            return True

        except zmq.ZMQError as e:
            self.logger.error(f"ZMQ error while sending monitoring message to server: {e}")
            return False

        except Exception as e:
            self.logger.error(
                f"Unexpected error while sending monitoring message to server: {e}"
            )
            return False

    def handshake_core(self, timeout_ms: int = 20000) -> bool:
        if self.socket is None:
            self.logger.error(
                "Communication not yet established. Cannot perform monitoring handshake."
            )
            return False

        mon_hello_message = self.message_handler.create_handshake(
            phase="monitoring_hello",
            payload={"message": "Mon_hello"},
            sender="client",
            status=MessageStatus.OK,
        )

        if not self.send_message(message=mon_hello_message):
            self.logger.error("Failed to send monitoring hello message")
            return False

        deadline = time.monotonic() + timeout_ms / 1000

        while True:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            message, reason, _ = self.receive_message(max(remaining_ms, 0))

            if message is None:
                self.logger.error(
                    f"Monitoring handshake failed while waiting for server monitoring ready: {reason}"
                )
                return False

            # The ready of an earlier attempt that the server answered late: it is not for this hello
            if (
                message.msg_type == MessageType.HANDSHAKE
                and message.phase == "monitoring_ready"
                and message.in_reply_to != mon_hello_message.request_id
            ):
                self.logger.warning("Ignoring the monitoring ready of an earlier hello")
                continue

            break

        if message.msg_type != MessageType.HANDSHAKE:
            self.logger.error(
                f"Unexpected message type during monitoring handshake from server "
                f"{self.mon_endpoint}: {message.msg_type}"
            )
            return False

        if message.phase != "monitoring_ready":
            self.logger.error(
                f"Unexpected monitoring handshake phase from server "
                f"{self.mon_endpoint}: {message.phase}"
            )
            return False

        if message.payload.get("message") != "Mon_alive":
            self.logger.error(
                f"Unexpected monitoring handshake payload from server "
                f"{self.mon_endpoint}: {message.payload}"
            )
            return False

        if message.in_reply_to != mon_hello_message.request_id:
            self.logger.error(
                f"Monitoring ready message does not match expected hello request: "
                f"{message.in_reply_to} != {mon_hello_message.request_id}"
            )
            return False

        self.logger.info(
            f"Monitoring handshake completed successfully with server {self.mon_endpoint}. "
            f"Identity: {self.identity.hostname}"
        )

        return True

    def handshake(
        self,
        timeout_ms: int = 20000,
        retry_delay_s: float = 1.0,
        max_retries: Optional[int] = MAX_RETRIES,
    ) -> bool:
        """
        Attempt the monitoring-plane handshake repeatedly.

        If max_retries is None, retry indefinitely.
        """

        if self.socket is None:
            self.logger.error("Cannot start monitoring handshake: socket not initialized")
            return False

        attempt = 0

        while max_retries is None or attempt < max_retries:
            attempt += 1

            if max_retries is None:
                self.logger.info(
                    f"Monitoring handshake attempt {attempt} "
                    f"(retrying until success)"
                )
            else:
                self.logger.info(
                    f"Monitoring handshake attempt {attempt}/{max_retries}"
                )

            if self.handshake_core(timeout_ms=timeout_ms):
                return True

            self.logger.warning("Monitoring handshake attempt failed, retrying...")
            time.sleep(retry_delay_s)

        self.logger.error("Monitoring handshake failed after maximum number of attempts")
        return False

    def queue_message(self, message: ProtocolMessage) -> None:
        self.outgoing_queue.put(message)

    def _monitoring_io_loop(self) -> None:

        while not self.stop_listening.is_set():

            message, reason, c2_client_monotonic_ns = self.receive_message(timeout_ms=100)

            if message is not None:
                if self._is_time_sync_probe(message):
                    payload = {
                        "time_sync_protocol_version": 1,
                        "boot_id": self.runtime.boot_id,
                        "client_receive_monotonic_ns": (
                            c2_client_monotonic_ns
                        ),
                        "client_send_monotonic_ns": None,
                    }
                    
                    reply = (
                        self.message_handler.create_reply(
                            channel=Channel.MONITORING,
                            payload=payload,
                            in_reply_to=message.request_id,
                            sender="client",
                            status=MessageStatus.OK,
                        )
                    )

                    if not self.send_message(reply):
                        self.logger.error(
                            "Failed to send time-sync reply"
                        )
                
                else:
                    self.incoming_queue.put((message, reason))

            elif reason != "timeout elapsed":
                self.logger.warning(f"Monitoring receive problem: {reason}")

            while True:
                try:
                    outgoing_message = self.outgoing_queue.get_nowait()
                except queue.Empty:
                    break

                if not self.send_message(outgoing_message):
                    self.logger.error(
                        f"Failed to send queued monitoring message: "
                        f"request_id={outgoing_message.request_id}"
                    )
                
            for sample_message in self._take_latest_samples():
                if not self.send_message(sample_message):
                    self.logger.warning(
                        "Monitoring sample could not be sent; "
                        "dropping stale sample: "
                        f"channel={sample_message.channel.value}, "
                        f"sequence={sample_message.payload.get('sequence')}"
                    )

    def start_listener(self) -> bool:

        if self.socket is None:
            self.logger.error("Cannot start monitoring listener: socket not initialized")
            return False

        if self.listener_thread and self.listener_thread.is_alive():
            self.logger.warning("Monitoring listener already running")
            return True

        self.stop_listening.clear()

        self.listener_thread = threading.Thread(
            target=self._monitoring_io_loop,
            daemon=True,
        )
        self.listener_thread.start()

        if self.event_thread is None or not self.event_thread.is_alive():
            self.event_thread = threading.Thread(
                target=self._event_loop,
                daemon=True,
            )
            self.event_thread.start()
        
        if self.sample_thread is None or not self.sample_thread.is_alive():
            self.sample_thread = threading.Thread(target=self._sample_loop,
                                                  daemon=True,
                                                  name="monitoring-sample-forwarder,")
            
            self.sample_thread.start()

        if self.socket_monitor is None:
            self.socket_monitor = ConnectionMonitor(socket=self.socket, name="monitoring", on_disconnected=self.disconnect_client)
            self.socket_monitor.start()

        self.logger.info("Monitoring listener started")
        return True

    def stop_listener(self) -> None:
        self.stop_listening.set()

        if self.listener_thread and self.listener_thread.is_alive():
            self.listener_thread.join(timeout=2.0)

        if self.event_thread and self.event_thread.is_alive():
            self.event_thread.join(timeout=2.0)
        
        if self.sample_thread and self.sample_thread.is_alive():
            self.sample_thread.join(timeout=2.0)

        if self.socket_monitor:
            self.socket_monitor.stop()
            self.socket_monitor = None

        self.logger.info("Monitoring listener stopped")

    def enable_recovery(self) -> None:
        """The whole client is connected again: from now on a loss of this plane alone is
        recovered by the plane. Called by the main loop."""
        self._recovery_enabled.set()

    def stop_recovery(self) -> None:
        """Stop the recovery of the plane and wait for its thread. Called before the whole
        client reconnects: the recovery must not rebuild the socket the main loop is closing.
        Recovery stays off until enable_recovery()."""
        self._recovery_enabled.clear()
        self._recovery_stop.set()

        thread = self._recovery_thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=15.0)

    def start_command_thread(self) -> None:
        """Start the thread that serves the commands. Call it after start_listener(), which
        clears stop_listening: the loop of handle_commands ends as soon as it is set."""
        if self.command_thread is not None and self.command_thread.is_alive():
            self.logger.warning("Monitoring command thread already running")
            return

        self.command_thread = threading.Thread(target=self.handle_commands, daemon=True)
        self.command_thread.start()

    def handle_commands(self) -> None:
        """
        Main acquisition command dispatcher.
        Reads messages from incoming_queue and handles server commands.
        """

        while not self.stop_listening.is_set():
            try:
                message, reason = self.incoming_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            if message is None:
                self.logger.warning(f"Invalid queued monitoring message: {reason}")
                continue

            if message.msg_type != MessageType.COMMAND:
                self.logger.warning(
                    f"Unexpected message type in monitoring command handler: "
                    f"{message.msg_type}"
                )
                continue

            handler = self.command_map.get(message.command)

            if handler is None:
                self.logger.warning(f"Unknown monitoring command: {message.command}")
                continue

            try:
                handler(self, message)
            except Exception as e:
                self.logger.error(
                    f"Error handling monitoring command {message.command}: {e}"
                )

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
        
        with self.sample_lock:
            for channel in self.latest_samples:
                self.latest_samples[channel] = None

    def close_connection(self) -> None:
        """Close only the current monitoring socket connection."""

        self.stop_listener()
        self.clear_queues()

        if self.socket is not None:
            try:
                self.recv_poller.unregister(self.socket)
            except Exception:
                pass

            try:
                self.socket.setsockopt(zmq.LINGER, 0)
                self.socket.close()
            except Exception as e:
                self.logger.warning(f"Error while closing monitoring socket: {e}")
            finally:
                self.socket = None
                self.mon_endpoint = None

        self.logger.info("Monitoring connection closed")

    def close(self) -> None:
        self.close_connection()
        self.logger.info("MonitoringPlaneManager closed")
        
    def _event_loop(self) -> None:

        while not self.stop_listening.is_set():

            event_found = False

            # ============================================================
            # Generic runtime events
            # ============================================================

            try:

                runtime_event = (
                    self.runtime
                    .monitor_event_queue
                    .get_nowait()
                )

            except queue.Empty:
                runtime_event = None

            if runtime_event is not None:

                event_found = True

                try:

                    event_message = (
                        self.message_handler
                        .create_event(
                            channel=(
                                runtime_event["channel"]
                            ),
                            payload=(
                                runtime_event["payload"]
                            ),
                            sender="client",
                            status=MessageStatus.OK,
                        )
                    )

                    self.queue_message(
                        event_message
                    )

                except Exception as exc:

                    self.logger.error(
                        "Failed to create runtime "
                        f"monitoring event: {exc}"
                    )

            # ============================================================
            # Main Board warning/events
            # ============================================================

            main_service = (
                self.runtime.main_service
            )

            if main_service is not None:

                try:

                    warning = (
                        main_service
                        .warning_queue
                        .get_nowait()
                    )

                except queue.Empty:
                    warning = None

                if warning is not None:

                    event_found = True

                    try:

                        event_message = (
                            self.message_handler
                            .create_event(
                                channel=Channel.MAIN,
                                payload=warning,
                                sender="client",
                                status=MessageStatus.OK,
                            )
                        )

                        self.queue_message(
                            event_message
                        )

                    except Exception as exc:

                        self.logger.error(
                            "Failed to create MAIN "
                            f"monitoring event: {exc}"
                        )

            if not event_found:

                self.stop_listening.wait(
                    0.05
                )  


    def queue_sample(self, channel: Channel, message: ProtocolMessage) -> None:
        
        with self.sample_lock:
            self.latest_samples[channel] = message
            
    
    def _sample_loop(self) -> None:
        
        while not self.stop_listening.is_set():
            
            sample_service = self.runtime.monitor_sample_service
            
            if sample_service is None:
                self.stop_listening.wait(0.5)
                continue
            
            sample_found = False
            
            for channel, sample_queue in sample_service.sample_queues.items():
                try:
                    sample = sample_queue.get_nowait()
                except queue.Empty:
                    continue
                
                sample_found = True
                
                try:
                    sample_message = self.message_handler.create_sample(
                        channel=channel,
                        payload=sample,
                        sender="client",
                        status=MessageStatus.OK,
                    )
                    
                    self.queue_sample(channel=channel, message=sample_message)
                
                except Exception as e:
                    self.logger.error(
                        "Failed to create monitoring sample: "
                        f"channel={channel.value}, error={e}"
                    )
                
            if not sample_found:
                self.stop_listening.wait(0.05)
                    
    def _take_latest_samples(self) -> list[ProtocolMessage]:
        
        with self.sample_lock:
            samples = [message for message in self.latest_samples.values() if message is not None]
            
            for channel in self.latest_samples:
                self.latest_samples[channel] = None
            
            return samples
        
    
                   


    def recover_connection(self, retry_delay_s: float = 5.0) -> bool:
        """Rebuild the monitoring plane after a loss. Runs in the recovery thread. Each
        attempt is short, so that stop_recovery() is taken into account quickly."""
        self.close_connection()

        # The old thread ends when stop_listening is set: wait for it, or two threads would
        # read the same queue once start_listener() clears the flag
        if self.command_thread is not None and self.command_thread.is_alive():
            self.command_thread.join(timeout=2.0)

        if not self._recovery_enabled.is_set():
            self.logger.info("Monitoring plane lost while the whole client reconnects: no recovery of the plane alone")
            return False

        attempt = 0
        while not self._recovery_stop.is_set() and self._recovery_enabled.is_set():
            attempt += 1
            self.logger.info(f"Monitoring plane recovery, attempt {attempt}")

            if (
                self.port is not None
                and self.start_connection(self.port)
                and self.handshake(timeout_ms=5000, max_retries=1)
                and self.start_listener()
            ):
                self.start_command_thread()
                self.logger.info("Monitoring plane recovered")
                return True

            self.close_connection()
            self._recovery_stop.wait(retry_delay_s)

        self.logger.info("Monitoring plane recovery stopped")
        return False

    def disconnect_client(self) -> None:
        """The monitoring connection dropped. The client stays alive on the other planes and
        nothing has to be made safe: the plane is rebuilt in the recovery thread (this method
        runs in the connection monitor thread, which must not stay busy)."""
        if self._recovery_thread is not None and self._recovery_thread.is_alive():
            self.logger.warning("Monitoring recovery already in progress")
            return

        self.logger.error("Monitoring connection lost: the plane stops serving commands")
        self.stop_listening.set()

        self._recovery_stop.clear()
        self._recovery_thread = threading.Thread(target=self.recover_connection, daemon=True)
        self._recovery_thread.start()
