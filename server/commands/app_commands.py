import argparse
import cmd2
from common.timeouts import CONNECT_CLIENT_WAIT_S
from server.utils.logger import get_logger
from server.utils.channels import *
from server.core.server_state import command_guard, ServerFSM, ServerFSMEvent
from server.utils.json_parser import JsonParser
from server.commands.hv_commands import _print_hv_lists


POSSIBLE_MODES = ['test', 'calibration', 'multipmt']
logger = get_logger('generic_commands')


##################
#GENERIC COMMANDS#
##################

mode_parser = cmd2.Cmd2ArgumentParser()
mode_parser.add_argument(
    "mode",
    action="store",
    type=str,
    help="Acquisition Mode (test, calibration, multipmt)",
    default="test",
)


@cmd2.with_argparser(mode_parser)
@cmd2.with_category("Generic Commands")
@command_guard([
    ServerFSM.DISCONNECTED,
    ServerFSM.CONNECTED,
    ServerFSM.READY,
])
def do_change_mode(self, args):

    new_mode = args.mode.lower()

    logger.info(
        f"Requested acquisition mode change to '{new_mode}'"
    )

    if new_mode not in POSSIBLE_MODES:
        self.poutput(
            f"Invalid acquisition mode: {new_mode}"
        )
        logger.error(
            f"Invalid acquisition mode requested: {new_mode}"
        )
        return

    client_ids = self.server_state.list_common_plane_clients()


    if not client_ids:

        if self.set_mode(new_mode):
            self.poutput(
                f"Server mode changed to {new_mode}. "
                "No clients connected; mode will be used "
                "at next handshake."
            )
            logger.info(
                f"Server mode changed to '{new_mode}' "
                "with no connected clients"
            )
        else:
            self.poutput(
                f"Failed to update server mode to {new_mode}"
            )
            logger.error(
                f"Failed to update server mode to '{new_mode}'"
            )

        return


    success = self.startup_service.configure_clients(
        client_ids=client_ids,
        mode=new_mode,
    )

    if not success:
        self.poutput(
            f"Mode change to '{new_mode}' failed."
        )
        logger.error(
            f"Mode change to '{new_mode}' failed"
        )
        return


    if self.set_mode(new_mode):
        self.poutput(
            f"Server mode changed to {new_mode}"
        )
        logger.info(
            f"Server mode changed to '{new_mode}'"
        )
        return

    self.poutput(
        f"Failed to update server mode to {new_mode}"
    )
    logger.error(
        f"Failed to update server mode to '{new_mode}'"
    )


@cmd2.with_category("Generic Commands")
@command_guard([
    ServerFSM.CONNECTED,
    ServerFSM.READY,
])
def do_reconfigure(self, _) -> None:
    """Configure again, in the current mode, the clients that are not operational. The others are not touched."""

    common_clients = self.server_state.list_common_plane_clients()
    operational = set(self.server_state.get_operational_clients())
    to_reconfigure = [cid for cid in common_clients if cid not in operational]

    # A client on the control plane only cannot be configured: say so instead of ignoring it
    incomplete = [cid for cid in self.server_state.list_connected_clients() if cid not in common_clients]
    if incomplete:
        incomplete_names = sorted(self.server_state.get_client_label(cid) for cid in incomplete)
        self.poutput(f"Clients not on the acquisition plane, they cannot be configured yet: {incomplete_names}")
        logger.warning(f"Reconfigure: clients without the acquisition plane skipped: {incomplete_names}")

    if not to_reconfigure:
        if common_clients:
            self.poutput("All the clients connected on both planes are operational: nothing to reconfigure.")
            logger.info("Reconfigure: every client on both planes is already operational")
        else:
            self.poutput("No client is connected on both planes.")
            logger.warning("Reconfigure: no client connected on both planes")
        return

    names = sorted(self.server_state.get_client_label(cid) for cid in to_reconfigure)
    self.poutput(f"Reconfiguring {len(names)} client(s) in mode '{self.mode}': {names}")
    logger.info(f"Reconfigure requested for {names} in mode '{self.mode}'")

    success = self.startup_service.configure_clients(
        client_ids=to_reconfigure,
        mode=self.mode,
        partial=True,
    )

    if not success:
        self.poutput("Reconfiguration failed. Check the messages above and the log: the command can be run again.")
        logger.error(f"Reconfigure failed for {names}")
        return

    # configure_clients succeeds when at least one client is ready: tell which ones are not
    operational_now = set(self.server_state.get_operational_clients())
    still_not_operational = sorted(self.server_state.get_client_label(cid) for cid in to_reconfigure if cid not in operational_now)

    if still_not_operational:
        self.poutput(f"Reconfiguration completed, but these clients are still not operational: {still_not_operational}")
        logger.warning(f"Reconfigure completed with clients still not operational: {still_not_operational}")
        return

    self.poutput("Reconfiguration completed: every client is operational.")
    logger.info(f"Reconfigure completed for {names}")


@cmd2.with_category("Generic Commands")
@command_guard([ServerFSM.DISCONNECTED, ServerFSM.CONNECTED, ServerFSM.CONTROL_CONNECTED, ServerFSM.READY, ServerFSM.ACQUIRING, ServerFSM.CALIBRATING, ServerFSM.CALIBRATION_SEQUENCE, ServerFSM.CALIBRATION_FINALIZING, ServerFSM.ERROR])
def do_quit(self, _) -> bool:
    """Send quit command to all connected clients"""

    requested = self.server_state.process_event(
        event=ServerFSMEvent.DISCONNECT_REQUESTED,
        reason="Quit command issued",
        source="do_quit",
    )

    if not requested:
        self.poutput("Cannot shut down: invalid FSM transition.")
        logger.error("DISCONNECT_REQUESTED rejected by FSM")
        return False


    # The worker is stopped and the restore of the hardware ends before the rest of the shutdown.
    if not self.calibration_engine.stop_for_shutdown():
        self.poutput("The calibration did not end in time: shutting down anyway.")

    self.stop_monitoring_runtime()
    self.acquisition_orchestrator.stop()
    completed = self.acquisition_service.wait_for_session_end(timeout=60.0)
    if not completed:
        logger.error("Acquisition finalization did not complete within timeout during quit")
    elif not self.acquisition_service.get_last_finalize_success():
        logger.warning("Acquisition finalization completed but reported failure during quit")
    self.shutdown_service.power_off_hv_on_shutdown()
    success = self.control_manager.notify_shutdown_to_all_clients()
    if not success:
        self.poutput("Failed to send quit command to all the clients")
        logger.error("notify_shutdown_to_all_clients failed; proceeding with local shutdown anyway")

    list_connected_clients = self.server_state.list_common_plane_clients()

    if list_connected_clients:
        self.poutput("Sent quit command to all connected clients.\n Quitting server.")
    else:
        self.poutput("Server shutting down ...")

    return True

@cmd2.with_category("Generic Commands")
def do_snapshot(self, _) -> None:
    """Print a formatted snapshot of the server FSM state."""

    snap = self.server_state.snapshot()

    def _decode(client_ids):
        return [self.server_state.get_client_label(cid) for cid in client_ids]

    lines = []
    lines.append("=" * 60)
    lines.append(f"  SERVER STATE SNAPSHOT")
    lines.append("=" * 60)
    lines.append(f"  Mode:              {snap['mode']}")
    lines.append(f"  State:             {snap['state'].value}")
    lines.append(
        f"  Previous state:    "
        f"{snap['previous_state'].value if snap['previous_state'] else '-'}"
    )
    lines.append("-" * 60)
    lines.append(f"  Control clients ({len(snap['control_clients'])}):")
    lines.append(f"    {_decode(snap['control_clients']) or '(none)'}")
    lines.append(f"  Acquisition clients ({len(snap['acquisition_clients'])}):")
    lines.append(f"    {_decode(snap['acquisition_clients']) or '(none)'}")
    lines.append(f"  Common plane clients ({len(snap['common_clients'])}):")
    lines.append(f"    {_decode(snap['common_clients']) or '(none)'}")
    lines.append(f"  Monitoring clients ({len(snap['monitoring_clients'])}):")
    lines.append(f"    {_decode(snap['monitoring_clients']) or '(none)'}")
    lines.append(f"  Operational clients ({len(snap['operational_clients'])}):")
    lines.append(f"    {_decode(snap['operational_clients']) or '(none)'}")
    lines.append("-" * 60)
    lines.append(f"  Per-client states:")

    if snap["client_states"]:
        for client_id, state in snap["client_states"].items():
            client_name = self.server_state.get_client_label(client_id)
            lines.append(f"    {client_name:30s} {state.value}")
    else:
        lines.append("    (no clients registered)")

    lines.append("-" * 60)
    lines.append("  Client configurations:")

    configuration_identities = snap.get("configuration_identities", {})

    if configuration_identities:
        for client_name, configuration in configuration_identities.items():
            if configuration is None:
                lines.append(f"    {client_name}: none")
                continue

            lines.append(
                f"    {client_name}: "
                f"{configuration.get('multipmt_id')}/{configuration.get('batch_id')}"
            )
    else:
        lines.append("    (no client configurations)")

    lines.append("-" * 60)

    pending_terminal = snap["pending_terminal_state"]
    pending_event = snap["pending_event"]

    if pending_terminal is not None or pending_event is not None:
        lines.append(
            f"  Pending transition:  "
            f"event={pending_event.value if pending_event else '-'}, "
            f"target={pending_terminal.value if pending_terminal else '-'}"
        )
        lines.append("-" * 60)

    last_event = snap["last_event_context"]
    if last_event is not None:
        lines.append(f"  Last event:")
        lines.append(f"    event:     {last_event['event'].value if last_event['event'] else '-'}")
        lines.append(f"    reason:    {last_event['reason']}")
        lines.append(f"    source:    {last_event['source']}")
        lines.append(f"    timestamp: {last_event['timestamp'].strftime('%Y-%m-%d %H:%M:%S UTC')}")
        if last_event.get("error"):
            lines.append(f"    error:     {last_event['error']}")

    error_context = snap["error_context"]
    if error_context is not None:
        lines.append("-" * 60)
        lines.append(f"  ERROR context:")
        lines.append(
            f"    previous_state: {error_context['previous_state'].value}"
        )
        lines.append(f"    reason:         {error_context['reason']}")
        lines.append(f"    source:         {error_context['source']}")
        if error_context.get("error"):
            lines.append(f"    error:          {error_context['error']}")

    lines.append("=" * 60)

    self.poutput("\n".join(lines))

##################
#FORCE COMMANDS#
##################


force_parser = cmd2.Cmd2ArgumentParser()
force_subparsers = force_parser.add_subparsers(dest="command", required=True)

force_subparsers.add_parser(
    "quit",
    help="Force server shutdown regardless of client response",
)

force_subparsers.add_parser(
    "hv_sync",
    help="Force HV bad recovery and power-state synchronization",
)
@cmd2.with_argparser(force_parser)
@cmd2.with_category("Generic Commands")
@command_guard([ServerFSM.DISCONNECTED, ServerFSM.CONNECTED, ServerFSM.CONTROL_CONNECTED, ServerFSM.CONFIGURING, ServerFSM.READY, ServerFSM.ACQUIRING, ServerFSM.FINALIZING, ServerFSM.CALIBRATING, ServerFSM.CALIBRATION_SEQUENCE, ServerFSM.CALIBRATION_FINALIZING, ServerFSM.ERROR])
def do_force(self, args: argparse.Namespace) -> bool:
    """
    Force operations that do not depend on client replies.
    """

    if args.command == "quit":

        requested = self.server_state.process_event(
            event=ServerFSMEvent.DISCONNECT_REQUESTED,
            reason="Force quit command issued",
            source="do_force_quit",
        )

        if not requested:
            self.poutput("Cannot shut down: invalid FSM transition.")
            logger.error("DISCONNECT_REQUESTED rejected by FSM for force quit")
            return False

        
        try:
            self.stop_monitoring_runtime()
        except Exception as exc:
            logger.warning(
                f"Force quit: monitoring runtime "
                f"shutdown failed: {exc}"
            )
            
        # The restore of the hardware is not interrupted: the worker ends it before the shutdown.
        if not self.calibration_engine.stop_for_shutdown():
            self.poutput("The calibration did not end in time: forcing the shutdown anyway.")

        self.acquisition_orchestrator.stop()
        self.acquisition_service.wait_for_session_end(timeout=5.0)
    
        try:
            self.shutdown_service.power_off_hv_on_shutdown()
        except Exception as e:
            logger.error(f"Force quit: failed to power off HV: {e}")
            self.poutput(f"Warning: failed to power off HV: {e}")

        try:
            self.control_manager.notify_shutdown_to_all_clients()

            connected_clients = self.server_state.list_common_plane_clients()

            if connected_clients:
                self.poutput("Force quit command sent to all connected clients.")
            else:
                self.poutput("No connected clients. Forcing server shutdown.")

        except Exception as e:
            logger.warning(f"Force quit: failed to notify clients: {e}")
            self.poutput(f"Warning: failed to notify clients: {e}")

        self.poutput("Forcing server shutdown...")
        return True

    if args.command == "hv_sync":

        current_state = self.server_state.get_server_state()

        if current_state == ServerFSM.DISCONNECTED:
            self.poutput("It is not possible to sync hardware while not connected.")
            return

        client_ids = self.server_state.list_common_plane_clients()

        if not client_ids:
            self.poutput("No connected clients.")
            return

        started = self.server_state.process_event(
            event=ServerFSMEvent.CONFIGURATION_STARTED,
            reason="Force hv_sync issued",
            source="do_force_hv_sync",
            metadata={"target_clients": client_ids},
        )

        if not started:
            self.poutput("Cannot run hv_sync: invalid FSM transition.")
            logger.error("CONFIGURATION_STARTED rejected by FSM for force hv_sync")
            return False

        successful_client_ids: list[bytes] = []
        failed_client_ids: list[bytes] = []

        for client_id in client_ids:
            reply, reason = self.client_command_service.send_hv_command(
                client_id=client_id,
                command="set_hv_sync",
                payload={"channels": "all"},
            )

            client_name = self.server_state.get_client_label(client_id)

            if reply is None:
                logger.error(f"HV sync failed for client {client_name}: {reason}")
                self.poutput(f"No reply from client {client_name}. Reason: {reason}")
                failed_client_ids.append(client_id)
                continue

            payload = reply.payload
            result = payload.get("result", {})
            error = payload.get("error")

            if error:
                failed_client_ids.append(client_id)
                logger.error(f"HV sync error from client {client_name}: {error}")
                self.poutput(f"Client {client_name}: HV sync error: {error}")
                continue


            successful_client_ids.append(client_id)
            _print_hv_lists(self, client_name, result)

        if not successful_client_ids:
            if not self.server_state.process_event(
                event=ServerFSMEvent.CONFIGURATION_FAILED,
                reason="Force hv_sync failed on all clients",
                source="do_force_hv_sync",
                metadata={"failed_clients": failed_client_ids},
            ):
                logger.error("CONFIGURATION_FAILED rejected by FSM for force hv_sync")
            self.poutput("hv_sync failed on all connected clients.")
            return

        if not self.server_state.process_event(
            event=ServerFSMEvent.CONFIGURATION_SUCCEEDED,
            reason="Force hv_sync completed",
            source="do_force_hv_sync",
            metadata={
                "successful_clients": successful_client_ids,
                "failed_clients": failed_client_ids,
            },
        ):
            # The FSM is still in CONFIGURING: leave it with every client still under configuration failed
            logger.error("CONFIGURATION_SUCCEEDED rejected by FSM for force hv_sync")
            self.server_state.process_event(
                event=ServerFSMEvent.CONFIGURATION_FAILED,
                reason="Force hv_sync result rejected by the FSM",
                source="do_force_hv_sync",
            )
            self.poutput("hv_sync result rejected (clients lost or changed during the sync). Check the connected clients and retry.")
        return

@cmd2.with_category("Generic Commands")
def do_list_clients(self, _) -> None:
    """List all connected clients with their identity and current state."""

    client_ids = self.server_state.list_connected_clients()

    if not client_ids:
        self.poutput("No connected clients.")
        return

    operational = set(self.server_state.get_operational_clients())

    lines = []
    lines.append("=" * 70)
    lines.append(f"  CONNECTED CLIENTS ({len(client_ids)})")
    lines.append("=" * 70)

    for client_id in client_ids:
        client_name = self.server_state.get_client_label(client_id)
        identity = self.server_state.get_identity(client_id) or {}
        state = self.server_state.get_client_state(client_id)

        configuration = self.server_state.get_configuration_identity(client_id) or {}

        multipmt_id = identity.get("multipmt_id", "-")
        batch_id = identity.get("batch_id", "-")
        state_name = state.value if state else "unknown"
        op_flag = "yes" if client_id in operational else "no"

        lines.append(f"  {self.server_state.get_client_label(client_id)}   ({client_name})")
        lines.append(f"    MAC address: {identity.get('mac_address', '-')}")
        lines.append(f"    multipmt_id: {multipmt_id}")
        lines.append(f"    batch_id:    {batch_id}")
        origin = " (selected by hand)" if self.server_state.is_configuration_overridden(client_id) else ""
        lines.append(f"    configuration: {configuration.get('multipmt_id', '-')}/{configuration.get('batch_id', '-')}{origin}")
        lines.append(f"    state:       {state_name}")
        lines.append(f"    operational: {op_flag}")
        lines.append("-" * 70)

    self.poutput("\n".join(lines))


#####################
#CONNECTION COMMANDS#
#####################

def _run_connect(self, args) -> None:

    requested_clients = args.num_clients

    logger.info(f"Connect command received: num_clients={requested_clients}")

    if requested_clients is not None and requested_clients <= 0:
        self.poutput("num_clients must be greater than 0")
        logger.warning(f"Invalid num_clients value: {requested_clients}")
        return

    control_listener_was_running = (
        self.control_manager.listener_thread is not None
        and self.control_manager.listener_thread.is_alive()
    )

    acq_listener_was_running = (
        self.acq_manager.acq_listener_thread is not None
        and self.acq_manager.acq_listener_thread.is_alive()
    )
    
    mon_listener_was_running = (
        self.mon_manager.mon_listener_thread is not None
        and self.mon_manager.mon_listener_thread.is_alive()
    )



    if acq_listener_was_running:
        self.poutput("Stopping acquisition listener temporarily to accept new handshakes...")
        self.acq_manager.stop_listener()
        
    if mon_listener_was_running:
        self.monitoring_service.stop_time_sync_scheduler()
        self.poutput("Stopping monitoring listener temporarily to accept new handshakes...")
        self.mon_manager.stop_listener()

    if self.control_manager.socket is None:
        started = self.control_manager.start_connection(port=args.control_port)
        if not started:
            self.poutput("Failed to start control connection.")
            logger.error(f"Failed to start control connection on port {args.control_port}")
            if acq_listener_was_running:
                self.acq_manager.start_listener()
            if mon_listener_was_running:
                self.mon_manager.start_listener()
                self.monitoring_service.start_time_sync_scheduler()
            return

    # Clear first, then start: a listener that was already running owns queues with real messages
    if not control_listener_was_running:
        self.control_manager.clear_queues()

    # The I/O loop of the control plane admits the clients: it stays on for the whole connect
    if not self.control_manager.start_listener():
        self.poutput("Failed to start control listener.")
        logger.error("Failed to start control listener")
        if acq_listener_was_running:
            self.acq_manager.start_listener()
        if mon_listener_was_running:
            self.mon_manager.start_listener()
            self.monitoring_service.start_time_sync_scheduler()
        return

    already_connected = len(self.server_state.list_connected_clients())
    target_total = None if requested_clients is None else max(requested_clients, already_connected)

    if target_total is None:
        self.poutput(
            "Waiting for clients (no fixed number: the wait ends when no new client arrives for "
            f"{CONNECT_CLIENT_WAIT_S:g} s). Currently connected: {already_connected}."
        )
    else:
        self.poutput(
            f"Trying to reach {target_total} connected client(s). "
            f"Currently connected: {already_connected}."
        )

    current_state = self.server_state.get_server_state()
    connected_count = self.control_manager.wait_for_clients(target=target_total)
    connected = self.server_state.list_connected_clients()

    if connected_count <= 0 or not connected:
        self.server_state.process_event(
            event=ServerFSMEvent.CONTROL_CONNECTION_FAILED,
            reason="No clients connected during control-plane handshake",
            source="do_connect",
        )
        self.poutput("No clients connected.")
        logger.warning("No clients connected after control-plane handshake.")
        if acq_listener_was_running:
            self.acq_manager.start_listener()
        if mon_listener_was_running:
            self.mon_manager.start_listener()
            self.monitoring_service.start_time_sync_scheduler()
        return

    if target_total is not None and len(connected) < target_total:
        self.poutput(
            f"Only {len(connected)} of {target_total} client(s) connected: "
            "continuing with the connected ones."
        )
        logger.warning(
            f"Control plane reached {len(connected)} of {target_total} clients: "
            "continuing with the connected ones"
        )

    if current_state == ServerFSM.DISCONNECTED:
        control_transitioned = self.server_state.process_event(
            event=ServerFSMEvent.CONTROL_CONNECTION_SUCCEEDED,
            reason=f"Control plane ready with {len(connected)} client(s)",
            source="do_connect",
        )

        if not control_transitioned:
            self.poutput("Cannot proceed: invalid FSM transition on control plane.")
            logger.error("CONTROL_CONNECTION_SUCCEEDED rejected by FSM")
            return

    decoded_clients = [self.server_state.get_client_label(cid) for cid in connected]

    expected = "" if target_total is None else f"/{target_total}"
    self.poutput(f"Control plane ready with {len(connected)}{expected} client(s).")
    self.poutput(f"Connected clients: {decoded_clients}")
    logger.info(
        f"Control plane ready with {len(connected)}{expected} clients: {decoded_clients}"
    )

    if self.acq_manager.socket is None:
        started = self.acq_manager.start_connection(port=args.acq_port)
        if not started:
            self.poutput("Failed to start acquisition connection.")
            logger.error(f"Failed to start acquisition connection on port {args.acq_port}")
            if acq_listener_was_running:
                self.acq_manager.start_listener()
            if mon_listener_was_running:
                self.mon_manager.start_listener()
                self.monitoring_service.start_time_sync_scheduler()
            return

    self.acq_manager.clear_queues()
    self.poutput("Starting acquisition-plane handshake...")

    acq_ready = self.acq_manager.handshake()

    if not acq_ready:
        self.server_state.process_event(
            event=ServerFSMEvent.ACQUISITION_CONNECTION_FAILED,
            reason="Acquisition plane handshake failed",
            source="do_connect",
        )
        self.poutput("Acquisition plane handshake failed.")
        logger.error("Acquisition plane handshake failed.")
        if acq_listener_was_running:
            self.acq_manager.start_listener()
        if mon_listener_was_running:
            self.mon_manager.start_listener()
            self.monitoring_service.start_time_sync_scheduler()
        return

    acq_transitioned = self.server_state.process_event(
        event=ServerFSMEvent.ACQUISITION_CONNECTION_SUCCEEDED,
        reason=f"Acquisition plane ready with {len(self.server_state.list_acquisition_clients())} client(s)",
        source="do_connect",
    )

    if not acq_transitioned:
        self.poutput("Cannot proceed: invalid FSM transition on acquisition plane.")
        logger.error("ACQUISITION_CONNECTION_SUCCEEDED rejected by FSM")
        return

    self.poutput(
        f"Acquisition plane ready with "
        f"{len(self.server_state.list_acquisition_clients())}/{len(connected)} client(s)."
    )
    logger.info(
        f"Acquisition plane ready with "
        f"{len(self.server_state.list_acquisition_clients())}/{len(connected)} clients."
    )
    
    if self.mon_manager.socket is None:
        monitoring_started = self.mon_manager.start_connection(
            port=args.mon_port
        )

        if not monitoring_started:
            self.poutput(
                "Monitoring Plane unavailable. "
                "Control and Acquisition planes remain operative."
            )
            logger.error(
                f"Failed to start Monitoring Plane on port {args.mon_port}"
            )
            mon_ready = False

        else:
            mon_ready = None

    else:
        mon_ready = None


    if self.mon_manager.socket is not None:

        self.mon_manager.clear_queues()

        self.poutput("Starting monitoring-plane handshake...")

        mon_ready = self.mon_manager.handshake()

        if mon_ready:
            monitoring_clients = (
                self.server_state.list_monitoring_clients()
            )

            self.poutput(
                f"Monitoring plane ready with "
                f"{len(monitoring_clients)}/{len(connected)} client(s)."
            )

            logger.info(
                f"Monitoring plane ready with "
                f"{len(monitoring_clients)}/{len(connected)} clients."
            )

        else:
            self.poutput(
                "No Monitoring Plane clients connected. "
                "Control and Acquisition planes remain operative."
            )

            logger.warning(
                "Monitoring Plane handshake did not connect any clients."
            )

    self.acq_manager.clear_queues()
    self.mon_manager.clear_queues()


    if not self.acq_manager.start_listener():
        logger.error("Failed to start acquisition listener")
        self.poutput("Failed to start acquisition listener")
        return

    # The listener also starts with no monitoring client yet: one that arrives later is served from here on
    if self.mon_manager.socket is not None:
        if not self.mon_manager.start_listener():
            logger.error("Failed to start monitoring listener")
            self.poutput("Failed to start monitoring listener")
        else:
            self.monitoring_service.start_time_sync_scheduler()
            
            if not self.monitor_persistence_service.start():
                logger.error(
                    "Failed to start monitoring persistence service"
                )
                self.poutput(
                    "Failed to start monitoring persistence service"
                )
            
            monitoring_clients = self.server_state.list_monitoring_clients()
            
            for client_id in monitoring_clients:
                success = self.monitor_stream_service.reconcile_client_streams(client_id=client_id)

                if not success:
                    client_name = self.server_state.get_client_label(client_id)
                    logger.warning(
                        f"Monitoring stream reconciliation "
                        f"completed with failures for "
                        f"client={client_name}"
                    )
                    
    # Before the list: a client that completes in between is announced (and maybe configured twice)
    # instead of being neither configured nor announced
    self.client_liveness_service.end_connect()
    client_ids = self.server_state.list_common_plane_clients()
    self.startup_service.configure_clients(client_ids=client_ids, mode=self.mode)


connect_parser = cmd2.Cmd2ArgumentParser()
connect_parser.add_argument("--num_clients", type=int, help="The number of clients expected to connect", default=None)
connect_parser.add_argument("--control_port", type=int, help="Selects the port to establish the connection", default=8888)
connect_parser.add_argument("--acq_port", type=int, help="Selects the port to establish the acquisition connection", default=8889)
connect_parser.add_argument("--mon_port", type=int, help="Selects the port to establish the monitoring connection", default=8890,)

@cmd2.with_argparser(connect_parser)
@cmd2.with_category("Connection Commands")
@command_guard([ServerFSM.DISCONNECTED, ServerFSM.CONTROL_CONNECTED])
def do_connect(self, args: argparse.Namespace) -> None:
    """Wait for one or more clients to connect through the control and acquisition planes."""
    self.client_liveness_service.begin_connect()
    try:
        _run_connect(self, args)
    finally:
        self.client_liveness_service.end_connect()


########################
#DETECTOR CONFIGURATION#
########################

configuration_parser = cmd2.Cmd2ArgumentParser()
configuration_subparsers = configuration_parser.add_subparsers(dest="command", required=True)

configuration_set_parser = configuration_subparsers.add_parser(
    "set",
    help="Select the detector configuration applied to a client",
)
configuration_set_parser.add_argument(
    "--client-id", required=True, type=str,
    help="Client: name shown by list_clients (e.g. auger-batch_4-e5f8be), routing identity or MAC",
)
configuration_set_parser.add_argument("--multipmt-id", required=True, type=str)
configuration_set_parser.add_argument("--batch-id", required=True, type=str)

configuration_reset_parser = configuration_subparsers.add_parser(
    "reset",
    help="Go back to the detector configuration of the multiPMT registry",
)
configuration_reset_parser.add_argument(
    "--client-id", required=True, type=str,
    help="Client: name shown by list_clients (e.g. auger-batch_4-e5f8be), routing identity or MAC",
)

configuration_subparsers.add_parser(
    "show",
    help="Show identity and detector configuration of the connected clients",
)


@cmd2.with_argparser(configuration_parser)
@cmd2.with_category("Generic Commands")
@command_guard([ServerFSM.CONNECTED, ServerFSM.READY])
def do_configuration(self, args: argparse.Namespace) -> None:
    """The identity says which MainBoard is connected (multiPMT registry, by MAC); the
    configuration says which detector (multipmt_id/batch_id) the calibration files refer to.
    A configuration selected with "set" stays with the board (its MAC) also across a
    disconnection, until "reset" or the restart of the server: it is never saved."""

    if args.command == "show":
        for client_id in self.server_state.list_connected_clients():
            identity = self.server_state.get_identity(client_id) or {}
            configuration = self.server_state.get_configuration_identity(client_id) or {}
            origin = "selected by hand" if self.server_state.is_configuration_overridden(client_id) else "registry"

            self.poutput(
                f"{self.server_state.get_client_label(client_id)}: "
                f"identity={identity.get('multipmt_id')}/{identity.get('batch_id')} | "
                f"configuration={configuration.get('multipmt_id')}/{configuration.get('batch_id')} ({origin})"
            )
        return

    requested_client_id = self.server_state.find_client(args.client_id)

    if requested_client_id is None or requested_client_id not in self.server_state.list_common_plane_clients():
        self.poutput(f"Unknown client connected on both planes: {args.client_id}")
        return

    old_configuration = self.server_state.get_configuration_identity(requested_client_id)

    if args.command == "reset":
        identity = self.server_state.get_identity(requested_client_id) or {}
        parser = JsonParser(multipmt_id=identity.get("multipmt_id"), batch_id=identity.get("batch_id"))

        if parser.config_file_path is None:
            self.poutput(
                "Cannot go back to the registry configuration "
                f"{identity.get('multipmt_id')}/{identity.get('batch_id')}: detector configuration file not found."
            )
            return

        if not self.server_state.reset_configuration_identity(requested_client_id):
            self.poutput("Failed to reset the configuration identity.")
            return
    else:
        parser = JsonParser(multipmt_id=args.multipmt_id, batch_id=args.batch_id)

        if parser.config_file_path is None:
            self.poutput("Cannot select configuration: matching detector configuration file not found.")
            return

        if not self.server_state.set_configuration_identity(
            requested_client_id,
            multipmt_id=args.multipmt_id,
            batch_id=args.batch_id,
        ):
            self.poutput("Failed to update the configuration identity.")
            return

    # configure_clients() replaces the whole operational set with the clients
    # it configures, so every common-plane client is configured again.
    configured = self.startup_service.configure_clients(
        client_ids=self.server_state.list_common_plane_clients(),
        mode=self.server_state.get_mode(),
    )

    new_configuration = self.server_state.get_configuration_identity(requested_client_id)

    if configured and self.server_state.is_client_operational(requested_client_id):
        self.poutput(f"Client {args.client_id}: configuration changed from {old_configuration} to {new_configuration}.")
        return

    self.poutput(
        f"Client {args.client_id}: configuration identity changed to {new_configuration}, "
        "but the hardware configuration failed. The client is not operational."
    )


#####################################
#HANDLING EVENT MESSAGES FROM CLIENT#
#####################################

########HELPERS###############

def _print_bad_channels_event(self, payload):
    self.poutput("\n[WARNING] HV channels became BAD")

    for item in payload.get("details", []):
        ch = item.get("channel")
        status = item.get("status")
        alarm = item.get("alarm")
        action = item.get("action")

        self.poutput(
            f"  CH {ch}: status={status}, alarm={alarm}, action={action}"
        )

def _print_recovered_channels_event(self, payload):
    self.poutput("\n[INFO] HV channels recovered")

    details = payload.get("details", {})

    recovered = details.get("recovered_channels", [])
    recovered_on = details.get("recovered_on_channels", [])
    recovered_off = details.get("recovered_off_channels", [])

    for ch in recovered:
        state = "unknown"

        if ch in recovered_on:
            state = "ON"

        elif ch in recovered_off:
            state = "OFF"

        self.poutput(
            f"  CH {ch}: recovered and moved to OK ({state})"
        )

def _print_power_alignment_event(self, payload):
    self.poutput("\n[INFO] HV power state aligned")

    moved_to_on = payload.get("moved_to_on_channels", [])
    moved_to_off = payload.get("moved_to_off_channels", [])

    for ch in moved_to_on:
        self.poutput(
            f"  CH {ch}: software OFF -> hardware UP, moved to ON"
        )

    for ch in moved_to_off:
        self.poutput(
            f"  CH {ch}: software ON -> hardware DOWN, moved to OFF"
        )


def _print_sensor_threshold_exceeded_event(
    self,
    client_id,
    payload,
):
    client_name = self.server_state.get_client_label(client_id)

    details = payload.get(
        "details",
        {}
    )

    sensor = details.get(
        "sensor",
        "unknown",
    )

    value = details.get(
        "value"
    )

    min_value = details.get(
        "min"
    )

    max_value = details.get(
        "max"
    )

    direction = details.get(
        "direction",
        "unknown",
    )

    self.poutput(
        f"\n[WARNING] MAIN sensor threshold exceeded "
        f"on {client_name}"
    )

    self.poutput(
        f"  Sensor: {sensor}"
    )

    self.poutput(
        f"  Value: {value}"
    )

    self.poutput(
        f"  Direction: {direction}"
    )

    self.poutput(
        f"  Allowed range: "
        f"{min_value if min_value is not None else '-'} "
        f".. "
        f"{max_value if max_value is not None else '-'}"
    )
    
    
    
def _print_sensor_threshold_recovered_event(
    self,
    client_id,
    payload,
):
    client_name = self.server_state.get_client_label(client_id)

    details = payload.get(
        "details",
        {}
    )

    sensor = details.get(
        "sensor",
        "unknown",
    )

    value = details.get(
        "value"
    )

    self.poutput(
        f"\n[INFO] MAIN sensor threshold recovered "
        f"on {client_name}"
    )

    self.poutput(
        f"  Sensor: {sensor}"
    )

    self.poutput(
        f"  Current value: {value}"
    )
    
    
def _print_motion_detected_event(
    self,
    client_id,
    payload,
):
    client_name = self.server_state.get_client_label(client_id)

    details = payload.get(
        "details",
        {}
    )

    sensor = details.get(
        "sensor",
        "bmi270",
    )

    self.poutput(
        f"\n[WARNING] Motion detected "
        f"on {client_name}"
    )

    self.poutput(
        f"  Sensor: {sensor}"
    )



########END HELPERS###############

def handle_event(self, message):
    payload = message.payload
    event = payload.get("event", "unknown")

    if event == "hv_channels_became_bad":
        _print_bad_channels_event(self, payload)

    elif event == "hv_channels_recovered":
        _print_recovered_channels_event(self, payload)

    elif event == "hv_power_state_aligned":
        _print_power_alignment_event(self, payload)

    elif event == "rc_configuration_changed":
        return

    else:
        self.poutput(f"\n[INFO] {event}: {payload}")
        
        

def handle_monitoring_event(
    self,
    client_id,
    message,
):

    payload = message.payload or {}

    event = payload.get(
        "event",
        "unknown",
    )

    if event == "sensor_threshold_exceeded":

        _print_sensor_threshold_exceeded_event(
            self,
            client_id,
            payload,
        )

    elif event == "sensor_threshold_recovered":

        _print_sensor_threshold_recovered_event(
            self,
            client_id,
            payload,
        )

    elif event == "motion_detected":

        _print_motion_detected_event(
            self,
            client_id,
            payload,
        )

    elif event == "rc_configuration_changed":
        return

    else:

        client_name = self.server_state.get_client_label(client_id)

        self.poutput(
            f"\n[INFO] Monitoring event "
            f"from {client_name}: "
            f"{event} - {payload}"
        )
            