#!/usr/bin/env python3
# coding=utf-8

import argparse
from functools import partial
import cmd2
import zmq

from server.utils.logger import get_logger, LoggerManager
from server.commands import app_commands, hv_commands, rc_commands, acq_commands, calibration_commands, mon_commands
from server.communication.control_manager import ControlPlaneManager
from server.communication.acquisition_manager import AcquisitionPlaneManager
from server.communication.monitoring_manager import MonitoringPlaneManager
from server.acquisition.receiver_service import DataReceiverService
from common.constants import ACQUISITION_MODES
from server.core.server_state import ServerState, ServerFSMEvent
from server.services.client_command_service import ClientCommandService, CommandPlane
from server.services.client_liveness_service import ClientLivenessService
from server.services.channel_selection_service import ChannelSelectionService
from server.services.acquisition_orchestrator import AcquisitionOrchestrator
from server.services.acquisition_service import AcquisitionService
from server.services.calibration_orchestrator import CalibrationOrchestrator
from server.services.calibration_service import CalibrationService
from server.services.calibration_engine import CalibrationEngine
from server.services.optical_instrument_service import OpticalInstrumentService
from server.services.monitoring_service import MonitoringService
from server.services.monitoring_orchestrator import MonitoringOrchestrator
from server.services.shutdown_service import ShutdownService
from server.services.startup_service import StartupService
from server.core.mac_id_registry import MacIdentityRegistry
from server.services.time_sync_service import TimeSyncService
from server.services.monitor_stream_service import MonitorStreamService
from server.services.monitor_sample_dispatcher import MonitorSampleDispatcher
from server.services.monitor_persistence_service import MonitorPersistenceService
from server.services.monitor_event_dispatcher import MonitorEventDispatcher
from server.services.prometheus_metrics_service import PrometheusMetricsService
from server.web.web_app import start_web_server



class Server(cmd2.Cmd):
    "A terminal application to switch and interact with different multiPMTs"

    def __init__(self, server_state: ServerState, mac_identity_registry: MacIdentityRegistry, control_manager: ControlPlaneManager, acquisition_manager: AcquisitionPlaneManager, monitoring_manager: MonitoringPlaneManager, time_sync_service: TimeSyncService, data_receiver_service: DataReceiverService) -> None:
        super().__init__(allow_cli_args=False)

        self.intro = "Welcome to the control interface for the multiPMTs. Type ? or help to list commands."
        self.logger = get_logger("app")
        self.server_state = server_state
        self.control_manager = control_manager
        self.acq_manager = acquisition_manager
        self.mon_manager = monitoring_manager
        self.time_service = time_sync_service
        self.mac_identity_registry = mac_identity_registry
        self.data_receiver_service = data_receiver_service
        if not self.data_receiver_service.receiver_ready:
            self.server_state.process_event(
                event=ServerFSMEvent.FATAL_ERROR,
                reason="evreceiver compilation failed at startup; acquisition subsystem unusable",
                source="server_init",
            )
        self.mode = self.server_state.get_mode()

        self.client_command_service = ClientCommandService(
            control_manager=self.control_manager,
            acquisition_manager=self.acq_manager,
            monitoring_manager=self.mon_manager,
            server_state=self.server_state,
        )

        self.channel_selection_service = ChannelSelectionService(
            command_service=self.client_command_service,
            server_state=self.server_state,
        )
        

        self.acquisition_service = AcquisitionService(
            server_state=self.server_state,
            data_receiver_service=self.data_receiver_service,
            command_service=self.client_command_service,
            mac_identity_registry=self.mac_identity_registry,
        )
        
        self.monitoring_service = MonitoringService(
            command_service=self.client_command_service,
            time_sync_service=self.time_service,
            monitoring_manager=self.mon_manager,
        )
        
        self.monitor_stream_service = MonitorStreamService(
            monitor_service=self.monitoring_service,
        )
        
        self.monitor_sample_dispatcher = MonitorSampleDispatcher(
            stream_service=self.monitor_stream_service,
        )
        
        self.monitor_event_dispatcher = (
            MonitorEventDispatcher()
        )
        
        self.monitor_persistence_service = (
            MonitorPersistenceService(client_label=self.server_state.get_client_label)
        )
        
        registered = (
            self.monitor_sample_dispatcher.register_consumer(
                consumer_id="persistence",
                consumer_handler=(
                    self.monitor_persistence_service.enqueue_sample
                ),
            )
        )

        if not registered:
            raise RuntimeError(
                "Failed to register monitoring persistence consumer"
            )
        
        registered = (
            self.monitor_event_dispatcher
            .register_consumer(
                consumer_id="persistence",
                consumer_handler=(
                    self.monitor_persistence_service
                    .enqueue_event
                ),
            )
        )

        if not registered:
            raise RuntimeError(
                "Failed to register monitoring "
                "event persistence consumer"
            )
            
        self.prometheus_metrics_service = (
            PrometheusMetricsService(
                server_state=self.server_state,
                time_sync_service=self.time_service,
                monitor_stream_service=(
                    self.monitor_stream_service
                ),
                monitor_persistence_service=(
                    self.monitor_persistence_service
                ),
                data_receiver_service=(
                    self.data_receiver_service
                ),
                mac_identity_registry=self.mac_identity_registry
            )
        )
        
        registered = (
            self.monitor_sample_dispatcher
            .register_consumer(
                consumer_id="prometheus",
                consumer_handler=(
                    self.prometheus_metrics_service
                    .handle_sample
                ),
            )
        )

        if not registered:
            raise RuntimeError(
                "Failed to register Prometheus "
                "monitoring sample consumer"
            )

        self.data_receiver_service.metrics_callback = (
            self.prometheus_metrics_service
            .handle_acquisition_metrics
        )
            
        
        
        self.startup_service = StartupService(
            command_service=self.client_command_service,
            server_state=self.server_state,
            acquisition_service=self.acquisition_service,
            output_func=self.poutput,
        )

        self.acquisition_orchestrator = AcquisitionOrchestrator(
            acquisition_service=self.acquisition_service,
            channel_selection_service=self.channel_selection_service,
            get_mode=lambda: self.mode,
            server_state=self.server_state,
            output_func=self.poutput,
        )

        # Optical instruments are optional: without them the server starts anyway.
        self.optical_instrument_service = OpticalInstrumentService()

        if self.optical_instrument_service.initialize():
            self.poutput("Optical instruments initialized successfully.")
        else:
            self.poutput(
                "WARNING: optical instruments are unavailable. "
                "Optical calibration commands will not be available "
                "until the devices can be initialized."
            )
            self.logger.warning("Optical instruments unavailable at server startup")

        # Restore of voltage/threshold only (test mode): the callback goes through the acquisition service.
        self.calibration_service = CalibrationService(
            command_service=self.client_command_service,
            restore_hv_values=lambda client_id, previous: self.acquisition_service.restore_hv_override(client_id=client_id, previous=previous),
        )

        self.calibration_engine = CalibrationEngine(
            server_state=self.server_state,
            calibration_service=self.calibration_service,
            acquisition_service=self.acquisition_service,
            channel_selection_service=self.channel_selection_service,
        )

        self.calibration_orchestrator = CalibrationOrchestrator(
            server_state=self.server_state,
            acquisition_service=self.acquisition_service,
            channel_selection_service=self.channel_selection_service,
            command_service=self.client_command_service,
            calibration_service=self.calibration_service,
            calibration_engine=self.calibration_engine,
            optical_service=self.optical_instrument_service,
            get_mode=lambda: self.mode,
            output_func=self.poutput,
        )

        self.mon_orchestrator = MonitoringOrchestrator(
            monitoring_service=self.monitoring_service,
            monitor_stream_service=self.monitor_stream_service,
            monitor_persistence_service=self.monitor_persistence_service,
            server_state=self.server_state,
            output_func=self.poutput,
        )

        self.shutdown_service = ShutdownService(
            control_manager=self.control_manager,
            server_state=self.server_state,
            command_service=self.client_command_service,
        )

        # Each plane reports the clients it loses; the service knows what to do for that plane.
        self.client_liveness_service = ClientLivenessService(
            server_state=self.server_state,
            control_manager=self.control_manager,
            acquisition_manager=self.acq_manager,
            monitor_manager=self.mon_manager,
            output_func=self.poutput,
        )
        self.control_manager.client_lost_callback = partial(
            self.client_liveness_service.handle_client_lost, plane=CommandPlane.CONTROL)
        self.acq_manager.acq_client_lost_callback = partial(
            self.client_liveness_service.handle_client_lost, plane=CommandPlane.ACQUISITION)
        self.mon_manager.mon_client_lost_callback = partial(
            self.client_liveness_service.handle_client_lost, plane=CommandPlane.MONITORING)

        self.control_manager.client_admitted_callback = partial(
            self.client_liveness_service.handle_client_plane_connected, plane=CommandPlane.CONTROL)
        self.acq_manager.acq_client_admitted_callback = partial(
            self.client_liveness_service.handle_client_plane_connected, plane=CommandPlane.ACQUISITION)
        self.mon_manager.mon_client_admitted_callback = partial(
            self.client_liveness_service.handle_client_plane_connected, plane=CommandPlane.MONITORING)

        # Who needs to know that a client is gone, besides the registries.
        self.client_liveness_service.register_listener(self.acquisition_service.on_client_lost)

        self.prompt = f"Server[{self.mode}]> "
        

        
        #GENERIC COMMANDS#
        self.do_change_mode = app_commands.do_change_mode.__get__(self, Server)
        self.do_reconfigure = app_commands.do_reconfigure.__get__(self, Server)
        self.do_connect = app_commands.do_connect.__get__(self, Server)
        self.do_quit = app_commands.do_quit.__get__(self, Server)
        self.do_force = app_commands.do_force.__get__(self, Server)
        self.do_snapshot = app_commands.do_snapshot.__get__(self, Server)
        self.do_configuration = app_commands.do_configuration.__get__(self, Server)
        self.do_list_clients = app_commands.do_list_clients.__get__(self, Server)
        
        #HV COMMANDS#
        self.do_hv = hv_commands.do_hv.__get__(self, Server)
        
        #RC COMMANDS#
        self.do_rc = rc_commands.do_rc.__get__(self, Server)

        #GENERIC ACQ COMMANDS#
        self.do_acquisition = acq_commands.do_acquisition.__get__(self, Server)
        
        #CALIBRATION COMMANDS#
        self.do_calibration = calibration_commands.do_calibration.__get__(self, Server)
        self.do_recheck_calibration = (calibration_commands.do_recheck_calibration.__get__(self, Server))
        self.do_stop_calibration = calibration_commands.do_stop_calibration.__get__(self, Server)
        self.do_optical_status = calibration_commands.do_optical_status.__get__(self, Server)
        
        #MONITORING COMMANDS#
        self.do_monitor = mon_commands.do_monitor.__get__(self, Server)

        #EVENT MESSAGES MANAGER#
        self.handle_event = app_commands.handle_event.__get__(self, Server)
        self.control_manager.event_callback = self.handle_event
        
        self.handle_monitoring_event = app_commands.handle_monitoring_event.__get__(self, Server)
        
            
        registered = (
            self.monitor_event_dispatcher
            .register_consumer(
                consumer_id="server",
                consumer_handler=(
                    self.handle_monitoring_event
                ),
            )
        )

        if not registered:
            raise RuntimeError(
                "Failed to register monitoring "
                "server event consumer"
            )


        registered = (
            self.monitor_event_dispatcher
            .register_consumer(
                consumer_id="configuration",
                consumer_handler=(
                    self.mon_orchestrator
                    .handle_configuration_event
                ),
            )
        )

        if not registered:
            raise RuntimeError(
                "Failed to register monitoring "
                "configuration event consumer"
            )
        
        self.mon_manager.mon_sample_callback = self.monitor_sample_dispatcher.dispatch
        self.mon_manager.mon_client_disconnected_callback = self.monitor_stream_service.invalidate_client_actual_state
        self.mon_manager.mon_client_reconnected_callback = self._on_monitoring_client_reconnected
        self.mon_manager.mon_event_callback = (self.monitor_event_dispatcher.dispatch)

    

    def _on_monitoring_client_reconnected(self, client_id: bytes) -> None:
        """A client is back on the monitoring plane (runs in its I/O thread: it must not wait for the network).
        Its producers may be gone with its process: the streams are started again in the background."""
        self.monitor_stream_service.invalidate_client_actual_state(client_id)
        self.monitor_stream_service.reconcile_client_streams_in_background(
            client_id, on_done=self._report_stream_reconciliation,
        )

    def _report_stream_reconciliation(self, client_id: bytes, success: bool) -> None:
        if success:
            return

        self.poutput(
            f"Client {self.server_state.get_client_label(client_id)}: the monitoring streams could not be started again "
            "after it came back. Start the monitoring again (for example 'monitor save start')."
        )

    def set_mode(self, new_mode: str) -> bool:

        new_mode = new_mode.lower()

        if new_mode not in ACQUISITION_MODES:
            self.logger.error(f"Invalid mode: {new_mode}")
            return False

        self.mode = new_mode
        self.server_state.set_mode(new_mode)
        self.prompt = f"Server[{self.mode}]> "

        self.logger.info(f"Mode changed to {self.mode}")
        return True
    
    def onecmd_plus_hooks(self, *args, **kwargs):
        try:
            return super().onecmd_plus_hooks(*args, **kwargs)
        except Exception as e:
            self.logger.error(f"Unhandled exception during command execution: {e}")
            self.server_state.process_event(
                event=ServerFSMEvent.FATAL_ERROR,
                reason=f"Unhandled exception during command execution: {e}",
                source="command_dispatch",
                error=e,
            )
            self.poutput(f"Internal error: {e}. Server moved to ERROR state.")
            return False
    
    
    def stop_monitoring_runtime(self) -> bool:

        success = True

        try:
            self.monitoring_service.stop_time_sync_scheduler()

        except Exception as exc:
            self.logger.exception(
                f"Failed to stop monitoring "
                f"time-sync scheduler: {exc}"
            )
            success = False

        try:
            persistence_ok = (
                self.monitor_persistence_service.stop()
            )

            if not persistence_ok:
                self.logger.warning(
                    "Monitoring persistence stopped "
                    "with errors"
                )
                success = False

        except Exception as exc:
            self.logger.exception(
                f"Failed to stop monitoring "
                f"persistence service: {exc}"
            )
            success = False
            
        try:

            prometheus_ok = (
                self.prometheus_metrics_service
                .stop_exporter()
            )

            if not prometheus_ok:

                self.logger.warning(
                    "Prometheus exporter stopped "
                    "with errors"
                )

                success = False

        except Exception as exc:

            self.logger.exception(
                "Failed to stop Prometheus "
                f"exporter: {exc}"
            )

            success = False

        return success

def main() -> int:

    LoggerManager.initialize(log_level="INFO", log_to_console=True)

    server_parser = argparse.ArgumentParser()
    server_parser.add_argument(
        "start_mode",
        nargs='?',
        type=str,
        help="Acquisition Mode (test (no HV); calibration, multiPMT)",
        default="test"
    )
    server_parser.add_argument(
        "--no-web",
        action="store_true",
        help="Disable the Flask web control panel",
    )
    server_parser.add_argument(
        "--web-host",
        type=str,
        default="0.0.0.0",
        help="Flask web control panel host",
    )
    server_parser.add_argument(
        "--web-port",
        type=int,
        default=5000,
        help="Flask web control panel port",
    )
    server_parser.add_argument(
        "--grafana-url",
        type=str,
        default=None,
        help="Grafana URL to embed in the web control panel",
    )
    server_parser.add_argument(
        "--prometheus-host",
        type=str,
        default="0.0.0.0",
        help=(
            "Prometheus metrics exporter host."
        ),
    )

    server_parser.add_argument(
        "--prometheus-port",
        type=int,
        default=8000,
        help=(
            "Prometheus metrics exporter port."
        ),
    )
    
    server_parser.add_argument(
        "--no-prometheus",
        action="store_true",
        help=(
            "Disable the Prometheus metrics exporter."
        ),
    )
    args = server_parser.parse_args()

    mode_selected = args.start_mode.lower()
    if mode_selected not in ACQUISITION_MODES:
        print("Unrecognized starting mode. Set to default mode: test.")
        mode_selected = 'test'

    server_state = ServerState(initial_mode=mode_selected)
    mac_identity_registry = MacIdentityRegistry()
    context = zmq.Context()
    data_receiver_service = DataReceiverService(context=context)
    time_sync_service = TimeSyncService()

    control_manager = ControlPlaneManager(
        context=context,
        num_multi_clients=1,
        state=server_state,
        mac_identity_registry=mac_identity_registry
    )


    acquisition_manager = AcquisitionPlaneManager(
        context=context,
        state=server_state
    )
    
    monitoring_manager = MonitoringPlaneManager(
        context=context,
        state=server_state,
        time_sync_service=time_sync_service
    )

    app = Server(server_state=server_state, mac_identity_registry=mac_identity_registry, control_manager=control_manager, acquisition_manager=acquisition_manager, monitoring_manager=monitoring_manager, time_sync_service=time_sync_service, data_receiver_service=data_receiver_service)

    if not args.no_prometheus:
        prometheus_started = app.prometheus_metrics_service.start_exporter(host=args.prometheus_host, port=args.prometheus_port)
        
        if prometheus_started:
            app.poutput(
                "Prometheus metrics available at "
                f"http://{args.prometheus_host}:"
                f"{args.prometheus_port}/metrics"
            )
        else:
            app.poutput(
                "WARNING: Prometheus metrics exporter "
                "failed to start."
            )
    
    
    if not args.no_web:
        start_web_server(server=app, host=args.web_host, port=args.web_port, grafana_url=args.grafana_url)
        app.poutput(f"Web control panel available at http://{args.web_host}:{args.web_port}")
        
    if not data_receiver_service.start_persistent_receiver():
        app.poutput("WARNING: evreceiver not started correctly at server start up.")
        
    try:
        app.cmdloop()
    except KeyboardInterrupt:
        app.poutput("\nShutting down...")
    finally:
        app.stop_monitoring_runtime()
        
        if monitoring_manager.socket is not None:
            monitoring_manager.clear_queues()
            monitoring_manager.close_connection()
            
        if acquisition_manager.socket is not None:
            acquisition_manager.clear_queues()
            acquisition_manager.close_connection()

        if control_manager.socket is not None:
            control_manager.clear_queues()
            control_manager.close_connection()
        
        data_receiver_service.stop_persistent_receiver()

        context.term()

        if not app.optical_instrument_service.close():
            app.logger.warning("Optical instruments closed with errors")

    return 0


if __name__ == '__main__':
    
    raise SystemExit(main())