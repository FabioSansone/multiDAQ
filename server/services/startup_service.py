from server.utils.logger import get_logger
from server.core.server_state import ServerFSMEvent
from server.utils.channels import hv_to_user_channels


class StartupService:
    """
    Applies the acquisition-mode hardware configuration to a set of clients,
    driving the server FSM through CONNECTED -> CONFIGURING -> READY
    (or back to CONNECTED if every client fails).

    A failure on one client never blocks the others: every client gets an
    explicit successful/failed outcome before the batch is considered closed.
    """

    def __init__(self, command_service, server_state, acquisition_service, output_func=None) -> None:
        self.command_service = command_service
        self.server_state = server_state
        self.acquisition_service = acquisition_service
        self.poutput = output_func or (lambda message: None)
        self.logger = get_logger("startup_service")
        self.logger.debug("Startup Service initialized")

    def _sync_one_client(self, client_id: bytes, mode: str) -> bool:
        client_name = self.server_state.get_client_label(client_id)

        pe_thr = None
        acq_info = None

        if mode == "multipmt":
            pe_thr = 1
            
            acq_info = self.acquisition_service.build_multipmt_configuration(
                client_id=client_id, pe_thr=pe_thr,
            )

            if acq_info is None:
                self.poutput(
                    f"Client {client_name}: cannot build multipmt config "
                    f"(no matching calibration for any channel)"
                )
                self.logger.error(f"Cannot build multipmt configuration for client {client_name}")
                return False

            excluded_channels = self.server_state.get_calibration_excluded_channels(client_id)
            if excluded_channels:
                self.poutput(
                    f"Client {client_name}: channels excluded from multiPMT configuration "
                    f"(no matching calibration): {sorted(excluded_channels)}"
                )
            
        elif mode == "calibration":
            acq_info = {ch: {"voltage": 1200, "threshold": 400} for ch in range(7)}

        fixed_bad_channels = self.acquisition_service.get_detector_fixed_bad_channels(client_id)
        if fixed_bad_channels is None:
            self.poutput(f"Client {client_name}: cannot resolve detector fixed bad channels")
            return False
          
        reply, reason = self.command_service.send_acq_mode_sync_command(
            client_id=client_id,
            payload={
                "acq_mode": mode,
                "pe_thr": pe_thr,
                "acquisition_configuration": acq_info,
                "fixed_bad_channels": fixed_bad_channels,
            },
        )

        if reply is None:
            self.poutput(f"Client {client_name}: no reply ({reason})")
            self.logger.error(f"Mode sync failed for client {client_name}: {reason}")
            return False

        payload = reply.payload or {}
        reply_status = payload.get("status")
        reply_mode = payload.get("acq_mode")
        error = payload.get("error")
        missing_serial = payload.get("missing_serial_channels", [])
        if missing_serial:
            self.poutput(
                f"Client {client_name}: missing PMT serial on channels "
                f"{hv_to_user_channels(missing_serial)} — not blocking."
            )

        if reply_status != "ok" or error:
            self.poutput(
                f"Client {client_name}: mode sync failed "
                f"(mode={reply_mode}, error={error})"
            )
            self.logger.error(
                f"Client {client_name} failed mode sync: "
                f"status={reply_status}, mode={reply_mode}, error={error}"
            )
            return False

        if acq_info is not None:
            self.server_state.set_client_hv_parameters(client_id, acq_info)

        self.poutput(f"Client {client_name}: mode synchronized to {reply_mode}")
        self.logger.info(f"Client {client_name} synchronized to mode '{reply_mode}'")
        return True

    def configure_clients(self, client_ids: list[bytes], mode: str, partial: bool = False) -> bool:
        """Synchronize `client_ids` to `mode`. By default the result replaces the whole operational set
        (the other clients stop being operational). With `partial` only these clients change: the
        operational flag of the others is kept."""
        if not client_ids:
            self.poutput("No clients to configure.")
            self.logger.warning("configure_clients called with no clients")
            return False

        started = self.server_state.process_event(
            event=ServerFSMEvent.CONFIGURATION_STARTED,
            reason=f"Startup configuration for mode '{mode}'",
            source="startup_service",
            metadata={"target_clients": client_ids, "partial": partial},
        )

        if not started:
            self.poutput("Cannot start startup configuration: invalid FSM transition.")
            self.logger.error("CONFIGURATION_STARTED rejected by FSM at startup")
            return False

        successful_client_ids: list[bytes] = []
        failed_client_ids: list[bytes] = []

        for client_id in client_ids:
            if self._sync_one_client(client_id, mode):
                successful_client_ids.append(client_id)
            else:
                failed_client_ids.append(client_id)

        self.poutput(
            f"Startup configuration completed. "
            f"Successful clients: {len(successful_client_ids)}, "
            f"Failed clients: {len(failed_client_ids)}"
        )

        if not successful_client_ids:
            if not self.server_state.process_event(
                event=ServerFSMEvent.CONFIGURATION_FAILED,
                reason=f"Startup configuration for mode '{mode}' failed on all clients",
                source="startup_service",
                metadata={"failed_clients": failed_client_ids},
            ):
                self.logger.error("CONFIGURATION_FAILED rejected by FSM at startup")
            self.poutput("Startup configuration failed on all connected clients.")
            self.logger.error(f"Startup configuration for mode '{mode}' failed on all clients")
            return False

        if not self.server_state.process_event(
            event=ServerFSMEvent.CONFIGURATION_SUCCEEDED,
            reason=f"Startup configuration for mode '{mode}' completed",
            source="startup_service",
            metadata={
                "successful_clients": successful_client_ids,
                "failed_clients": failed_client_ids,
            },
        ):
            # The FSM is still in CONFIGURING: leave it with every client still under configuration failed
            self.logger.error(f"CONFIGURATION_SUCCEEDED rejected by FSM at startup (mode '{mode}')")
            self.server_state.process_event(
                event=ServerFSMEvent.CONFIGURATION_FAILED,
                reason="Startup configuration result rejected by the FSM",
                source="startup_service",
            )
            self.poutput("Startup configuration result rejected (clients lost or changed during the configuration). Check the connected clients and retry.")
            return False

        if failed_client_ids:
            self.poutput(f"Warning: {len(failed_client_ids)} client(s) are not synchronized.")
            self.logger.warning(
                f"{len(failed_client_ids)} client(s) are not synchronized with "
                f"startup mode '{mode}'"
            )

        return True