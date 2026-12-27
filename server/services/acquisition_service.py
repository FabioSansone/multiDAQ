import threading
from typing import Callable, List
import time
from datetime import datetime, timezone
from pathlib import Path
from dataclasses import dataclass, field

from common.version import __version__
from server.services.client_command_service import CommandPlane
from server.utils.logger import get_logger
from server.core.server_state import ServerFSM, ServerFSMEvent
from server.utils.json_parser import JsonParser
from server.utils.channels import N_CHANNELS, hv_to_user_channels

ACQ_REGISTER_ADDRESSES = [0, 1, 10, 15, 16, 18, 19, 31, 39]
# Default del firmware del registro 31: logica majority con molteplicità 4
AUTO_TRIGGER_REG31_DEFAULT = 0b00001111

TRIGGER_REG15_MASK = (
    (1 << 1)   # trigger enable
    | (1 << 4) # external / auto
    | (1 << 7) # differential / single-ended
    | (1 << 8) # polarity
)

# Register 15, bits 15..9: auto-trigger coincidence window, in 5 ns clock cycles
# (firmware trigger_out_generation; 0 = firmware default, 6 cycles = 30 ns).
COINC_WINDOW_REG15_SHIFT = 9
COINC_WINDOW_REG15_MASK = 0x7F << COINC_WINDOW_REG15_SHIFT
COINC_WINDOW_DEFAULT_NS = 30
COINC_WINDOW_MAX_NS = 0x7F * 5


def coincidence_window_field(window_ns: int) -> int | None:
    """Register-15 bits of an auto-trigger coincidence window (0 ns = firmware default), None if invalid."""
    if window_ns < 0 or window_ns > COINC_WINDOW_MAX_NS or window_ns % 5 != 0:
        return None
    return (window_ns // 5) << COINC_WINDOW_REG15_SHIFT


def coincidence_window_ns(reg15_value: int) -> int:
    """Auto-trigger coincidence window (ns) programmed in register 15."""
    cycles = (reg15_value & COINC_WINDOW_REG15_MASK) >> COINC_WINDOW_REG15_SHIFT
    return cycles * 5 if cycles else COINC_WINDOW_DEFAULT_NS

@dataclass
class TriggerConfiguration:

    mode: str = "self"

    input_type: str = "differential" #differential, single-ended
    polarity: str = "default" #default, inverted

    window_ns: int = 400
    delay_ns: int = 800

    auto_logic: str | None = None #None, majority, exact, atleast
    multiplicity: int | None = None #for majority auto logic
    auto_channels: list[int] | None = None #for exact and atleast auto logic
    coincidence_window_ns: int | None = None #auto logic; None = keep the value in register 15

    save_external: bool = False
    save_auto: bool = False


@dataclass
class AcquisitionClientResult:
    """One client acquisition status"""

    opened: bool = False
    finalized: bool = False
    success: bool = False
    error: str | None = None


@dataclass
class AcquisitionSessionResult:
    """All clients results for a single acquisition session"""

    clients: dict[bytes, AcquisitionClientResult] = field(default_factory=dict)

    @property
    def successful_clients(self) -> list[bytes]:
        return [cid for cid, result in self.clients.items() if result.success]

    @property
    def failed_clients(self) -> list[bytes]:
        return [cid for cid, result in self.clients.items() if not result.success]

    @property
    def success(self) -> bool:
        return bool(self.clients) and not self.failed_clients


class AcquisitionService:
    def __init__(
        self,
        server_state,
        data_receiver_service,
        command_service,
        mac_identity_registry,
    ) -> None:

        self.server_state = server_state
        self.command_service = command_service
        self.data_receiver_service = data_receiver_service
        self.mac_identity_registry = mac_identity_registry

        self.logger = get_logger("acquisition_service")
        self.logger.debug("Acquisition Service initialized")

        self._session_lock = threading.Lock()
        self._session_active = False
        self._session_complete_event = threading.Event()
        self._session_complete_event.set()
        self._last_finalize_success = True

        self._session_clients: set[bytes] = set()
        self._acquiring_clients: set[bytes] = set()
        self._lost_clients: dict[bytes, str] = {}

        self._stop_requested = threading.Event()

        # Maschera RC19 prevista per ciascun client, calcolata in preparazione
        # e scritta nel registro solo dopo OPEN_READY e START del producer.
        self._prepared_rc19: dict[bytes, int] = {}
    
    def _parse_channel_value_map(self, value: str, value_type: float) -> dict[int, float] | None:
        
        result = {}
        for item in value.split(","):
            item = item.strip()
            if not item:
                continue
            if ":" not in item:
                return None
            ch_str, value_str = item.split(":", 1)
            try:
                channel = int(ch_str.strip())
                result[channel] = value_type(value_str.strip())
            except ValueError:
                return None
        
        return result
    
    def _load_calibration_by_channel(self, client_id: bytes, serial_by_channel: dict[int, str]) -> tuple[dict[int, tuple[float, float, float]], str | None]:
        """Threshold calibration of each physical channel: {channel: (m, q, pe_adc)}.

        The calibration in the JSON is indexed by analysis channel: it is matched to the
        physical channel through the PMT serial. A channel without a matching calibration
        is not in the result. The second value is the reason when no calibration can be
        read at all (then the first is empty)."""

        configuration_identity = self.server_state.get_configuration_identity(client_id)

        if configuration_identity is None:
            return {}, "no configuration identity"

        multipmt_id = configuration_identity.get("multipmt_id")
        batch_id = configuration_identity.get("batch_id")

        if not multipmt_id or not batch_id:
            return {}, "incomplete configuration identity"

        parser = JsonParser(multipmt_id=multipmt_id, batch_id=batch_id)
        thr_fit_parameters = parser.load_threshold_parameters()
        pe_reference = parser.load_pe_data()
        json_serial_by_channel = parser.get_json_serial_channel_map()

        if thr_fit_parameters is None or pe_reference is None or json_serial_by_channel is None:
            return {}, "calibration data not available"

        analysis_channel_by_serial = {
            serial: analysis_ch for analysis_ch, serial in json_serial_by_channel.items()
            if serial and serial != "0"
        }

        calibration_by_channel = {}

        for real_ch, serial in serial_by_channel.items():
            analysis_ch = analysis_channel_by_serial.get(serial)

            if analysis_ch is None or analysis_ch not in thr_fit_parameters or analysis_ch not in pe_reference:
                continue

            m_ch, q_ch = thr_fit_parameters[analysis_ch]
            calibration_by_channel[real_ch] = (m_ch, q_ch, pe_reference[analysis_ch])

        return calibration_by_channel, None

    def _convert_pe_map_to_mv(self, client_id: bytes, pe_by_channel: dict[int, float], serial_by_channel: dict[int, str]) -> tuple[dict[int, float], dict[int, str]]:
        """Convert thresholds from p.e. to mV, channel by channel (calibration matched
        to the channel through the PMT serial).

        Returns (threshold_mv_by_channel, excluded). A channel without calibration data
        goes into `excluded` with the reason; the other channels are converted."""

        calibration_by_channel, error = self._load_calibration_by_channel(client_id, serial_by_channel)

        if error is not None:
            self.logger.error(f"Cannot resolve PE calibration for client {client_id!r}: {error}")
            return {}, {ch: error for ch in pe_by_channel}

        threshold_mv_by_channel = {}
        excluded = {}

        for ch, pe_value in pe_by_channel.items():
            if ch not in calibration_by_channel:
                excluded[ch] = "no PE calibration matching the PMT serial of the channel"
                continue

            m_ch, q_ch, pe_adc = calibration_by_channel[ch]

            if m_ch == 0:
                excluded[ch] = "invalid threshold fit (m=0)"
                continue

            adc_thr = pe_value * pe_adc
            threshold_mv_by_channel[ch] = (adc_thr - q_ch) / m_ch

        return threshold_mv_by_channel, excluded

    def _convert_mv_map_to_pe(self, client_id: bytes, threshold_mv_by_channel: dict[int, float], serial_by_channel: dict[int, str]) -> dict[int, float]:
        """Convert thresholds from mV to p.e. (inverse of _convert_pe_map_to_mv).

        A channel without a matching calibration, excluded for calibration, or without
        a threshold, is not in the result."""

        client_name = self.server_state.get_client_label(client_id)

        calibration_by_channel, error = self._load_calibration_by_channel(client_id, serial_by_channel)

        if error is not None:
            self.logger.warning(f"Client {client_name}: threshold in p.e. not computed, {error}")
            return {}

        excluded_channels = set(self.server_state.get_calibration_excluded_channels(client_id))
        threshold_pe_by_channel = {}

        for ch, threshold_mv in threshold_mv_by_channel.items():
            if ch in excluded_channels or threshold_mv is None or ch not in calibration_by_channel:
                continue

            m_ch, q_ch, pe_adc = calibration_by_channel[ch]

            if pe_adc == 0:
                continue

            threshold_pe_by_channel[ch] = (m_ch * threshold_mv + q_ch) / pe_adc

        return threshold_pe_by_channel

    def resolve_hv_overrides(self, client_id: bytes, args) -> tuple[dict[int, dict] | None, dict[int, str], str | None]:
        """Build the voltage/threshold to apply, from the command-line overrides.

        Returns (acq_info, excluded, error):
        - acq_info: {channel: {"voltage" and/or "threshold"}} in user numbering, None if
          there is nothing to apply. Only the requested quantities are present: the
          client keeps the other one as the hardware has it.
        - excluded: {channel: reason} for the channels that cannot be overridden
          (no PE calibration): only those channels are left out.
        - error: the request itself is not valid (the whole client is left out)."""

        voltage = getattr(args, "voltage", None)
        voltage_map_raw = getattr(args, "voltage_map", None)
        threshold_mv = getattr(args, "threshold_mv", None)
        threshold_pe = getattr(args, "threshold_pe", None)
        threshold_mv_map_raw = getattr(args, "threshold_mv_map", None)
        threshold_pe_map_raw = getattr(args, "threshold_pe_map", None)

        requested = [voltage, voltage_map_raw, threshold_mv, threshold_pe, threshold_mv_map_raw, threshold_pe_map_raw]

        if all(value is None for value in requested):
            return None, {}, None   # nessun override richiesto: comportamento invariato, usa i default già mandati

        client_name = self.server_state.get_client_label(client_id)

        excluded: dict[int, str] = {}
        threshold_by_channel: dict[int, float] = {}

        # The PE calibration is matched to the channels through the PMT serials.
        serial_by_channel: dict[int, str] = {}

        if threshold_mv_map_raw is None and (threshold_pe_map_raw is not None or threshold_pe is not None):
            serial_by_channel = self.command_service.get_pmt_serial_map_clients(
                client_id, "all", plane=CommandPlane.ACQUISITION,
            ) or {}

        if threshold_mv_map_raw is not None:
            parsed = self._parse_channel_value_map(threshold_mv_map_raw, float)
            if parsed is None:
                return None, {}, f"Invalid --threshold-mv-map format for client {client_name}"
            threshold_by_channel = parsed

        elif threshold_pe_map_raw is not None:
            parsed = self._parse_channel_value_map(threshold_pe_map_raw, float)
            if parsed is None:
                return None, {}, f"Invalid --threshold-pe-map format for client {client_name}"
            threshold_by_channel, excluded_pe = self._convert_pe_map_to_mv(
                client_id=client_id, pe_by_channel=parsed, serial_by_channel=serial_by_channel,
            )
            excluded.update(excluded_pe)

        elif threshold_pe is not None:
            threshold_by_channel, excluded_pe = self._convert_pe_map_to_mv(
                client_id=client_id, pe_by_channel={ch: threshold_pe for ch in range(N_CHANNELS)},
                serial_by_channel=serial_by_channel,
            )
            excluded.update(excluded_pe)

        elif threshold_mv is not None:
            threshold_by_channel = {ch: threshold_mv for ch in range(N_CHANNELS)}

        voltage_by_channel: dict[int, float] = {}

        if voltage_map_raw is not None:
            parsed = self._parse_channel_value_map(voltage_map_raw, int)
            if parsed is None:
                return None, {}, f"Invalid --voltage-map format for client {client_name}"
            voltage_by_channel = parsed

        elif voltage is not None:
            target_channels = set(threshold_by_channel.keys()) | set(excluded) if (threshold_by_channel or excluded) else set(range(N_CHANNELS))
            voltage_by_channel = {ch: voltage for ch in target_channels}

        all_channels = (set(voltage_by_channel) | set(threshold_by_channel)) - set(excluded)

        invalid_channels = sorted(ch for ch in all_channels | set(excluded) if ch < 0 or ch >= N_CHANNELS)
        if invalid_channels:
            return None, {}, f"Invalid channels {invalid_channels} in the HV override for client {client_name}"

        if not all_channels:
            return None, excluded, None

        # Only the requested quantities are sent: the client keeps the other one as it is.
        acq_info = {}
        for ch in sorted(all_channels):
            values = {}
            if ch in voltage_by_channel:
                values["voltage"] = voltage_by_channel[ch]
            if ch in threshold_by_channel:
                values["threshold"] = threshold_by_channel[ch]
            acq_info[ch] = values

        return acq_info, excluded, None


    def record_hv_parameters_from_reply(self, client_id: bytes, command: str, payload: dict, reply_result: dict) -> None:
        successful = set(reply_result.get("successful_channels", []))
        if not successful:
            return

        if command == "set_common_voltage":
            voltage = payload.get("common_voltage")
            update = {ch - 1: {"voltage": voltage} for ch in successful}   

        elif command == "set_common_threshold":
            threshold = payload.get("common_threshold")
            update = {ch - 1: {"threshold": threshold} for ch in successful}

        elif command == "set_acquisition_configuration":
            acq_configuration = payload.get("acquisition_configuration", {})
            update = {}
            for ch in successful:
                external_ch = ch - 1
                ch_config = acq_configuration.get(external_ch) or acq_configuration.get(str(external_ch))
                if ch_config:
                    update[external_ch] = ch_config

        elif command == "hv_on":
            update = {ch - 1: {"power_state": "on"} for ch in successful}

        elif command == "hv_off":
            update = {ch - 1: {"power_state": "off"} for ch in successful}

        else:
            return

        self.server_state.set_client_hv_parameters(client_id, update)
        
    
    def apply_hv_override(self, client_id: bytes, acq_info: dict[int, dict], wait_ramp: bool = False) -> tuple[list[int], dict[int, dict]] | None:
        """Apply voltage and/or threshold to the given channels (keys of acq_info, user
        numbering 0..6). With wait_ramp the client also waits for the ramp of the
        channels that are ON.

        Returns None if the command failed altogether, otherwise (configured, previous):
        - configured: the user channels the client actually set. The requested ones
          that are not in the list were skipped or failed and must not take part in the run;
        - previous: {channel: {"voltage", "threshold"}} the channels that were really
          changed had before, to put them back after the run."""

        client_name = self.server_state.get_client_label(client_id)

        reply, reason = self.command_service.send_hv_command(
            client_id=client_id,
            command="set_acquisition_configuration",
            payload={
                "channels": list(acq_info.keys()),
                "acquisition_configuration": acq_info,
                "wait_ramp": wait_ramp,
            },
            plane=CommandPlane.ACQUISITION,
        )

        if reply is None:
            self.logger.error(f"HV override failed for client {client_name}: {reason}")
            return None

        payload = reply.payload or {}
        result = payload.get("result") or {}

        # One failing channel makes the reply an error, but the others were set and
        # must be put back: the reply is rejected only when nothing was attempted.
        if payload.get("status") != "ok":
            self.logger.error(f"HV override error for client {client_name}: {payload.get('error')}")

            if not result.get("requested_channels"):
                return None

        # Keys are strings after the JSON transport; the client uses HV numbering.
        def to_user(values: dict) -> dict[int, dict]:
            return {int(ch) - 1: dict(v) for ch, v in (values or {}).items()}

        applied = to_user(result.get("applied"))
        previous = to_user(result.get("previous"))

        self.server_state.set_client_hv_parameters(client_id, applied)

        configured = sorted(hv_to_user_channels(result.get("successful_channels", [])))
        not_configured = sorted(set(acq_info.keys()) - set(configured))

        if not_configured:
            self.logger.warning(
                f"HV override on client {client_name}: channels {not_configured} not configured "
                f"(failed={hv_to_user_channels(result.get('failed_channels', []))}, "
                f"skipped={hv_to_user_channels(result.get('skipped_channels', []))})"
            )

        changed_previous = {
            ch: values for ch, values in previous.items()
            if ch in configured and applied.get(ch) != values
        }

        return configured, changed_previous

    def restore_hv_override(self, client_id: bytes, previous: dict[int, dict]) -> tuple[list[int], list[int]]:
        """Put voltage and threshold back to the values they had before the override
        (previous, user numbering). Returns (restored, not_restored) channels: the client
        has already marked BAD the ones that failed."""

        client_name = self.server_state.get_client_label(client_id)

        if not previous:
            return [], []

        self.logger.info(f"Client {client_name}: restoring voltage/threshold on channels {sorted(previous)}")

        outcome = self.apply_hv_override(client_id=client_id, acq_info=previous, wait_ramp=True)
        restored = sorted(outcome[0]) if outcome is not None else []
        not_restored = sorted(set(previous) - set(restored))

        if not_restored:
            self.logger.error(f"Client {client_name}: HV override not restored on channels {not_restored}")

        return restored, not_restored

    def get_detector_ttp(self, client_id: bytes) -> int | None:
        """Time-to-peak (RC register 10) of the detector of the client, from its JSON
        config on the server. None when the config has no TTP or cannot be read."""

        configuration_identity = self.server_state.get_configuration_identity(client_id)

        if configuration_identity is None:
            return None

        multipmt_id = configuration_identity.get("multipmt_id")
        batch_id = configuration_identity.get("batch_id")

        if not multipmt_id or not batch_id:
            return None

        parser = JsonParser(multipmt_id=multipmt_id, batch_id=batch_id)

        if parser.config_file is None:
            return None

        return parser.load_ttp()

    def get_detector_fixed_bad_channels(self, client_id: bytes) -> list[int] | None:
        """Canali fixed-bad (numerazione logica 0..6) del rivelatore associato
        alla configurazione del client, letti dal JSON sul server."""

        configuration_identity = self.server_state.get_configuration_identity(client_id)

        if configuration_identity is None:
            return None

        multipmt_id = configuration_identity.get("multipmt_id")
        batch_id = configuration_identity.get("batch_id")

        if not multipmt_id or not batch_id:
            return None

        parser = JsonParser(multipmt_id=multipmt_id, batch_id=batch_id)

        return parser.load_fixed_bad_channels()

    def persist_detector_fixed_bad_channels(self, client_id: bytes, channels: list[int]) -> bool:
        """Salva nel JSON del rivelatore (sul server) i canali fixed-bad
        in numerazione logica 0..6."""

        configuration_identity = self.server_state.get_configuration_identity(client_id)

        if configuration_identity is None:
            self.logger.error(f"Cannot persist fixed bad channels: no configuration identity for client {client_id!r}")
            return False

        multipmt_id = configuration_identity.get("multipmt_id")
        batch_id = configuration_identity.get("batch_id")

        if not multipmt_id or not batch_id:
            self.logger.error(f"Cannot persist fixed bad channels: incomplete configuration identity for client {client_id!r}")
            return False

        parser = JsonParser(multipmt_id=multipmt_id, batch_id=batch_id)

        return parser.set_fixed_bad_channels(channels)

    def build_multipmt_configuration(
        self, client_id: bytes, pe_thr: int | float, record_excluded_channels: bool = True,
    ) -> dict[int, dict[str, float]] | None:
        client_name = self.server_state.get_client_label(client_id)
        configuration_identity = self.server_state.get_configuration_identity(client_id)
                
        if configuration_identity is None:
            self.logger.error(f"Cannot build multipmt configuration: no configuration identity for client {client_name}")
            return None
        
        multipmt_id = configuration_identity.get("multipmt_id")
        batch_id = configuration_identity.get("batch_id")
        
        if not multipmt_id or not batch_id:
            self.logger.error(f"Cannot build multipmt configuration: incomplete configuration identity for client {client_name}")
            return None
        
        parser = JsonParser(multipmt_id=multipmt_id, batch_id=batch_id)
        
        if parser.config_file is None:
            self.logger.error(f"Cannot build multipmt configuration: no calibration file loaded for client {client_name}")
            return None
        
        json_serial_by_channel = parser.get_json_serial_channel_map()
        json_ch_configuration = parser.get_ch_configuration(pe_thr=pe_thr)
        
        if json_serial_by_channel is None or json_ch_configuration is None:
            self.logger.error(f"Cannot build multipmt configuration: incomplete calibration data for client {client_name}")
            return None
        
        analysis_channel_by_serial: dict[str, int] = {}
        for analysis_ch, serial in json_serial_by_channel.items():
            if not serial or serial == "0":
                continue
            if serial in analysis_channel_by_serial:
                self.logger.error(
                    f"Duplicate serial {serial!r} in calibration JSON: "
                    f"channels {analysis_channel_by_serial[serial]} and {analysis_ch}"
                )
                return None
            analysis_channel_by_serial[serial] = analysis_ch
            
        real_serial_map = self.command_service.get_pmt_serial_map_clients(
            client_id=client_id, requested_channels="all", plane=CommandPlane.ACQUISITION,
        ) or {}   
        
        if not real_serial_map:
            self.logger.error(f"Cannot build multipmt configuration: no real serial map for client {client_name}")
            return None
        
        acq_info = {}
        excluded_channels = []
        
        for real_ch, real_serial in real_serial_map.items():
            if not real_serial:
                excluded_channels.append(real_ch)
                continue
            
            analysis_ch = analysis_channel_by_serial.get(real_serial)
            
            if analysis_ch is None:
                self.logger.warning(
                    f"Client {client_name}: real channel {real_ch} (serial {real_serial}) "
                    "has no matching calibration entry. Channel excluded."
                )
                excluded_channels.append(real_ch)
                continue
            
            if analysis_ch not in json_ch_configuration:
                self.logger.warning(
                    f"Client {client_name}: analysis channel {analysis_ch} (real channel "
                    f"{real_ch}, serial {real_serial}) has no gain/threshold data. Channel excluded."
                )
                excluded_channels.append(real_ch)
                continue
            
            ch_config = json_ch_configuration[analysis_ch]
            acq_info[real_ch] = {"voltage": ch_config["voltage"], "threshold": ch_config["threshold"],}
        
        if excluded_channels:
            self.logger.warning(
                f"Client {client_name}: channels excluded from multiPMT configuration "
                f"(no matching calibration): {sorted(excluded_channels)}"
            )
        
        # A read-only caller (e.g. a calibration) must not change the exclusions stored for the acquisition.
        if record_excluded_channels:
            self.server_state.set_calibration_excluded_channels(client_id, sorted(excluded_channels))
        
        if not acq_info:
            self.logger.error(f"Cannot build multipmt configuration: no channels matched for client {client_name}")
            return None
        
        return acq_info
    
    def recheck_calibration(self, client_id: bytes) -> bool:

        client_name = self.server_state.get_client_label(client_id)

        if self.server_state.get_mode() != "multipmt":
            self.logger.error("recheck_calibration is only meaningful in multipmt mode")
            return False

        acq_info = self.build_multipmt_configuration(client_id=client_id, pe_thr=1)

        if acq_info is None:
            self.logger.error(f"Calibration recheck failed for client {client_name}")
            return False

        self.server_state.set_client_hv_parameters(client_id, acq_info)
        self.logger.info(f"Calibration rechecked for client {client_name}: {sorted(acq_info.keys())} channels matched")
        return True
                

    
    def build_trigger_configuration(self, args,) -> TriggerConfiguration | None:

        trigger_mode = args.trigger_mode

        if (trigger_mode not in {"self", "external", "auto"}):
            self.logger.error(f"Unsupported trigger mode: {trigger_mode}")
            return None

        ##############
        #SELF TRIGGER#
        ##############

        if (trigger_mode == "self"):
            return TriggerConfiguration(
                mode="self",
                input_type="differential",
                polarity="default",
                window_ns=0,
                delay_ns=0,
                auto_logic=None,
                multiplicity=None,
                auto_channels=None,
                save_external=False,
                save_auto=False,
            )

        ########################
        #TRIGGERED ACQUISITIONS#
        ########################

        window_ns = args.window_ns
        delay_ns = args.delay_ns

        if window_ns <= 0:
            self.logger.error(f"Trigger window must be > 0 ns, got {window_ns}")
            return None

        if delay_ns < 0:
            self.logger.error(f"Trigger delay must be >= 0 ns, got {delay_ns}")
            return None

        if window_ns % 5 != 0:
            self.logger.error(f"Trigger window must be a multiple of 5 ns, got {window_ns}")
            return None

        if delay_ns % 5 != 0:
            self.logger.error(f"Trigger delay must be a multiple of 5 ns, got {delay_ns}")
            return None

        ##################
        #EXTERNAL TRIGGER#
        ##################

        if trigger_mode == "external":
            trigger_input = args.trigger_input
            polarity = args.polarity

            if trigger_input not in {"differential","single-ended"}:
                self.logger.error(f"Unsupported external trigger input: {trigger_input}")
                return None

            if polarity not in {"default","inverted"}:
                self.logger.error(f"Unsupported external trigger polarity: {polarity}")
                return None


            return TriggerConfiguration(
                mode="external",
                input_type=trigger_input,
                polarity=polarity,
                window_ns=window_ns,
                delay_ns=delay_ns,
                auto_logic=None,
                multiplicity=None,
                auto_channels=None,
                save_external=True,
                save_auto=args.save_auto,
            )

        ##############
        #AUTO TRIGGER#
        ##############

        auto_logic = args.auto_logic

        if (auto_logic not in {"majority", "exact", "atleast"}):
            self.logger.error(f"Unsupported auto-trigger logic: {auto_logic}")
            return None

        coinc_window_ns = getattr(args, "coinc_window_ns", None)

        if coinc_window_ns is not None and coincidence_window_field(coinc_window_ns) is None:
            self.logger.error(
                f"Auto-trigger coincidence window must be a multiple of 5 ns between 0 "
                f"(firmware default, {COINC_WINDOW_DEFAULT_NS} ns) and {COINC_WINDOW_MAX_NS} ns, "
                f"got {coinc_window_ns}"
            )
            return None

        if (auto_logic == "majority"):
            multiplicity = args.multiplicity

            if multiplicity is None:
                self.logger.error("Missing multiplicity for auto majority trigger")
                return None

            if multiplicity < 1 or multiplicity > 7:
                self.logger.error(f"Auto-trigger multiplicity must be between 1 and 7, got {multiplicity}")
                return None

            return TriggerConfiguration(
                mode="auto",
                input_type="differential",
                polarity="default",
                window_ns=window_ns,
                delay_ns=delay_ns,
                auto_logic="majority",
                multiplicity=multiplicity,
                auto_channels=None,
                coincidence_window_ns=coinc_window_ns,
                save_external=args.save_external,
                save_auto=True,
            )

        raw_channels = args.channels

        if not isinstance(raw_channels, str):
            self.logger.error(f"Invalid {auto_logic} auto-trigger channel selection: {raw_channels!r}")
            return None

        auto_channels = []
        for item in raw_channels.split(","):
            item = item.strip()

            if not item:
                continue

            try:
                channel = int(item)
            except ValueError:
                self.logger.error(f"Invalid auto-trigger channel value: {item!r}")
                return None

            if channel < 0 or channel >= 7:
                self.logger.error(f"Invalid auto-trigger channel {channel}. Valid channels are 0..6.")
                return None

            if channel not in auto_channels:
                auto_channels.append(channel)

        auto_channels.sort()

        if not auto_channels:
            self.logger.error(f"At least one channel is required for {auto_logic} auto-trigger")
            return None

        return TriggerConfiguration(
            mode="auto",
            input_type="differential",
            polarity="default",
            window_ns=window_ns,
            delay_ns=delay_ns,
            auto_logic=auto_logic,
            multiplicity=None,
            auto_channels=auto_channels,
            coincidence_window_ns=coinc_window_ns,
            save_external=args.save_external,
            save_auto=True,
        )

    def _build_trigger_registers(self,trigger_config: TriggerConfiguration,effective_channels: list[int],) -> dict | None:

        if trigger_config is None:
            self.logger.error("Cannot build trigger registers: trigger configuration is None")
            return None

        if not effective_channels:
            self.logger.error("Cannot build trigger registers without effective channels")
            return None

        #
        # Normalize effective channels
        #
        normalized_channels = []

        for channel in effective_channels:

            if not isinstance(channel, int):
                self.logger.error(
                    f"Invalid RC channel type: {channel!r}"
                )
                return None

            if channel < 0 or channel >= 7:
                self.logger.error(
                    f"Invalid effective RC channel: {channel}. "
                    "Valid channels are 0..6."
                )
                return None

            if channel not in normalized_channels:
                normalized_channels.append(channel)

        normalized_channels.sort()

        #
        # Base channel mask
        #
        channel_mask = 0

        for channel in normalized_channels:
            channel_mask |= 1 << channel

        #
        # Register 15
        #
        reg15_value = 0

        if trigger_config.mode != "self":
            # bit 1 = trigger enable
            reg15_value |= 1 << 1

        if trigger_config.mode == "auto":
            # bit 4:
            # 0 -> external trigger
            # 1 -> auto-trigger
            reg15_value |= 1 << 4

        if (
            trigger_config.mode == "external"
            and trigger_config.input_type == "single-ended"
        ):
            # bit 7:
            # 0 -> differential
            # 1 -> single-ended
            reg15_value |= 1 << 7

        if (
            trigger_config.mode == "external"
            and trigger_config.polarity == "inverted"
        ):
            # bit 8:
            # 0 -> default polarity
            # 1 -> inverted polarity
            reg15_value |= 1 << 8

        #
        # Registers 16 / 18
        #
        if trigger_config.mode == "self":

            reg16_value = 0
            reg18_value = 0

        else:

            if trigger_config.window_ns <= 0:
                self.logger.error(
                    f"Invalid trigger window: {trigger_config.window_ns} ns"
                )
                return None

            if trigger_config.delay_ns < 0:
                self.logger.error(
                    f"Invalid trigger delay: {trigger_config.delay_ns} ns"
                )
                return None

            if trigger_config.window_ns % 5 != 0:
                self.logger.error(
                    f"Trigger window must be a multiple of 5 ns, "
                    f"got {trigger_config.window_ns}"
                )
                return None

            if trigger_config.delay_ns % 5 != 0:
                self.logger.error(
                    f"Trigger delay must be a multiple of 5 ns, "
                    f"got {trigger_config.delay_ns}"
                )
                return None

            reg16_value = trigger_config.window_ns // 5
            reg18_value = trigger_config.delay_ns // 5

        #
        # Register 31
        #
        # Fuori dall'auto trigger il registro 31 non viene azzerato: azzerarlo azzera anche la rate
        # del registro 28. Si scrive il valore di default del firmware, così non resta nemmeno la
        # condizione di un'acquisizione auto precedente.
        reg31_value = AUTO_TRIGGER_REG31_DEFAULT

        if trigger_config.mode == "auto":
            reg31_value = 0

            #
            # MAJORITY
            #
            if trigger_config.auto_logic == "majority":

                multiplicity = trigger_config.multiplicity

                if multiplicity is None:
                    self.logger.error(
                        "Missing multiplicity for auto majority trigger"
                    )
                    return None

                if multiplicity < 1 or multiplicity > 7:
                    self.logger.error(
                        f"Invalid auto-trigger multiplicity: {multiplicity}"
                    )
                    return None

                if multiplicity > len(normalized_channels):
                    self.logger.error(
                        f"Auto-trigger multiplicity {multiplicity} cannot be "
                        f"satisfied with only {len(normalized_channels)} "
                        f"effective channels: {normalized_channels}"
                    )
                    return None

                for bit in range(multiplicity):
                    reg31_value |= 1 << bit

            #
            # EXACT CHANNEL COMBINATION / AT LEAST THE SELECTED CHANNELS
            #
            elif trigger_config.auto_logic in {"exact", "atleast"}:

                auto_channels = trigger_config.auto_channels or []

                if not auto_channels:
                    self.logger.error(
                        f"Auto-trigger {trigger_config.auto_logic} requested without channels"
                    )
                    return None

                missing_channels = []

                for channel in auto_channels:
                    if channel not in normalized_channels:
                        missing_channels.append(channel)

                if missing_channels:
                    self.logger.error(
                        f"Auto-trigger {trigger_config.auto_logic} requires unavailable channels "
                        f"{missing_channels}. Effective channels are "
                        f"{normalized_channels}"
                    )
                    return None

                # bit 7 selects exact-channel logic, bit 8 at-least-these-channels logic
                reg31_value |= 1 << (7 if trigger_config.auto_logic == "exact" else 8)

                for channel in auto_channels:
                    reg31_value |= 1 << channel

            else:
                self.logger.error(
                    f"Invalid auto-trigger logic: "
                    f"{trigger_config.auto_logic}"
                )
                return None

        #
        # Register 19
        #
        reg19_value = channel_mask

        if trigger_config.save_external:
            reg19_value |= 1 << 7

        if trigger_config.save_auto:
            reg19_value |= 1 << 8

        #
        # Register 39
        #
        reg39_value = channel_mask

        if trigger_config.mode != "self":
            # During every triggered acquisition we keep both
            # external-trigger and auto-trigger rates enabled.
            reg39_value |= 1 << 7
            reg39_value |= 1 << 8

        #
        # Register 15, bits 15..9: auto-trigger coincidence window. Written only when it is
        # given, otherwise the value already in the register (e.g. from "rc coinc_window") is kept.
        #
        reg15_mask = TRIGGER_REG15_MASK

        if trigger_config.mode == "auto" and trigger_config.coincidence_window_ns is not None:
            reg15_mask |= COINC_WINDOW_REG15_MASK
            reg15_value |= coincidence_window_field(trigger_config.coincidence_window_ns)

        register_configuration = {
            "reg15": {
                "mask": reg15_mask,
                "value": reg15_value,
            },
            "registers": {
                16: reg16_value,
                18: reg18_value,
                19: reg19_value,
                31: reg31_value,
                39: reg39_value,
            },
        }

        self.logger.debug(
            f"Trigger register configuration built: "
            f"mode={trigger_config.mode}, "
            f"effective_channels={normalized_channels}, "
            f"configuration={register_configuration}"
        )

        return register_configuration
        

    def configure_acquisition_client(self, client_id: bytes, trigger_config: TriggerConfiguration, effective_channels: list[int],) -> bool:

        client_name = self.server_state.get_client_label(client_id)

        register_configuration = self._build_trigger_registers(
            trigger_config=trigger_config,
            effective_channels=effective_channels,
        )

        if register_configuration is None:
            self.logger.error(
                f"Cannot configure acquisition for client {client_name}: "
                "failed to build RC register configuration"
            )
            return False

        with self._session_lock:
            self._prepared_rc19.pop(client_id, None)

        # Il registro 19 resta a zero finché file e producer non sono pronti:
        # la maschera prevista viene conservata e scritta dopo lo START.
        if not self.disable_rc_channels(client_ids=[client_id]):
            return False

        intended_rc19 = register_configuration["registers"][19]
        register_configuration["registers"][19] = 0

        success = self.command_service.set_rc_acquisition_registers(
            client_id=client_id,
            rc_acq_dict=register_configuration,
            plane=CommandPlane.ACQUISITION,
            priority=2,
        )

        if not success:
            self.logger.error(
                f"Failed to configure acquisition RC registers "
                f"for client {client_name}"
            )
            return False

        # Time-to-peak (RC register 10): the calibration in ADC holds only for the TTP it was
        # taken with, so the value of the config is written at every start. A TTP scan writes
        # its own values after this.
        ttp = self.get_detector_ttp(client_id)

        if ttp is None:
            self.logger.warning(
                f"Client {client_name}: no TTP in the detector config, "
                "RC register 10 left at its current value"
            )
        elif not self.command_service.write_rc_register(
            client_id=client_id, address=10, value=ttp, plane=CommandPlane.ACQUISITION,
        ):
            self.logger.error(f"Client {client_name}: failed to write TTP register 10 = {ttp}")
            return False
        else:
            self.logger.info(f"Client {client_name}: RC register 10 (TTP) set to {ttp} from the detector config")

        with self._session_lock:
            self._prepared_rc19[client_id] = intended_rc19

        self.logger.info(
            f"Acquisition RC registers configured successfully "
            f"for client {client_name}: "
            f"channels={effective_channels}, "
            f"trigger_mode={trigger_config.mode}, "
            f"intended RC19={intended_rc19}"
        )

        return True

    def prepare_rc19_from_snapshot(self, client_id: bytes, snapshot_rc19: int | None, effective_channels: list[int]) -> bool:
        """
        Acquisition without writing the trigger registers (e.g. the pedestal): RC19 is
        disabled and the intended mask is kept for the enabling after START, like in
        configure_acquisition_client.

        The mask is the channel bits of effective_channels plus the non-channel bits of the
        RC19 that the client had before (snapshot_rc19), limited to the 9 bits of RC19 (the
        ones that save the triggers are 7 and 8).
        """

        client_name = self.server_state.get_client_label(client_id)

        if type(snapshot_rc19) is not int:
            self.logger.error(f"Cannot prepare RC19 for client {client_name}: no RC19 in the hardware snapshot")
            return False

        if not effective_channels or any(type(ch) is not int or not 0 <= ch <= 6 for ch in effective_channels):
            self.logger.error(f"Cannot prepare RC19 for client {client_name}: invalid effective channels {effective_channels!r}")
            return False

        channel_mask = 0
        for channel in effective_channels:
            channel_mask |= 1 << channel

        intended_rc19 = (snapshot_rc19 & 0x1FF & ~0x7F) | channel_mask

        with self._session_lock:
            self._prepared_rc19.pop(client_id, None)

        # RC19 stays at zero until file and producer are ready (see configure_acquisition_client).
        if not self.disable_rc_channels(client_ids=[client_id]):
            return False

        with self._session_lock:
            self._prepared_rc19[client_id] = intended_rc19

        self.logger.info(
            f"RC19 prepared without trigger configuration for client {client_name}: "
            f"channels={effective_channels}, intended RC19={intended_rc19}"
        )

        return True

    def configure_acquisition_end_client(self, client_id: bytes,) -> bool:
    
        client_name = self.server_state.get_client_label(client_id)

        register_configuration = {
            "reg15": {
                            "mask": TRIGGER_REG15_MASK,
                            "value": 0,
                        },

            "registers": {
                            16: 0,
                            18: 0,
                        },
        }

        success = self.command_service.set_rc_acquisition_registers(
            client_id=client_id,
            rc_acq_dict=register_configuration,
            plane=CommandPlane.ACQUISITION,
            priority=2,
        )

        if not success:
            self.logger.error(
                f"Failed to clear acquisition trigger configuration "
                f"for client {client_name}"
            )
            return False

        self.logger.info(
            f"Acquisition trigger configuration cleared "
            f"for client {client_name}"
        )

        return True

        

    def _resolve_numeric_id(self, client_id: bytes) -> str | None:
        identity = self.server_state.get_identity(client_id)
        if identity is None:
            self.logger.error(f"Cannot resolve numeric id: no identity for client {client_id!r}")
            return None

        mac_address = identity.get("mac_address")
        if mac_address is None:
            self.logger.error(f"Cannot resolve numeric id: no mac_address in identity for client {client_id!r}")
            return None

        numeric_id = self.mac_identity_registry.get_id_from_mac(mac_address)
        if numeric_id is None:
            self.logger.error(f"Cannot resolve numeric id for MAC {mac_address}")
            return None

        return str(numeric_id)


    def open_file_for_client(
        self,
        client_id: bytes,
        metadata: dict,
        acq_type: str,
        file_format: str = "csv", #"csv" or "bin"
        suffix: str = "",
        run_id=None,
        run_folder=None,
    ) -> dict | None:
        numeric_id = self._resolve_numeric_id(client_id)
        if numeric_id is None:
            return None

        client_identity = self.server_state.get_client_label(client_id)

        return self.data_receiver_service.open_file(
            client_id=numeric_id,
            client_identity=client_identity,
            metadata=metadata,
            file_format=file_format,
            acq_type=acq_type,
            suffix=suffix,
            run_id=run_id,
            run_folder=run_folder,
            confirmed=True,
        )

    def close_file_for_client(self, client_id: bytes) -> bool:
        numeric_id = self._resolve_numeric_id(client_id)
        if numeric_id is None:
            return False

        return self.data_receiver_service.close_file(numeric_id, confirmed=True)

    def _open_and_start_prepared_clients(
        self,
        client_ids: List[bytes],
        metadata_by_client: dict[bytes, dict],
        acq_type: str,
        file_format: str = "csv", #"csv" or "bin"
        suffix: str = "",
        run_id=None,
        run_folder: dict[bytes, Path] | None = None,
    ) -> tuple[list[bytes], list[bytes], dict[bytes, str]]:
        """Avvia i client già preparati nell'ordine verificato:
        file aperto e header scritto (OPEN_READY), START confermato del
        producer e, solo dopo, RC19 con la maschera prevista.

        Restituisce (client con file aperto, client con RC19 abilitato,
        errore per i client che non sono partiti)."""

        opened = []
        acquiring = []
        errors = {}
        masks = {}

        # Verifica della preparazione prima di aprire file o avviare producer.
        for client_id in client_ids:
            with self._session_lock:
                mask = self._prepared_rc19.get(client_id)

            if type(mask) is not int or not 0 < mask <= 0x1FF:
                errors[client_id] = "missing or invalid prepared RC19 mask"
                continue

            current = self.command_service.read_rc_register(
                client_id=client_id, address=19, plane=CommandPlane.ACQUISITION,
            )

            if current is None or current & 0x1FF:
                errors[client_id] = "RC19 must be disabled before OPEN_READY"
                continue

            if client_id not in metadata_by_client:
                errors[client_id] = "missing run metadata"
                continue

            # Stato noto prima di ogni avvio: STOP, RESET sw, impulso hw, RESET sw.
            # Il producer è vivo e RC19=0, quindi nulla è in transito.
            if not self._run_client_step(
                "Pre-acquisition reset",
                lambda cid: self.flush_client(client_id=cid),
                client_id,
            ):
                errors[client_id] = "pre-acquisition reset failed"
                continue

            masks[client_id] = mask

            # L'header descrive la misura prevista, non lo zero della preparazione.
            metadata_by_client[client_id]["status_reg19"] = mask

        for client_id, mask in masks.items():
            if self._stop_requested.is_set():
                errors[client_id] = "stopped before OPEN_READY"
                continue

            result = self.open_file_for_client(
                client_id=client_id,
                metadata=metadata_by_client[client_id],
                acq_type=acq_type,
                file_format=file_format,
                suffix=suffix,
                run_id=run_id,
                run_folder=run_folder.get(client_id) if run_folder is not None else None,
            )

            if result is None:
                errors[client_id] = "OPEN_READY failed or not confirmed"

                # Se la risposta è andata persa il file potrebbe essersi aperto.
                self.close_file_for_client(client_id=client_id)
                continue

            opened.append(client_id)

            if self._stop_requested.is_set():
                errors[client_id] = "stopped before producer START"
                continue

            numeric_id = self._resolve_numeric_id(client_id)

            if numeric_id is None or not self.data_receiver_service.start_producer(client_id=numeric_id):
                errors[client_id] = "producer START failed or not confirmed"
                continue

            if self._stop_requested.is_set():
                errors[client_id] = "stopped before RC19 enable"
                continue

            if not self.command_service.write_rc_register(
                client_id=client_id, address=19, value=mask, plane=CommandPlane.ACQUISITION,
            ):
                errors[client_id] = "RC19 enable failed after producer START"
                continue

            acquiring.append(client_id)
            self.logger.info(f"Acquisition enabled: client={client_id!r}, RC19={mask}")

        for client_id, error in errors.items():
            self.logger.error(f"Acquisition start failed: client={client_id!r}, reason={error}")

        return opened, acquiring, errors

    def _run_client_step(self, description: str, action: Callable[[bytes], bool], client_id: bytes) -> bool:
        """Esegue un passo di finalizzazione su un client: un'eccezione
        conta come fallimento di quel client e non interrompe gli altri."""
        try:
            return bool(action(client_id))
        except Exception:
            self.logger.exception(f"{description} raised for client {client_id!r}")
            return False

    def _close_lost_client(self, client_id: bytes, numeric_id: str | None) -> bool:
        """Short finalization of a client that is gone: only what the server can do
        without it. No RC19 disable, no flush/reset of the DMA, no trigger reset (they all
        go through the client). Stops the producer (best effort) and closes the file.

        `numeric_id` is resolved before the session: the control-plane loss forgets the
        identity of the client. Returns True if the file has been closed."""

        client_name = self.server_state.get_client_label(client_id)

        if numeric_id is None:
            self.logger.error(f"Lost client {client_name}: unknown numeric id, cannot close its file")
            return False

        self.logger.warning(f"Lost client {client_name}: short finalization (producer stop and file close only)")

        producer_stopped = self._run_client_step(
            "Producer stop (lost client)",
            lambda cid: self.data_receiver_service.stop_producer(client_id=numeric_id),
            client_id,
        )

        if not producer_stopped:
            self.logger.warning(f"Lost client {client_name}: producer STOP not confirmed, the board may still be sending")

        closed = self._run_client_step(
            "File close (lost client)",
            lambda cid: self.data_receiver_service.close_file(numeric_id, confirmed=True),
            client_id,
        )

        if closed:
            self.logger.info(f"Lost client {client_name}: file closed, the data are partial")
        else:
            self.logger.error(f"Lost client {client_name}: failed to close its file")

        return closed

    def stop_acq_all_clients(self, client_ids: List[bytes]) -> dict[bytes, bool]:
        results = {}

        for client_id in client_ids:
            ok = self._run_client_step("File close", lambda cid: self.close_file_for_client(client_id=cid), client_id)

            if not ok:
                client_name = self.server_state.get_client_label(client_id)
                self.logger.warning(f"Failed to close file for client {client_name}")

            results[client_id] = ok

        return results


    def begin_session(self) -> None:
        with self._session_lock:
            self._session_active = True
        self._session_complete_event.clear()
        self._stop_requested.clear()

    def request_stop(self) -> None:
        self._stop_requested.set()

    def wait_for_session_end(self, timeout: float | None = None) -> bool:
        return self._session_complete_event.wait(timeout=timeout)

    def get_last_finalize_success(self) -> bool:
        return self._last_finalize_success

    def close_session(self, success: bool, reason: str) -> None:
        if self.server_state.get_server_state() == ServerFSM.ACQUIRING:
            self.server_state.process_event(
                event=ServerFSMEvent.STOP_REQUESTED,
                reason=f"{reason} (stop requested)",
                source="acquisition_service.close_session",
            )
            
        if self.server_state.get_server_state() == ServerFSM.FINALIZING:
            if success:
                self.server_state.process_event(
                    event=ServerFSMEvent.FINALIZATION_SUCCEEDED,
                    reason=reason,
                    source="acquisition_service.close_session",
                )
            else:
                self.server_state.process_event(
                    event=ServerFSMEvent.FINALIZATION_FAILED,
                    reason=f"{reason} (finalization error)",
                    source="acquisition_service.close_session",
                )

        with self._session_lock:
            self._session_active = False
        self._last_finalize_success = success
        self._session_complete_event.set()

    def run_acquisition_session(
        self,
        client_ids: List[bytes],
        acq_type: str,
        file_format: str = "csv", #"csv" or "bin"
        acq_type_param=None,
        suffix: str = "",
        run_id=None,
        run_folder_clients: dict[bytes, "Path"] | None = None,
        duration: float | None = None,
        reason: str = "acquisition session completed",
        reset_trigger_config: bool = True,
        on_duration_elapsed: Callable[[], None] | None = None,
    ) -> AcquisitionSessionResult:
        """Esegue una acquisizione (apertura file, attesa, finalizzazione) e
        restituisce l'esito per ciascun client.

        Non gestisce il ciclo di vita della sessione (begin/close_session) né
        la FSM: spetta a chi la chiama. `on_duration_elapsed` viene invocata,
        nel thread corrente, solo se la durata termina senza uno STOP."""

        client_results = {
            client_id: AcquisitionClientResult()
            for client_id in client_ids
        }

        if not client_ids:
            self.logger.warning("Acquisition session requested without clients")
            return AcquisitionSessionResult(clients=client_results)

        # Resolved now: if the control plane of a client is lost its identity is forgotten
        numeric_ids = {client_id: self._resolve_numeric_id(client_id) for client_id in client_ids}

        with self._session_lock:
            self._session_clients = set(client_ids)

        lost_clients: dict[bytes, str] = {}

        try:
            metadata_by_client = self.build_run_metadata(
                client_ids=client_ids,
                acq_mode=self.server_state.get_mode(),
                acq_type=acq_type,
                acq_type_param=acq_type_param,
                run_id=run_id,
            )

            opened_client_ids, acquiring_client_ids, start_errors = self._open_and_start_prepared_clients(
                client_ids=client_ids,
                metadata_by_client=metadata_by_client,
                acq_type=acq_type,
                file_format=file_format,
                suffix=suffix,
                run_id=run_id,
                run_folder=run_folder_clients,
            )

            for client_id, client_result in client_results.items():
                client_result.opened = client_id in opened_client_ids
                client_result.error = start_errors.get(client_id)

            if not opened_client_ids:
                self.logger.error("No clients ready for acquisition (all OPEN failed)")
                return AcquisitionSessionResult(clients=client_results)


            with self._session_lock:
                self._acquiring_clients = set(acquiring_client_ids)
                lost_while_starting = self._all_acquiring_clients_lost_locked()

            # In case all clients were lost before starting
            if lost_while_starting:
                self.logger.warning("Every acquiring client was lost while starting: skipping the acquisition wait")
                self.request_stop()

            # La durata parte solo dopo l'abilitazione; se nessun client è partito
            # si passa direttamente alla finalizzazione.
            if acquiring_client_ids:
                if duration is not None and duration > 0:
                    stopped_early = self._stop_requested.wait(timeout=duration)
                    if stopped_early:
                        with self._session_lock:
                            lost = bool(self._lost_clients)
                        if lost:
                            self.logger.info("Acquisition stopped early: client(s) lost during the session")
                        else:
                            self.logger.info("Acquisition stopped early by request, before duration elapsed")
                    else:
                        self.logger.info(f"Acquisition duration ({duration}s) elapsed naturally")
                        if on_duration_elapsed is not None:
                            try:
                                on_duration_elapsed()
                            except Exception:
                                self.logger.exception("on_duration_elapsed callback failed")
                else:
                    self._stop_requested.wait()

            with self._session_lock:
                lost_clients = dict(self._lost_clients)

        except Exception:
            # Un errore imprevisto dopo l'apertura dei file o l'abilitazione di RC19
            # non deve lasciare canali abilitati né file aperti: finalizziamo
            # tutti i client richiesti e lasciamo propagare l'errore a chi chiama.
            self.logger.exception("Unexpected error during acquisition: finalizing the hardware")

            try:
                self.run_hardware_stop_and_flush(
                    client_ids=client_ids,
                    reason="unexpected error",
                    reset_trigger_config=reset_trigger_config,
                )
            except Exception:
                self.logger.exception("Hardware finalization after an unexpected error failed")

            raise

        finally:
            with self._session_lock:
                self._session_clients = set()
                self._acquiring_clients = set()
                self._lost_clients = {}
            

        # Clients still alive: complete finalization. Lost clients: only what the server can do.
        alive_client_ids = [client_id for client_id in opened_client_ids if client_id not in lost_clients]
        lost_opened_client_ids = [client_id for client_id in opened_client_ids if client_id in lost_clients]

        finalize_results = self.run_hardware_stop_and_flush(client_ids=alive_client_ids, reason=reason, reset_trigger_config=reset_trigger_config)

        for client_id in lost_opened_client_ids:
            finalize_results[client_id] = self._close_lost_client(client_id, numeric_ids.get(client_id))

        for client_id in opened_client_ids:
            finalized = finalize_results.get(client_id, False)
            client_results[client_id].finalized = finalized

            # The file of a lost client is partial: never a success, even if it has been closed
            if client_id in lost_clients:
                client_results[client_id].success = False
                client_results[client_id].error = f"client lost during the acquisition ({lost_clients[client_id]})"
                continue

            # Una finalizzazione riuscita non nasconde un errore di avvio.
            client_results[client_id].success = finalized and client_results[client_id].error is None

            if not finalized:
                client_results[client_id].error = "acquisition finalization failed"

        result = AcquisitionSessionResult(clients=client_results)

        self.logger.info(
            f"Acquisition session completed: requested={len(client_ids)}, "
            f"opened={len(opened_client_ids)}, "
            f"successful={len(result.successful_clients)}, "
            f"failed={len(result.failed_clients)}"
        )

        return result


    def run_hardware_stop_and_flush(self, client_ids: List[bytes], reason: str, reset_trigger_config: bool = True) -> dict[bytes, bool]:
        self.logger.info(f"Finalizing: {reason}")

        if not client_ids:
            self.logger.info("No active clients. Nothing to close")
            return {}

        results = {client_id: True for client_id in client_ids}

        for client_id in client_ids:
            if not self._run_client_step("RC19 disable", lambda cid: self.disable_rc_channels(client_ids=[cid]), client_id):
                results[client_id] = False

        self.logger.info("Pushing FIFO flush via register 15")
        for client_id, ok in self.flush_clients(client_ids=client_ids).items():
            if not ok:
                results[client_id] = False

        if reset_trigger_config:
            for client_id in client_ids:
                if not self._run_client_step("Trigger reset", lambda cid: self.configure_acquisition_end_client(client_id=cid), client_id):
                    results[client_id] = False
        else:
            self.logger.info("Trigger configuration preserved (multi-step acquisition, not the final point)")

        for client_id, ok in self.stop_acq_all_clients(client_ids=client_ids).items():
            if not ok:
                results[client_id] = False

        failed = [client_id for client_id, ok in results.items() if not ok]

        if not failed:
            self.logger.info("Finalization completed")
        else:
            self.logger.error(f"Finalization completed with errors: failed clients {failed!r}")

        return results

    def check_acquisition_busy(self) -> bool:
        state = self.server_state.get_server_state()
        return state in (ServerFSM.ACQUIRING, ServerFSM.FINALIZING)

    def get_receiver_exit_code(self) -> int | None:
        return self.data_receiver_service.get_exit_code()


    def _read_client_acq_registers(self, client_id: bytes) -> dict[int, int | None]:
        reply, reason = self.command_service.send_rc_command(
            client_id=client_id,
            command="rc_read_acq_registers",
            payload={"rc_acq_registers": ACQ_REGISTER_ADDRESSES},
            plane=CommandPlane.ACQUISITION,
        )

        if reply is None:
            self.logger.error(f"Failed to read acquisition RC registers for {client_id!r}: {reason}")
            return {addr: None for addr in ACQ_REGISTER_ADDRESSES}

        result = reply.payload.get("result", {})
        raw_values = result.get("value", {})

        return {int(address): value for address, value in raw_values.items()}

    def build_run_metadata(
        self,
        client_ids: list[bytes],
        acq_mode: str,
        acq_type: str,
        acq_type_param=None,
        run_id=None,
    ) -> dict[bytes, dict]:

        start_timestamp = int(time.time())

        start_timestamp_utc = (
            datetime.now(timezone.utc)
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )

        metadata_by_client = {}

        for client_id in client_ids:
            client_name = self.server_state.get_client_label(client_id)
            multipmt_configuration = self.command_service.get_multipmt_hardware_configuration(
                client_id=client_id,
                requested_channels="all",
                rc_flag=True,
                hv_flag=True,
                power_flag=True,
                serial_flag=True,
                plane=CommandPlane.ACQUISITION
            )

            if not multipmt_configuration.get("success", False):
                self.logger.error(
                    f"Error reading the hardware configuration of client {client_name}: "
                    f"{multipmt_configuration.get('errors')}. The header is written anyway, "
                    "with the values not read marked as unknown."
                )

            register_values = multipmt_configuration.get("registers") or {}
            serial_map_client = multipmt_configuration.get("serials") or {}
            hv_parameters = multipmt_configuration.get("hv_parameters") or {}
            channel_states = multipmt_configuration.get("channel_state") or {}
            power_states = multipmt_configuration.get("power_state") or {}

            configuration_identity = self.server_state.get_configuration_identity(client_id) or {}

            fixed_bad_channels = self.get_detector_fixed_bad_channels(client_id)

            threshold_mv_by_channel = {
                ch: hv_parameters.get(ch, {}).get("threshold") for ch in range(N_CHANNELS)
            }

            threshold_pe_by_channel = self._convert_mv_map_to_pe(
                client_id=client_id,
                threshold_mv_by_channel=threshold_mv_by_channel,
                serial_by_channel=serial_map_client,
            )

            metadata = {
                "version": 2,
                "timestamp_raw": start_timestamp,
                "timestamp_utc": start_timestamp_utc,
                "acquisition_mode": acq_mode,
                "acquisition_type": acq_type,
                "acq_type_param": (
                    acq_type_param
                    if acq_type_param is not None
                    else ""
                ),
                # Data, not a message: the run metadata keep the routing identity mpmt-<MAC>
                "client_id": client_id.decode("utf-8", errors="ignore"),
                "multipmt_id": configuration_identity.get("multipmt_id") or "",
                "batch_id": configuration_identity.get("batch_id") or "",
                "run_id": run_id if run_id is not None else "",
                "software_version": __version__,
                # Bit i set = channel i is fixed bad in the detector JSON; -1 if not known.
                "fixed_bad_mask": (
                    sum(1 << ch for ch in fixed_bad_channels)
                    if fixed_bad_channels is not None
                    else -1
                ),
            }

            for address in ACQ_REGISTER_ADDRESSES:
                value = register_values.get(address)

                metadata[f"status_reg{address}"] = (
                    value if value is not None else -1
                )

            for ch in range(N_CHANNELS):
                metadata[f"serial_pmt{ch}"] = (
                    serial_map_client.get(ch, "")
                )

                hv = hv_parameters.get(ch, {})

                metadata[f"voltage_ch{ch}"] = (
                    hv.get("voltage") if hv.get("voltage") is not None else -1
                )

                metadata[f"threshold_mv_ch{ch}"] = (
                    hv.get("threshold") if hv.get("threshold") is not None else -1
                )

                metadata[f"threshold_pe_ch{ch}"] = (
                    round(threshold_pe_by_channel[ch], 4) if ch in threshold_pe_by_channel else -1
                )

                metadata[f"hv_channel_state_ch{ch}"] = channel_states.get(ch, "unknown")
                metadata[f"hv_power_state_ch{ch}"] = power_states.get(ch, "unknown")

            metadata_by_client[client_id] = metadata

        return metadata_by_client


    def flush_client(self, client_id: bytes) -> bool:
        """Stop confirmed producer and reset DMA/FIFOs."""

        client_name = self.server_state.get_client_label(client_id)
        plane = CommandPlane.ACQUISITION

        reset_mask = 1 << 3
        # Bits 8..0 without 6 (read-only), plus the coincidence window (15..9): the reset keeps it.
        writable_mask = 0x1BF | COINC_WINDOW_REG15_MASK

        rc19 = self.command_service.read_rc_register(
            client_id=client_id,
            address=19,
            plane=plane,
        )

        if rc19 is None or rc19 & 0x1FF:
            self.logger.error(
                "Reset refused for %s: RC19=%r",
                client_name,
                rc19,
            )
            return False

        numeric_id = self._resolve_numeric_id(client_id)

        if numeric_id is None:
            return False

        # STOP comprende il drain previsto dal producer.
        # Procediamo soltanto dopo il relativo ACK.
        if not self.data_receiver_service.stop_producer(
            client_id=numeric_id
        ):
            return False

        previous = self.command_service.read_rc_register(
            client_id=client_id,
            address=15,
            plane=plane,
        )

        # Il primo reset software richiede hardware fuori reset.
        if previous is None or previous & reset_mask:
            self.logger.error(
                "Reset refused for %s: RC15=%r",
                client_name,
                previous,
            )
            return False

        # Conserviamo i bit scrivibili della configurazione,
        # escludendo richiesta di reset e vecchio flush.
        base_value = (
            previous
            & writable_mask
            & ~(reset_mask | (1 << 5))
        )

        held_value = base_value | reset_mask

        # Primo RESET software, con hardware accessibile.
        if not self.data_receiver_service.reset_producer(
            client_id=numeric_id
        ):
            return False

        hardware_ok = False
        released_ok = False

        try:
            if not self.command_service.write_rc_register(
                client_id=client_id,
                address=15,
                value=base_value,
                plane=plane,
            ):
                return False

            time.sleep(0.1)

            if not self.command_service.write_rc_register(
                client_id=client_id,
                address=15,
                value=held_value,
                plane=plane,
            ):
                return False

            # Durata dell'impulso hardware già collaudata.
            time.sleep(0.1)

            held = self.command_service.read_rc_register(
                client_id=client_id,
                address=15,
                plane=plane,
            )

            hardware_ok = (
                held is not None
                and (held & writable_mask) == held_value
            )

        except Exception:
            self.logger.exception(
                "Hardware reset failed for %s",
                client_name,
            )

        finally:
            # Tentiamo sempre il rilascio del reset hardware.
            try:
                released_ok = (
                    self.command_service.write_rc_register(
                        client_id=client_id,
                        address=15,
                        value=base_value,
                        plane=plane,
                    )
                )

            except Exception:
                self.logger.exception(
                    "Hardware reset release failed for %s",
                    client_name,
                )

        if not hardware_ok or not released_ok:
            return False

        time.sleep(0.1)

        released = self.command_service.read_rc_register(
            client_id=client_id,
            address=15,
            plane=plane,
        )

        if (
            released is None
            or (released & writable_mask) != base_value
        ):
            return False

        # Secondo RESET software dopo il rilascio hardware.
        if not self.data_receiver_service.reset_producer(
            client_id=numeric_id
        ):
            return False

        self.logger.info(
            f"Client {client_name}: "
            "producer and hardware reset confirmed."
        )

        return True

    def flush_clients(self, client_ids: List[bytes]) -> dict[bytes, bool]:
        return {
            client_id: self._run_client_step("Flush", lambda cid: self.flush_client(client_id=cid), client_id)
            for client_id in client_ids
        }


    def disable_rc_channels(self, client_ids: List[bytes] | None = None) -> bool:
        if client_ids is None:
            client_ids = self.command_service.list_clients_on_plane(CommandPlane.ACQUISITION)

        overall_success = True

        for client_id in client_ids:
            client_name = self.server_state.get_client_label(client_id)

            ok = self.command_service.write_rc_register(
                client_id=client_id, address=19, value=0, plane=CommandPlane.ACQUISITION,
            )

            if ok:
                self.logger.info(f"Client {client_name}: RC acquisition channels disabled")
            else:
                overall_success = False
                self.logger.error(f"Client {client_name}: failed to disable RC acquisition channels")

        return overall_success

    def get_active_clients(self) -> list[bytes]:
        return self.server_state.get_operational_clients()

    def resolve_batch_id(self, client_ids: List[bytes]) -> str | None:

        if not client_ids:
            return None

        client_id = client_ids[0]
        configuration_identity = self.server_state.get_configuration_identity(client_id) or {}

        batch_id = configuration_identity.get("batch_id")
        if batch_id:
            self.logger.info(f"Using batch_id from client configuration: {batch_id}")
            return batch_id

        multipmt_id = configuration_identity.get("multipmt_id")
        if multipmt_id:
            self.logger.info(f"No batch_id in client configuration. Using multipmt_id as acquisition folder id: {multipmt_id}")
            return multipmt_id

        return None

    def get_connected_clients(
        self,
        plane: CommandPlane = CommandPlane.ACQUISITION,
    ) -> list[bytes]:

        if plane == CommandPlane.CONTROL:
            return self.server_state.list_connected_clients()

        if plane == CommandPlane.ACQUISITION:
            return self.server_state.list_acquisition_clients()

        if plane == CommandPlane.MONITORING:
            return self.server_state.list_monitoring_clients()

        self.logger.error(
            f"Unsupported command plane: {plane!r}"
        )

        return []
        
    
    def get_client_run_folder(self, client_ids: List[bytes], acq_type: str, run_id: str | int | None):
        client_run_folder: dict[bytes, "Path"] = {}
        for client_id in client_ids:
            client_identity = self.server_state.get_client_label(client_id)
            client_run_folder[client_id] = self.data_receiver_service.get_run_folder(
                acq_type=acq_type, client_identity=client_identity, run_id=run_id
            )
        return client_run_folder


    def _all_acquiring_clients_lost_locked(self) -> bool:
        """True if some clients started and every one of them has been lost.
        Call it with _session_lock held."""
        return bool(self._acquiring_clients) and self._acquiring_clients <= set(self._lost_clients)

    def on_client_lost(self, client_id: bytes, plane: CommandPlane):
        """Listener of ClientLivenessService. It runs in the I/O thread of a manager:
        it must only update the state and set an Event, never wait for the network."""

        if plane == CommandPlane.MONITORING:
            return

        client_name = self.server_state.get_client_label(client_id)

        with self._session_lock:
            if client_id not in self._session_clients:
                self.logger.debug(f"Client {client_name} lost on the {plane.value} plane but not in the acquisition session, ignored")
                return

            if client_id in self._lost_clients:
                self.logger.debug(f"Client {client_name} already marked as lost in the acquisition session, ignored")
                return

            self._lost_clients[client_id] = f"client lost on the {plane.value} plane"

            was_acquiring = client_id in self._acquiring_clients
            remaining = len(self._acquiring_clients - set(self._lost_clients))
            all_lost = self._all_acquiring_clients_lost_locked()

        self.logger.warning(
            f"Client {client_name} lost during the acquisition session ({plane.value} plane): "
            f"was_acquiring={was_acquiring}, acquiring clients left={remaining}"
        )

        if all_lost:
            self.logger.warning("Every acquiring client has been lost: requesting the stop of the session")
            self.request_stop()
        else:
            self.logger.info(f"Acquisition session continues without client {client_name}")