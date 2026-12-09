from pathlib import Path
import re
import json
from server.utils.logger import get_logger


class JsonParser:

    CONFIG_FILES_FOLDER = Path(__file__).resolve().parents[1] / "multipmt_config_files"
    def __init__(self, multipmt_id:str, batch_id:str|int):
        
        self.logger = get_logger("json_parser")
        self.logger.debug("Json Parser initialized")

        self.multipmt_id = str(multipmt_id).lower()
        self.batch_id = self._normalize_batch_id(batch_id)

        self.config_file_path = None
        self.config_file = None

        self.config_files_folder = self._find_config_files_folder()
        self.config_file_path = self._find_config_file_path()

        if self.config_file_path is None or self.config_file is None:
            self.logger.error(
                f"No valid config file found for multipmt_id={self.multipmt_id}, "
                f"batch_id={self.batch_id}"
            )

    def _normalize_batch_id(self, batch_id: str | int) -> str:
        batch_id = str(batch_id).lower()

        if batch_id.startswith("batch_"):
            return batch_id

        return f"batch_{batch_id}"

    def _find_config_files_folder(
        self,
    ) -> Path | None:

        path = self.CONFIG_FILES_FOLDER

        if path.exists() and path.is_dir():
            self.logger.info(
                f"Found config files folder at: {path}"
            )
            return path

        self.logger.error(
            f"Config files folder not found at: {path}"
        )
        return None
    
    def _expected_filename(self) -> str:
        if self.multipmt_id and self.multipmt_id != "generic":
            return f"*{self.multipmt_id}*{self.batch_id}*.json"

        return f"*generic*calibration*{self.batch_id}*.json"
    
    def _find_config_file_path(self) -> Path | None:
        if self.config_files_folder is None:
            self.logger.error("Cannot search config file: config folder not found")
            return None

        expected_pattern = self._expected_filename()

        candidates = sorted(
            self.config_files_folder.rglob(expected_pattern)
        )

        if not candidates:
            self.logger.error(
                f"Config file not found. Expected pattern: {expected_pattern}"
            )
            return None

        for path in candidates:
            self.logger.info(f"Found candidate config file: {path}")

            self.config_file_path = path
            self.config_file = self._load()

            if self.config_file is None:
                self.logger.error(f"Cannot load candidate config file: {path}")
                self.config_file_path = None
                continue

            if self._validate_detector_metadata():
                self.logger.info(f"Config file validated: {path}")
                return path

            self.logger.warning(f"Metadata validation failed for candidate: {path}")
            self.config_file_path = None
            self.config_file = None

        self.logger.error(
            f"No valid config file found for pattern: {expected_pattern}"
        )
        return None
    
    def _validate_detector_metadata(
        self,
    ) -> bool:

        if self.config_file is None:
            return False

        detector = self.config_file.get(
            "detector",
            {},
        )

        batch_id = self._normalize_batch_id(
            detector.get(
                "batch_id",
                "",
            )
        )

        multipmt_id = str(
            detector.get(
                "multipmt_id",
                "",
            )
        ).lower()

        if batch_id != self.batch_id:
            self.logger.error(
                f"Detector batch mismatch: "
                f"{batch_id} != {self.batch_id}"
            )
            return False

        if self.multipmt_id != "generic":

            exact_match = (
                multipmt_id == self.multipmt_id
            )

            legacy_match = (
                multipmt_id.startswith(
                    self.multipmt_id
                )
            )

            if not exact_match and not legacy_match:
                self.logger.error(
                    f"Detector multiPMT mismatch: "
                    f"{multipmt_id} != "
                    f"{self.multipmt_id}"
                )
                return False

        return True
    
    def _load(self) -> dict | None:
        if self.config_file_path is None:
            self.logger.error(
                f"No config file path available for multipmt_id={self.multipmt_id}, "
                f"batch_id={self.batch_id}"
            )
            return None

        try:
            with self.config_file_path.open() as f:
                return json.load(f)
        except Exception as e:
            self.logger.error(f"Failed to load config file {self.config_file_path}: {e}")
            return None

    def load_pe_data(self) -> dict[int, float] | None:
        if self.config_file is None:
            self.logger.error("Cannot load PE data: config file not loaded")
            return None

        try:
            data = self.config_file["PE"]["data"]
        except KeyError:
            self.logger.error("Invalid config file structure: missing PE/data")
            return None

        pe_info = {}

        for ch, ch_data in data.items():
            try:
                pe_info[int(ch)] = ch_data["PE_ADC"]
            except KeyError:
                self.logger.error(f"Missing PE_ADC for channel {ch}")
                return None

        return pe_info

    def load_voltage_gain_data(self) -> dict[int, float]:
        if self.config_file is None:
            self.logger.error("Cannot load PE data: config file not loaded")
            return None
        
        try:
            data = self.config_file["gain"]["data"]
        except KeyError:
            self.logger.error("Invalid config file structure: missing gain/data")
            return None

        v_gain_info = {}

        for ch, ch_data in data.items():
            try:
                v_gain_info[int(ch)] = ch_data["voltage"]
            except KeyError:
                self.logger.error(f"Missing voltage for channel {ch}")
                return None

        return v_gain_info


    def load_threshold_parameters(self) -> dict[int, tuple[float, float]]:
        if self.config_file is None:
            self.logger.error("Cannot load PE data: config file not loaded")
            return None
        
        try:
            data = self.config_file["threshold"]["data"]
        except KeyError:
            self.logger.error("Invalid config file structure: missing threshold/data")
            return None

        thr_fit_parameters = {}

        for ch, ch_data in data.items():
            try:
                thr_fit_parameters[int(ch)] = (ch_data["m"], ch_data["q"])
            except KeyError:
                self.logger.error(f"Missing threshold for channel {ch}")
                return None

        return thr_fit_parameters


    def get_ch_configuration(self, pe_thr: int | float) -> dict[int, dict[str, float]] | None:
        if pe_thr <= 0:
            self.logger.error(f"Invalid PE threshold requested: {pe_thr}")
            return None

        thr_fit_parameters = self.load_threshold_parameters()
        pe_reference = self.load_pe_data()
        voltage_gain = self.load_voltage_gain_data()

        if thr_fit_parameters is None or pe_reference is None or voltage_gain is None:
            self.logger.error("Cannot build channel configuration: missing input data")
            return None

        ch_config = {}

        for ch, pe_adc in pe_reference.items():

            if ch not in thr_fit_parameters:
                self.logger.error(f"Missing threshold fit parameters for channel {ch}")
                return None

            if ch not in voltage_gain:
                self.logger.error(f"Missing voltage gain data for channel {ch}")
                return None

            m_ch, q_ch = thr_fit_parameters[ch]

            if m_ch == 0:
                self.logger.error(f"Invalid threshold fit for channel {ch}: m=0")
                return None

            adc_thr = pe_thr * pe_adc
            thr_value_mv = (adc_thr - q_ch) / m_ch
            voltage = voltage_gain[ch]

            ch_config[ch] = {
                "voltage": voltage,
                "threshold": thr_value_mv,
                "threshold_pe": pe_thr,
                "threshold_adc": adc_thr,
            }

        return ch_config


    def load_ttp(self) -> int | None:
        """Time-to-peak of the multiPMT (RC register 10): the delay, in 240 MHz clock cycles
        after the trigger, at which the firmware samples the pulse amplitude ("Energy").
        The calibration (SPE, PE_ADC, threshold m and q) holds only for this value.
        None when the config has no "ttp" section or the value is invalid."""
        if self.config_file is None:
            self.logger.error("Cannot load TTP: config file not loaded")
            return None

        section = self.config_file.get("ttp")
        if section is None:
            return None

        try:
            value = section["data"]["value"]
        except (KeyError, TypeError):
            self.logger.error("Invalid config file structure: missing ttp/data/value")
            return None

        if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value < 2**11:
            self.logger.error(f"Invalid TTP value in config file: {value!r} (expected an integer in 0..2047)")
            return None

        return value


    def get_json_serial_channel_map(self, ) -> dict[int, str]:
        if self.config_file is None:
            self.logger.error("Cannot load PE data: config file not loaded")
            return None
        
        try:
            data = self.config_file["serials"]["data"]
        except KeyError:
            self.logger.error("Invalid config file structure: missing threshold/data")
            return None
        
        json_serial_ch_info = {}
        
        for ch, _ in data.items():
            try:
                json_serial_ch_info[int(ch)] = data[str(ch)]
            except KeyError:
                self.logger.error(f"Missing serial number for channel {ch}")
                json_serial_ch_info[int(ch)] = "0"

        return json_serial_ch_info

    def load_fixed_bad_channels(
        self,
    ) -> list[int] | None:

        if self.config_file is None:
            self.logger.error(
                "Cannot load fixed bad channels: "
                "config file not loaded"
            )
            return None

        detector = self.config_file.get("detector", {},)

        raw_channels = detector.get("fixed_bad_channels", [],)

        if not isinstance(raw_channels, list):
            self.logger.error(
                "Invalid fixed_bad_channels: "
                "expected a list"
            )
            return None

        channels = []

        for value in raw_channels:
            try:
                channel = int(value)
            except (TypeError, ValueError):
                self.logger.error(
                    f"Invalid fixed bad channel: {value!r}"
                )
                return None

            if channel < 0 or channel >= 7:
                self.logger.error(
                    f"Fixed bad channel outside 0..6: "
                    f"{channel}"
                )
                return None

            channels.append(channel)

        return sorted(set(channels))


    def set_fixed_bad_channels(
        self,
        channels: list[int],
    ) -> bool:

        normalized = []

        for value in channels:
            try:
                channel = int(value)
            except (TypeError, ValueError):
                self.logger.error(
                    f"Invalid fixed bad channel: {value!r}"
                )
                return False

            if channel < 0 or channel >= 7:
                self.logger.error(
                    f"Fixed bad channel outside 0..6: "
                    f"{channel}"
                )
                return False

            normalized.append(channel)

        if self.config_file is None:
            return False

        detector = self.config_file.setdefault(
            "detector",
            {},
        )

        detector["fixed_bad_channels"] = sorted(
            set(normalized)
        )

        try:
            with self.config_file_path.open(
                "w",
                encoding="utf-8",
            ) as file:
                json.dump(
                    self.config_file,
                    file,
                    indent=4,
                )

        except Exception as exc:
            self.logger.error(
                f"Cannot save fixed bad channels: {exc}"
            )
            return False

        return True









    




