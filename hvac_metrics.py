"""HVAC Load-Shift Metrics - AppDaemon app (read-only, zero HVAC actuation).

Establishes the *baseline* observability layer for the year-round HVAC load-shift
controller (see the project design doc). It is deliberately **read-only**: it
never touches a thermostat, tank setpoint, or compressor. Its only job is to
turn the raw data the house already logs into daily, controller-agnostic metrics
so we can (a) see how the plant behaves today and (b) measure any future
controller against a real "before" baseline.

Data sources
------------
* The two ``arctic_logger`` SQLite DBs (one per heat pump), read **read-only**
  (``?mode=ro&immutable=1``). Because the AppDaemon container runs as root and
  the DBs are root-owned, they open directly with no sudo. Every ~30 s row has
  ``realtime_power`` (W), ``thermal_power_w`` (W, signed), ``cop``, ``mode``
  (cooling/heating/idle), ``compressor_on`` (0/1) and ``outdoor_ambient_temp``.
* Home Assistant history (via ``get_history``) for per-zone air temperature and
  the electric-backup binary sensor.

What it produces
----------------
For each *local* day (America/Vancouver, DST-correct) it computes, per heat pump
and combined:

* electrical kWh, compressor run-hours, compressor starts,
* thermal kWh (split cooling / heating; gated on ``compressor_on`` because
  ``thermal_power_w`` reads a stale non-zero value on idle rows),
* thermal-weighted COP (thermal kWh / electrical kWh),
* mode-split hours (cooling / heating / idle),
* **controller-agnostic distributions**: electrical kWh and run-minutes bucketed
  by hour-of-day and by ambient-temperature bin. These raw bins are the durable
  record - any future definition of "high-COP window" / "shift fraction" can be
  recomputed from them without rewriting history.

Plus per-zone indoor min/avg/max and electric-backup run-hours (target: 0).

Everything is stored in a local ``metrics.db`` (durable, reused by the ARX
prototype and dashboards) and the scalar dailies are published to HA via MQTT
discovery (mirroring ``arctic_logger``) so they get long-term statistics.

All behaviour is config-driven from ``hvac_metrics.yaml``.
"""

import json
import os
import sqlite3
from datetime import datetime, timedelta, date

import appdaemon.plugins.hass.hassapi as hass

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Py<3.9
    ZoneInfo = None

try:
    import paho.mqtt.client as mqtt
except ImportError:  # MQTT publishing is optional; DB is written regardless.
    mqtt = None


# ---------------------------------------------------------------------------
# Ambient-temperature bin edges (deg C). Chosen to span mountain winter
# (-30) through summer (35). Wide enough that a bin has meaningful sample
# counts; the raw per-bin kWh/runtime lets any window definition be applied
# after the fact. Edges are inclusive-low, exclusive-high; anything below the
# first / above the last falls into the end bins.
# ---------------------------------------------------------------------------
_AMBIENT_BIN_EDGES = [-30, -20, -15, -10, -5, 0, 5, 10, 15, 20, 25, 30, 35]

# Max seconds to credit to a single sample interval. Poll is ~30 s; if the
# logger was offline for minutes/hours the gap must NOT integrate as runtime or
# energy, so we cap dt. 90 s = 3x the nominal poll interval.
_MAX_SAMPLE_DT_S = 90.0

# Same idea for the live (temps_raw) source, whose cadence is the sampler's
# raw_log_interval_s (60 s by default) rather than the sniffer's ~30 s. Kept
# separate so the archive and live sources each get a 3x-cadence cap.
_MAX_RAW_SAMPLE_DT_S = 180.0

# The retired sniffer stored `mode` as a string. temps_raw is a REAL-valued
# table, so the live source encodes the Macon controller's `operation` enum
# numerically. Anything not heating/cooling counts as idle for mode-hours,
# which matches the old behaviour (it tested only == "cooling"/"heating").
_MODE_CODES = {"off": 0, "idle": 0, "heating": 1, "cooling": 2,
               "defrost": 3, "fault": 4, "unknown": -1}
_MODE_NAMES = {1: "heating", 2: "cooling", 3: "defrost", 4: "fault"}


# ---------------------------------------------------------------------------
# MQTT-published daily metrics (Home Assistant discovery). One retained JSON
# state topic; one discovery config per sensor. Kept flat/scalar so each gets
# proper long-term statistics.
#   (object_id, friendly, device_class, unit, source_key)
# ---------------------------------------------------------------------------
_MQTT_SENSORS = [
    ("electrical_kwh",        "Electrical Energy (day)",   "energy", "kWh", "electrical_kwh_total"),
    ("thermal_kwh",           "Thermal Energy (day)",      "energy", "kWh", "thermal_kwh_total"),
    ("cooling_kwh",           "Cooling Thermal (day)",     "energy", "kWh", "cooling_kwh_total"),
    ("heating_kwh",           "Heating Thermal (day)",     "energy", "kWh", "heating_kwh_total"),
    ("cop",                   "Thermal-Weighted COP (day)", None,    None,  "cop_day"),
    ("run_hours",             "Compressor Run Hours (day)", None,    "h",   "run_hours_total"),
    ("starts",                "Compressor Starts (day)",    None,    None,  "starts_total"),
    ("run_hours_hp1",         "HP1 Run Hours (day)",        None,    "h",   "run_hours_hp1"),
    ("run_hours_hp2",         "HP2 Run Hours (day)",        None,    "h",   "run_hours_hp2"),
    ("electrical_kwh_hp1",    "HP1 Electrical (day)",      "energy", "kWh", "electrical_kwh_hp1"),
    ("electrical_kwh_hp2",    "HP2 Electrical (day)",      "energy", "kWh", "electrical_kwh_hp2"),
    ("cooling_hours",         "Cooling Hours (day)",        None,    "h",   "cooling_hours_total"),
    ("heating_hours",         "Heating Hours (day)",        None,    "h",   "heating_hours_total"),
    ("shift_fraction",        "Shift Fraction (provisional)", None,  "%",   "shift_fraction_pct"),
    ("backup_run_hours",      "Electric Backup Run Hours (day)", None, "h",  "backup_run_hours"),
    ("ambient_min",           "Outdoor Min (day)",         "temperature", "\u00b0C", "ambient_min"),
    ("ambient_max",           "Outdoor Max (day)",         "temperature", "\u00b0C", "ambient_max"),
    ("ambient_avg",           "Outdoor Avg (day)",         "temperature", "\u00b0C", "ambient_avg"),
    ("date",                  "Metrics Date",               None,    None,  "date"),
]


class HvacMetrics(hass.Hass):

    # -------------------------------------------------------------- setup ---
    def initialize(self):
        app_dir = os.path.dirname(os.path.abspath(__file__))

        # Heat-pump DBs to roll up. Each: (hp_id, absolute path).
        hp_cfg = self.args.get("heat_pumps") or [
            {"hp_id": "hp1", "db_file": "arctic_log.db"},
            {"hp_id": "hp2", "db_file": "arctic_log_hp2.db"},
        ]
        self.heat_pumps = []
        arctic_dir = self.args.get(
            "arctic_dir",
            os.path.join(os.path.dirname(app_dir), "arctic_logger"),
        )
        for hp in hp_cfg:
            # db_file is the PRE-CUTOVER archive (written by the retired
            # arctic_logger sniffers). It is optional now: a heat pump may be
            # sourced live from HA entities instead (see `entities` below).
            dbf = hp.get("db_file")
            if dbf and not os.path.isabs(dbf):
                dbf = os.path.join(arctic_dir, dbf)
            # Live source: the Macon controller's own HA entities. When present
            # these are sampled into temps_raw by _raw_snapshot and the daily
            # rollup integrates them exactly like the old sniffer DB rows.
            ents = dict(hp.get("entities") or {})
            self.heat_pumps.append({
                "hp_id": hp["hp_id"], "db_file": dbf, "entities": ents,
            })

        self.metrics_db = self.args.get(
            "metrics_db", os.path.join(app_dir, "metrics.db"))

        # Timezone for local-day boundaries.
        tzname = self.args.get("timezone", "America/Vancouver")
        self.tz = ZoneInfo(tzname) if ZoneInfo else None

        # Zone climate entities whose current_temperature we summarise.
        self.zone_entities = self.args.get("zone_entities", [
            "climate.main_floor",
            "climate.master_bedroom",
            "climate.basement_bunk_rooms",
            "climate.ski_room",
            "climate.basement_master",
        ])
        self.backup_entity = self.args.get(
            "backup_entity", "binary_sensor.aeco_1988_backup_running")

        # Provisional "high-COP" hours (local) for the convenience shift_fraction
        # KPI only. The durable truth is the per-hour bins in metrics.db.
        self.night_hours = set(self.args.get(
            "night_hours", [22, 23, 0, 1, 2, 3, 4, 5, 6, 7]))

        # Ignore COP/thermal unless the compressor is really drawing (W).
        self.min_input_w = float(self.args.get("cop_min_input_w", 200.0))

        # How many days back to backfill on startup.
        self.backfill_days = int(self.args.get("backfill_days", 30))

        # --- Raw high-cadence temperature/plant logger -----------------------
        # HA's recorder keeps floor/zone temps at only ~5 pts/day for ~5 days
        # with no long-term statistics, which is far too sparse to ever fit a
        # data-driven (ARX) slab model. This read-only sampler snapshots the
        # slab/zone/weather signals into metrics.db at a fixed cadence so dense
        # history accrues from now on for the learning phase. NO actuation.
        self.raw_enabled = bool(self.args.get("raw_log_enabled", True))
        self.raw_interval_s = int(self.args.get("raw_log_interval_s", 60))
        self.raw_retention_days = int(self.args.get("raw_log_retention_days", 180))
        self.raw_floor_sensors = self.args.get("raw_floor_sensors", [
            "sensor.kitchen_bdl_temperature",
            "sensor.dining_room_bdl_temperature",
            "sensor.living_room_bdl_temperature",
            "sensor.foyer_bdl_temperature",
            "sensor.powder_room_bdl_temperature",
            "sensor.master_bedroom_bdl_temperature",
            "sensor.master_bedroom_closet_bdl_temperature",
            "sensor.master_bathroom_bdl_temperature",
            "sensor.ski_room_bdl_temperature",
        ])
        self.raw_weather_entity = self.args.get(
            "raw_weather_entity", "weather.forecast_home")

        # --- HVAC INPUT signals (the charge "cause") -------------------------
        # Per-HP electrical/thermal comes from the Macon controllers (see the
        # per-heat-pump `entities` map) and is high-rate -> polled with the
        # snapshot. The hydronic loop probes are YoLink,
        # EVENT-DRIVEN (report ~30 min or on a large change) -> logged on state
        # change, NOT polled, so we don't store stale duplicates at ~30-min true
        # resolution. Loop-probe entity_ids are mislabeled and HP1/HP2 were
        # physically swapped by a plumbing change, so the TRUE role is stored in
        # the `kind` column -> the ARX pull is immune to the entity_id mess.
        self.raw_hp_ids = [hp.get("hp_id") for hp in self.heat_pumps
                           if hp.get("hp_id")]
        self.raw_loop_probes = dict(self.args.get("raw_loop_probes", {
            "sensor.radiant_outflow_temperature": "hp1_to_buffer_supply",
            "sensor.hp1_to_buffer_tank_temperature": "hp2_to_buffer_supply",
            "sensor.backup_to_buffer_tank_temperature": "backup_to_buffer_supply",
            "sensor.heat_pump_out_temperature": "buffer_to_hp_return",
            "sensor.heat_pump_intake_temperature": "buffer_to_radiant_supply",
            "sensor.radiant_return_temperature": "radiant_to_buffer_return",
        }))
        # Computed plant sensors (update often enough to poll with the snapshot).
        self.raw_plant_polled = dict(self.args.get("raw_plant_polled", {
            "sensor.aeco_1988_tank_temperature": "buffer_tank_temp",
            "sensor.hp_1_delta_t": "hp1_delta_t",
            "sensor.hp_2_delta_t": "hp2_delta_t",
        }))
        # Thermux DS18B20 pipe probes (MQTT, high-cadence -> POLLED like the
        # plant sensors above). Dense per-zone return temps make per-zone charge
        # rate observable on every zone and on paired nights; main_floor also
        # has a supply probe (supply-return delta_t = direct charge rate). The
        # `kind` carries the true hydronic role for the ARX/predictor pull.
        self.raw_thermux_probes = dict(self.args.get("raw_thermux_probes", {
            "sensor.thermux_main_floor_supply": "main_floor_supply",
            "sensor.thermux_main_floor_return": "main_floor_return",
            "sensor.thermux_master_return": "master_bedroom_return",
            "sensor.thermux_ski_room_return": "ski_room_return",
            "sensor.thermux_basement_return": "basement_bunk_rooms_return",
            "sensor.thermux_basement_master_return_ada": "basement_master_return",
            "sensor.thermux_hp_1_supply": "hp1_supply",
            "sensor.thermux_hp_2_supply": "hp2_supply",
            "sensor.thermux_buffer_tank_return": "buffer_tank_return",
            "sensor.thermux_backup_supply": "backup_supply",
        }))

        # --- MQTT (HA discovery) ---------------------------------------------
        self.mqtt_enabled = bool(self.args.get("mqtt_enabled", False))
        self.mqtt_host = str(self.args.get("mqtt_host", ""))
        self.mqtt_port = int(self.args.get("mqtt_port", 1883))
        self.mqtt_user = self.args.get("mqtt_username")
        self.mqtt_pass = self.args.get("mqtt_password")
        self.mqtt_prefix = str(self.args.get("mqtt_discovery_prefix", "homeassistant"))
        self.mqtt_base = "hvac_metrics"
        self.mqtt_avail = self.mqtt_base + "/availability"
        self._mqtt = None

        self._init_db()
        if self.mqtt_enabled:
            self._mqtt_init()

        # Manual recompute trigger (recomputes recent days + republishes).
        self.listen_event(self._on_recompute, "hvac_metrics_recompute")

        # Daily rollup shortly after local midnight (compute *yesterday*).
        run_at = self.args.get("run_time", "00:10:00")
        try:
            self.run_daily(self._daily_rollup, run_at)
        except Exception as exc:  # noqa: BLE001
            self.log("run_daily(%s) failed: %s" % (run_at, exc), level="ERROR")

        # Backfill on startup a few seconds out so init finishes first.
        self.run_in(self._startup_backfill, 8)

        # Raw high-cadence sampler (dense slab/zone/weather history for ARX).
        if self.raw_enabled:
            try:
                self.run_every(self._raw_snapshot,
                               self._local_now() + timedelta(seconds=20),
                               self.raw_interval_s)
                self.log("Raw temp logger: every %ds, %d floor + %d zones + %d thermux -> temps_raw"
                         % (self.raw_interval_s, len(self.raw_floor_sensors),
                            len(self.zone_entities), len(self.raw_thermux_probes)))
            except Exception as exc:  # noqa: BLE001
                self.log("run_every(raw) failed: %s" % exc, level="ERROR")

            # Event-driven capture of the YoLink hydronic loop probes -- log
            # each actual report (polling would only store stale duplicates).
            for ent, role in self.raw_loop_probes.items():
                try:
                    self.listen_state(self._on_loop_change, ent)
                except Exception as exc:  # noqa: BLE001
                    self.log("listen_state(%s) failed: %s" % (ent, exc),
                             level="ERROR")
            live = [hp for hp in self.heat_pumps if hp.get("entities")]
            self.log("Loop probe logger: %d event-driven probes, %d live HP "
                     "controller(s) -> temps_raw"
                     % (len(self.raw_loop_probes), len(live)))

        live = sum(1 for hp in self.heat_pumps if hp.get("entities"))
        archive = sum(1 for hp in self.heat_pumps if hp.get("db_file"))
        self.log("HVAC Metrics started: %d heat pump(s) (%d live controller, "
                 "%d archive DB), metrics_db=%s, tz=%s"
                 % (len(self.heat_pumps), live, archive, self.metrics_db,
                    tzname))

    # ------------------------------------------------------------- helpers ---
    def _local_now(self):
        try:
            now = self.datetime(aware=True)
        except Exception:  # noqa: BLE001
            now = datetime.now()
        if self.tz and getattr(now, "tzinfo", None):
            return now.astimezone(self.tz)
        return now

    def _day_bounds_utc(self, d):
        """Return (start_utc, end_utc) datetimes for local calendar day *d*."""
        from datetime import timezone as _tz
        if self.tz:
            start_local = datetime(d.year, d.month, d.day, tzinfo=self.tz)
            end_local = start_local + timedelta(days=1)
            return (start_local.astimezone(_tz.utc), end_local.astimezone(_tz.utc))
        start_local = datetime(d.year, d.month, d.day)
        return (start_local, start_local + timedelta(days=1))

    def _day_bounds_local_naive(self, d):
        """Naive local-time day bounds for AppDaemon get_history (which rejects
        tz-aware datetimes and interprets naive ones as local time)."""
        start = datetime(d.year, d.month, d.day)
        return (start, start + timedelta(days=1))

    @staticmethod
    def _ambient_bin(t):
        if t is None:
            return "na"
        edges = _AMBIENT_BIN_EDGES
        if t < edges[0]:
            return "lt_%d" % edges[0]
        for i in range(len(edges) - 1):
            if edges[i] <= t < edges[i + 1]:
                return "%d_%d" % (edges[i], edges[i + 1])
        return "ge_%d" % edges[-1]

    # ------------------------------------------------------------------ DB ---
    def _init_db(self):
        con = sqlite3.connect(self.metrics_db, timeout=10)
        try:
            con.execute(
                "CREATE TABLE IF NOT EXISTS daily ("
                "date TEXT PRIMARY KEY,"
                "electrical_kwh_total REAL, electrical_kwh_hp1 REAL, electrical_kwh_hp2 REAL,"
                "thermal_kwh_total REAL, cooling_kwh_total REAL, heating_kwh_total REAL,"
                "run_hours_total REAL, run_hours_hp1 REAL, run_hours_hp2 REAL,"
                "starts_total INTEGER,"
                "cop_day REAL,"
                "cooling_hours_total REAL, heating_hours_total REAL, idle_hours_total REAL,"
                "shift_fraction_pct REAL,"
                "backup_run_hours REAL,"
                "ambient_min REAL, ambient_max REAL, ambient_avg REAL,"
                "by_hour_json TEXT, by_ambient_json TEXT, per_hp_json TEXT,"
                "computed_at TEXT)")
            con.execute(
                "CREATE TABLE IF NOT EXISTS zone_daily ("
                "date TEXT, zone TEXT, tmin REAL, tavg REAL, tmax REAL, samples INTEGER,"
                "PRIMARY KEY (date, zone))")
            con.execute(
                "CREATE TABLE IF NOT EXISTS temps_raw ("
                "ts TEXT NOT NULL, entity TEXT NOT NULL, kind TEXT NOT NULL, value REAL,"
                "PRIMARY KEY (ts, entity, kind))")
            con.execute(
                "CREATE INDEX IF NOT EXISTS ix_temps_raw_ts ON temps_raw(ts)")
            con.commit()
        finally:
            con.close()

    def _connect_ro(self, path):
        return sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True)

    # ----------------------------------------------------- raw temp logger ---
    @staticmethod
    def _as_float(v):
        try:
            f = float(v)
            if f != f or f in (float("inf"), float("-inf")):
                return None
            return f
        except (TypeError, ValueError):
            return None

    def _raw_snapshot(self, kwargs):
        """Snapshot slab/zone/weather signals into temps_raw (read-only)."""
        rows = []
        now = self._local_now()
        ts = now.replace(microsecond=0).isoformat()
        try:
            for ent in self.raw_floor_sensors:
                v = self._as_float(self.get_state(ent))
                if v is not None:
                    rows.append((ts, ent, "floor", v))
            for ent in self.zone_entities:
                air = self._as_float(
                    self.get_state(ent, attribute="current_temperature"))
                if air is not None:
                    rows.append((ts, ent, "air", air))
                sp = self._as_float(
                    self.get_state(ent, attribute="temperature"))
                if sp is not None:
                    rows.append((ts, ent, "setpoint", sp))
                act = self.get_state(ent, attribute="hvac_action")
                amap = {"cooling": 1.0, "heating": 2.0, "idle": 0.0, "off": 0.0}
                if act in amap:
                    rows.append((ts, ent, "hvac_action", amap[act]))
            if self.raw_weather_entity:
                ot = self._as_float(self.get_state(
                    self.raw_weather_entity, attribute="temperature"))
                if ot is not None:
                    rows.append((ts, self.raw_weather_entity, "out_temp", ot))
                cc = self._as_float(self.get_state(
                    self.raw_weather_entity, attribute="cloud_coverage"))
                if cc is not None:
                    rows.append((ts, self.raw_weather_entity, "cloud", cc))
            # HVAC INPUT: per-HP electrical/thermal/freq/state. Sourced from
            # each heat pump's configured `entities` map (the Macon controller
            # integration); the retired arctic sniffer used a fixed
            # sensor.arctic_<hp>_sniffer_* naming, which no longer exists.
            # mode/compressor/ambient are recorded so the daily rollup can be
            # reconstructed from temps_raw without the sniffer SQLite DBs.
            for hp in self.heat_pumps:
                hp_id = hp.get("hp_id")
                ents = hp.get("entities") or {}
                if not hp_id or not ents:
                    continue
                for key, kind in (("power", "%s_power" % hp_id),
                                  ("thermal", "%s_thermal" % hp_id),
                                  ("freq", "%s_freq" % hp_id),
                                  ("ambient", "%s_ambient" % hp_id)):
                    ent = ents.get(key)
                    if not ent:
                        continue
                    v = self._as_float(self.get_state(ent))
                    if v is not None:
                        rows.append((ts, ent, kind, v))
                # Enum -> numeric code (temps_raw.value is REAL).
                ent = ents.get("operation")
                if ent:
                    code = _MODE_CODES.get(
                        str(self.get_state(ent) or "").strip().lower())
                    if code is not None:
                        rows.append((ts, ent, "%s_mode" % hp_id, float(code)))
                # binary_sensor on/off -> 1/0.
                ent = ents.get("compressor")
                if ent:
                    st = str(self.get_state(ent) or "").strip().lower()
                    if st in ("on", "off"):
                        rows.append((ts, ent, "%s_compressor" % hp_id,
                                     1.0 if st == "on" else 0.0))
            # Computed plant signals (buffer tank temp, per-HP delta-T).
            for ent, kind in self.raw_plant_polled.items():
                v = self._as_float(self.get_state(ent))
                if v is not None:
                    rows.append((ts, ent, kind, v))
            # Thermux DS18B20 pipe probes (dense per-zone charge signal).
            for ent, kind in self.raw_thermux_probes.items():
                v = self._as_float(self.get_state(ent))
                if v is not None:
                    rows.append((ts, ent, kind, v))
        except Exception as exc:  # noqa: BLE001
            self.log("raw snapshot read failed: %s" % exc, level="WARNING")
            return
        self._write_raw(rows)

    def _on_loop_change(self, entity, attribute, old, new, kwargs):
        """Log one YoLink hydronic loop probe report (event-driven).

        These probes report ~every 30 min or on a large change, so we capture
        each actual report at its report time -- polling would only record
        stale duplicates. The TRUE hydronic role is stored in `kind` because
        the probe entity_ids are mislabeled (and HP1/HP2 physically swapped).
        """
        v = self._as_float(new)
        if v is None:
            return
        kind = self.raw_loop_probes.get(entity, "loop")
        ts = self._local_now().replace(microsecond=0).isoformat()
        self._write_raw([(ts, entity, kind, v)])

    def _write_raw(self, rows):
        """Idempotent bulk insert into temps_raw (PK ts,entity,kind)."""
        if not rows:
            return
        try:
            con = sqlite3.connect(self.metrics_db, timeout=10)
            try:
                con.executemany(
                    "INSERT OR REPLACE INTO temps_raw(ts, entity, kind, value) "
                    "VALUES (?,?,?,?)", rows)
                con.commit()
            finally:
                con.close()
        except Exception as exc:  # noqa: BLE001
            self.log("raw write failed: %s" % exc, level="WARNING")

    def _raw_prune(self):
        if not self.raw_enabled:
            return
        cutoff = (self._local_now()
                  - timedelta(days=self.raw_retention_days)).isoformat()
        try:
            con = sqlite3.connect(self.metrics_db, timeout=10)
            try:
                con.execute("DELETE FROM temps_raw WHERE ts < ?", (cutoff,))
                con.commit()
            finally:
                con.close()
        except Exception as exc:  # noqa: BLE001
            self.log("raw prune failed: %s" % exc, level="WARNING")

    # -------------------------------------------------------- computation ---
    @staticmethod
    def _empty_rollup():
        return {
            "electrical_kwh": 0.0, "thermal_kwh": 0.0,
            "cooling_kwh": 0.0, "heating_kwh": 0.0,
            "run_hours": 0.0, "starts": 0,
            "cooling_hours": 0.0, "heating_hours": 0.0, "idle_hours": 0.0,
            "by_hour_kwh": {}, "by_hour_min": {},
            "by_ambient_kwh": {}, "by_ambient_min": {},
            "ambient_sum": 0.0, "ambient_n": 0,
            "ambient_min": None, "ambient_max": None,
            "night_kwh": 0.0,
            "samples": 0,
        }

    def _rollup_hp_raw(self, hp_id, d):
        """Integrate one heat pump for local day *d* from temps_raw.

        This is the post-cutover source: the sniffer SQLite DBs are frozen, so
        the live Macon controller entities sampled by _raw_snapshot stand in.
        The sampler writes every kind for a tick under one identical `ts`, so
        pivoting on ts reproduces exactly the row shape _rollup_hp reads out of
        the archive, and both then run the same accounting in _integrate.

        NB: temps_raw.ts is LOCAL naive-offset ISO (see _raw_snapshot), not the
        UTC the archive uses -- so the day bounds here are local, not UTC.
        """
        res = self._empty_rollup()
        start_local = datetime(d.year, d.month, d.day,
                               tzinfo=self.tz) if self.tz else \
            datetime(d.year, d.month, d.day)
        end_local = start_local + timedelta(days=1)
        kinds = {
            "%s_power" % hp_id: "power",
            "%s_thermal" % hp_id: "thermal",
            "%s_mode" % hp_id: "mode",
            "%s_compressor" % hp_id: "compressor",
            "%s_ambient" % hp_id: "ambient",
        }
        try:
            con = sqlite3.connect(self.metrics_db, timeout=10)
            try:
                qmarks = ",".join("?" * len(kinds))
                cur = con.execute(
                    "SELECT ts, kind, value FROM temps_raw "
                    "WHERE ts >= ? AND ts < ? AND kind IN (%s) "
                    "ORDER BY ts ASC" % qmarks,
                    [start_local.isoformat(), end_local.isoformat()]
                    + list(kinds.keys()))
                pivot = {}
                for ts, kind, value in cur:
                    pivot.setdefault(ts, {})[kinds[kind]] = value
            finally:
                con.close()
        except Exception as exc:  # noqa: BLE001
            self.log("raw rollup failed for %s: %s" % (hp_id, exc),
                     level="WARNING")
            return res

        rows = []
        for ts in sorted(pivot):
            rec = pivot[ts]
            # The compressor kind is the post-cutover marker: temps_raw already
            # holds <hp>_power/_thermal/_freq going back to the sniffer era, but
            # only the Macon sampler writes _compressor/_mode/_ambient. Without
            # this guard the startup backfill would "successfully" roll up
            # pre-cutover days with no compressor state and clobber correct
            # archive-derived history with zero runtime/thermal.
            if "compressor" not in rec:
                continue
            try:
                epoch = datetime.fromisoformat(ts).timestamp()
            except ValueError:
                continue
            mode = _MODE_NAMES.get(int(rec["mode"])) if "mode" in rec else None
            rows.append((epoch, ts, rec.get("power"), rec.get("thermal"),
                         mode, 1 if rec.get("compressor") else 0,
                         rec.get("ambient")))
        return self._integrate(rows, res, _MAX_RAW_SAMPLE_DT_S)

    def _rollup_hp(self, path, start_utc, end_utc):
        """Integrate one heat pump's ARCHIVE DB over [start_utc, end_utc).

        Returns a dict of per-HP metrics + the per-hour / per-ambient bins.
        """
        res = self._empty_rollup()
        if not path or not os.path.exists(path):
            return res
        s_iso = start_utc.strftime("%Y-%m-%dT%H:%M:%S")
        e_iso = end_utc.strftime("%Y-%m-%dT%H:%M:%S")
        con = self._connect_ro(path)
        try:
            # epoch is the reliable numeric time key; ts is ISO UTC.
            rows = con.execute(
                "SELECT epoch, ts, realtime_power, thermal_power_w, mode, "
                "compressor_on, outdoor_ambient_temp "
                "FROM readings WHERE ts >= ? AND ts < ? ORDER BY epoch ASC",
                (s_iso, e_iso)).fetchall()
        finally:
            con.close()

        return self._integrate(rows, res, _MAX_SAMPLE_DT_S)

    def _integrate(self, rows, res, max_dt_s):
        """Accumulate metrics from a time-ordered sample series into *res*.

        Each row is (epoch, ts, power_w, thermal_w, mode, compressor_on,
        ambient_c). Shared by the archive DB and the live temps_raw sources so
        both produce identical accounting; they differ only in sample cadence,
        hence the caller-supplied *max_dt_s* gap cap.
        """
        prev = None
        prev_compr = 0
        for (epoch, ts, power, thermal, mode, compr, ambient) in rows:
            res["samples"] += 1
            power = power or 0.0
            thermal = thermal or 0.0
            compr = 1 if compr else 0

            # Compressor start = 0 -> 1 transition.
            if compr == 1 and prev_compr == 0:
                res["starts"] += 1
            prev_compr = compr

            # Ambient stats (all rows, independent of compressor).
            if ambient is not None:
                res["ambient_sum"] += ambient
                res["ambient_n"] += 1
                if res["ambient_min"] is None or ambient < res["ambient_min"]:
                    res["ambient_min"] = ambient
                if res["ambient_max"] is None or ambient > res["ambient_max"]:
                    res["ambient_max"] = ambient

            if prev is not None:
                dt = epoch - prev[0]
                if dt <= 0:
                    prev = (epoch, ts, power, thermal, mode, compr, ambient)
                    continue
                dt = min(dt, max_dt_s)
                # Use the *interval-leading* sample's state for the interval.
                p0 = prev[2] or 0.0
                th0 = prev[3] or 0.0
                mode0 = prev[4]
                compr0 = prev[5]
                amb0 = prev[6]
                # Local hour of the interval start.
                hour = self._local_hour(prev[1])

                # Electrical energy: trapezoidal on power (0 when off, so safe).
                e_wh = 0.5 * (p0 + power) * dt / 3600.0
                e_kwh = e_wh / 1000.0
                res["electrical_kwh"] += e_kwh

                # Mode-hours.
                hrs = dt / 3600.0
                if mode0 == "cooling":
                    res["cooling_hours"] += hrs
                elif mode0 == "heating":
                    res["heating_hours"] += hrs
                else:
                    res["idle_hours"] += hrs

                # Runtime + thermal only when the compressor was drawing.
                if compr0 == 1 and p0 >= self.min_input_w:
                    res["run_hours"] += hrs
                    th_kwh = abs(th0) * dt / 3600.0 / 1000.0
                    res["thermal_kwh"] += th_kwh
                    if mode0 == "cooling":
                        res["cooling_kwh"] += th_kwh
                    elif mode0 == "heating":
                        res["heating_kwh"] += th_kwh
                    res["by_hour_min"][hour] = res["by_hour_min"].get(hour, 0.0) + dt / 60.0
                    abin_r = self._ambient_bin(amb0)
                    res["by_ambient_min"][abin_r] = res["by_ambient_min"].get(abin_r, 0.0) + dt / 60.0

                # Energy bins (by hour / ambient) - keyed on interval start.
                res["by_hour_kwh"][hour] = res["by_hour_kwh"].get(hour, 0.0) + e_kwh
                abin = self._ambient_bin(amb0)
                res["by_ambient_kwh"][abin] = res["by_ambient_kwh"].get(abin, 0.0) + e_kwh
                if hour in self.night_hours:
                    res["night_kwh"] += e_kwh

            prev = (epoch, ts, power, thermal, mode, compr, ambient)

        return res

    def _local_hour(self, ts_iso):
        """Local hour-of-day (0-23) for a UTC ISO timestamp string."""
        try:
            s = ts_iso.replace("Z", "+00:00")
            dtv = datetime.fromisoformat(s)
            if self.tz and dtv.tzinfo:
                dtv = dtv.astimezone(self.tz)
            return dtv.hour
        except Exception:  # noqa: BLE001
            return -1

    def _merge_bins(self, dst, src):
        for k, v in src.items():
            dst[str(k)] = dst.get(str(k), 0.0) + v

    def compute_day(self, d):
        """Compute + persist all metrics for local calendar day *d* (date)."""
        start_utc, end_utc = self._day_bounds_utc(d)

        per_hp = {}
        tot = {
            "electrical_kwh": 0.0, "thermal_kwh": 0.0,
            "cooling_kwh": 0.0, "heating_kwh": 0.0,
            "run_hours": 0.0, "starts": 0,
            "cooling_hours": 0.0, "heating_hours": 0.0, "idle_hours": 0.0,
            "night_kwh": 0.0,
        }
        by_hour_kwh, by_hour_min = {}, {}
        by_ambient_kwh, by_ambient_min = {}, {}
        amb_sum, amb_n = 0.0, 0
        amb_min, amb_max = None, None

        for hp in self.heat_pumps:
            # Prefer the LIVE source (Macon controller entities sampled into
            # temps_raw). Fall back to the frozen sniffer archive for days that
            # predate the cutover, so historical metrics stay continuous.
            r = None
            if hp.get("entities"):
                r = self._rollup_hp_raw(hp["hp_id"], d)
                if not r["samples"]:
                    r = None
            if r is None:
                r = self._rollup_hp(hp["db_file"], start_utc, end_utc)
            per_hp[hp["hp_id"]] = {
                "electrical_kwh": round(r["electrical_kwh"], 4),
                "thermal_kwh": round(r["thermal_kwh"], 4),
                "run_hours": round(r["run_hours"], 4),
                "starts": r["starts"],
                "cooling_kwh": round(r["cooling_kwh"], 4),
                "heating_kwh": round(r["heating_kwh"], 4),
            }
            for k in ("electrical_kwh", "thermal_kwh", "cooling_kwh",
                      "heating_kwh", "run_hours", "starts",
                      "cooling_hours", "heating_hours", "idle_hours",
                      "night_kwh"):
                tot[k] += r[k]
            self._merge_bins(by_hour_kwh, r["by_hour_kwh"])
            self._merge_bins(by_hour_min, r["by_hour_min"])
            self._merge_bins(by_ambient_kwh, r["by_ambient_kwh"])
            self._merge_bins(by_ambient_min, r["by_ambient_min"])
            amb_sum += r["ambient_sum"]
            amb_n += r["ambient_n"]
            if r["ambient_min"] is not None:
                amb_min = r["ambient_min"] if amb_min is None else min(amb_min, r["ambient_min"])
            if r["ambient_max"] is not None:
                amb_max = r["ambient_max"] if amb_max is None else max(amb_max, r["ambient_max"])

        cop_day = (tot["thermal_kwh"] / tot["electrical_kwh"]
                   if tot["electrical_kwh"] > 0.01 else None)
        shift_pct = (100.0 * tot["night_kwh"] / tot["electrical_kwh"]
                     if tot["electrical_kwh"] > 0.01 else None)
        amb_avg = (amb_sum / amb_n) if amb_n else None
        start_local, end_local = self._day_bounds_local_naive(d)
        backup_h = self._backup_run_hours(start_local, end_local, start_utc, end_utc)

        hp1 = per_hp.get("hp1", {})
        hp2 = per_hp.get("hp2", {})
        row = {
            "date": d.isoformat(),
            "electrical_kwh_total": round(tot["electrical_kwh"], 4),
            "electrical_kwh_hp1": hp1.get("electrical_kwh", 0.0),
            "electrical_kwh_hp2": hp2.get("electrical_kwh", 0.0),
            "thermal_kwh_total": round(tot["thermal_kwh"], 4),
            "cooling_kwh_total": round(tot["cooling_kwh"], 4),
            "heating_kwh_total": round(tot["heating_kwh"], 4),
            "run_hours_total": round(tot["run_hours"], 4),
            "run_hours_hp1": hp1.get("run_hours", 0.0),
            "run_hours_hp2": hp2.get("run_hours", 0.0),
            "starts_total": int(tot["starts"]),
            "cop_day": round(cop_day, 3) if cop_day is not None else None,
            "cooling_hours_total": round(tot["cooling_hours"], 3),
            "heating_hours_total": round(tot["heating_hours"], 3),
            "idle_hours_total": round(tot["idle_hours"], 3),
            "shift_fraction_pct": round(shift_pct, 1) if shift_pct is not None else None,
            "backup_run_hours": round(backup_h, 3) if backup_h is not None else None,
            "ambient_min": round(amb_min, 1) if amb_min is not None else None,
            "ambient_max": round(amb_max, 1) if amb_max is not None else None,
            "ambient_avg": round(amb_avg, 1) if amb_avg is not None else None,
            "by_hour_json": json.dumps({"kwh": by_hour_kwh, "run_min": by_hour_min}),
            "by_ambient_json": json.dumps({"kwh": by_ambient_kwh, "run_min": by_ambient_min}),
            "per_hp_json": json.dumps(per_hp),
            "computed_at": datetime.utcnow().isoformat(),
        }
        self._persist_daily(row)
        self._compute_zones(d, start_local, end_local)
        return row

    def _persist_daily(self, row):
        cols = list(row.keys())
        con = sqlite3.connect(self.metrics_db, timeout=10)
        try:
            con.execute(
                "INSERT OR REPLACE INTO daily (%s) VALUES (%s)"
                % (",".join(cols), ",".join("?" * len(cols))),
                [row[c] for c in cols])
            con.commit()
        finally:
            con.close()

    # ------------------------------------------------------- zones + backup ---
    def _history(self, entity_id, start_utc, end_utc):
        try:
            data = self.get_history(entity_id=entity_id, start_time=start_utc,
                                    end_time=end_utc)
        except Exception as exc:  # noqa: BLE001
            self.log("get_history(%s) failed: %s" % (entity_id, exc),
                     level="WARNING")
            return []
        if not data:
            return []
        # AppDaemon returns a list-of-lists (one per entity).
        if isinstance(data[0], list):
            return data[0]
        return data

    def _compute_zones(self, d, start_local, end_local):
        con = sqlite3.connect(self.metrics_db, timeout=10)
        try:
            for ent in self.zone_entities:
                hist = self._history(ent, start_local, end_local)
                vals = []
                for h in hist:
                    attrs = h.get("attributes", {}) if isinstance(h, dict) else {}
                    ct = attrs.get("current_temperature")
                    if ct is None:
                        continue
                    try:
                        vals.append(float(ct))
                    except (TypeError, ValueError):
                        continue
                if not vals:
                    continue
                zone = ent.split(".", 1)[-1]
                con.execute(
                    "INSERT OR REPLACE INTO zone_daily "
                    "(date, zone, tmin, tavg, tmax, samples) VALUES (?,?,?,?,?,?)",
                    (d.isoformat(), zone, round(min(vals), 2),
                     round(sum(vals) / len(vals), 2), round(max(vals), 2),
                     len(vals)))
            con.commit()
        finally:
            con.close()

    def _backup_run_hours(self, start_local, end_local, start_utc, end_utc):
        hist = self._history(self.backup_entity, start_local, end_local)
        if not hist:
            return 0.0
        total = 0.0
        prev_t, prev_on = None, None
        for h in hist:
            if not isinstance(h, dict):
                continue
            st = h.get("state")
            when = h.get("last_changed") or h.get("last_updated")
            try:
                t = datetime.fromisoformat(str(when).replace("Z", "+00:00"))
            except Exception:  # noqa: BLE001
                continue
            if t < start_utc:
                t = start_utc  # clamp a pre-window state change to the window start
            if prev_t is not None and prev_on:
                total += (t - prev_t).total_seconds() / 3600.0
            prev_t, prev_on = t, (st == "on")
        # Tail: from last change to end of window if still on.
        if prev_t is not None and prev_on:
            total += (end_utc - prev_t).total_seconds() / 3600.0
        return total

    # ----------------------------------------------------------- schedules ---
    def _startup_backfill(self, kwargs):
        today = self._local_now().date()
        # Which days already computed?
        have = set()
        try:
            con = sqlite3.connect(self.metrics_db, timeout=10)
            have = {r[0] for r in con.execute("SELECT date FROM daily").fetchall()}
            con.close()
        except Exception:  # noqa: BLE001
            pass
        n = 0
        for i in range(1, self.backfill_days + 1):
            d = today - timedelta(days=i)
            if d.isoformat() in have:
                continue
            row = self.compute_day(d)
            if (row["electrical_kwh_total"] or 0) > 0 or (row["run_hours_total"] or 0) > 0:
                n += 1
        self.log("Backfill complete: %d new day(s) with activity computed." % n)
        # Publish the most recent completed day.
        self._publish_latest()

    def _daily_rollup(self, kwargs):
        d = self._local_now().date() - timedelta(days=1)
        self.compute_day(d)
        self.log("Daily rollup computed for %s" % d.isoformat())
        self._publish_latest()
        self._raw_prune()

    def _on_recompute(self, event_name, data, kwargs):
        days = int((data or {}).get("days", 3))
        today = self._local_now().date()
        for i in range(1, days + 1):
            self.compute_day(today - timedelta(days=i))
        # Also recompute the partial current day for a live view.
        self.compute_day(today)
        self.log("Recomputed last %d day(s) + today on request." % days)
        self._publish_latest()

    def _latest_row(self):
        con = sqlite3.connect(self.metrics_db, timeout=10)
        try:
            con.row_factory = sqlite3.Row
            r = con.execute(
                "SELECT * FROM daily ORDER BY date DESC LIMIT 1").fetchone()
            return dict(r) if r else None
        finally:
            con.close()

    # ---------------------------------------------------------------- MQTT ---
    def _mqtt_init(self):
        if mqtt is None:
            self.log("mqtt_enabled but paho-mqtt not installed - skipping.",
                     level="ERROR")
            self.mqtt_enabled = False
            return
        if not self.mqtt_host:
            self.log("mqtt_enabled but no mqtt_host - skipping.", level="ERROR")
            self.mqtt_enabled = False
            return
        try:
            client = mqtt.Client(client_id="hvac-metrics")
            if self.mqtt_user:
                client.username_pw_set(self.mqtt_user, self.mqtt_pass)
            client.will_set(self.mqtt_avail, "offline", qos=1, retain=True)
            client.on_connect = self._mqtt_on_connect
            self._mqtt = client
            client.connect(self.mqtt_host, self.mqtt_port, keepalive=60)
            client.loop_start()
            self.log("MQTT: connecting to %s:%d" % (self.mqtt_host, self.mqtt_port))
        except Exception as exc:  # noqa: BLE001
            self.log("MQTT connect failed: %s" % exc, level="ERROR")
            self.mqtt_enabled = False

    def _mqtt_on_connect(self, client, userdata, flags, rc):
        if rc != 0:
            self.log("MQTT connect rc=%s (non-zero=failure)" % rc, level="ERROR")
            return
        self._mqtt_publish_discovery()
        client.publish(self.mqtt_avail, "online", qos=1, retain=True)
        self.log("MQTT connected; discovery published for %d sensors."
                 % len(_MQTT_SENSORS))
        self._publish_latest()

    def _mqtt_device(self):
        return {
            "identifiers": ["hvac_metrics"],
            "name": "HVAC Load-Shift Metrics",
            "manufacturer": "hvac_metrics",
            "model": "baseline observability",
        }

    def _mqtt_publish_discovery(self):
        if not self._mqtt:
            return
        dev = self._mqtt_device()
        state_topic = self.mqtt_base + "/state"
        for oid, friendly, dclass, unit, key in _MQTT_SENSORS:
            cfg = {
                "name": friendly,
                "unique_id": "hvac_metrics_%s" % oid,
                "state_topic": state_topic,
                "value_template": "{{ value_json.%s }}" % key,
                "availability_topic": self.mqtt_avail,
                "device": dev,
            }
            if dclass:
                cfg["device_class"] = dclass
                cfg["state_class"] = "measurement"
            if unit:
                cfg["unit_of_measurement"] = unit
            topic = "%s/sensor/hvac_metrics/%s/config" % (self.mqtt_prefix, oid)
            self._mqtt.publish(topic, json.dumps(cfg), qos=1, retain=True)

    def _publish_latest(self):
        if not (self.mqtt_enabled and self._mqtt):
            return
        row = self._latest_row()
        if not row:
            return
        payload = {}
        for _oid, _f, _dc, _u, key in _MQTT_SENSORS:
            payload[key] = row.get(key)
        try:
            self._mqtt.publish(self.mqtt_base + "/state",
                               json.dumps(payload), qos=0, retain=True)
        except Exception as exc:  # noqa: BLE001
            self.log("MQTT state publish failed: %s" % exc, level="WARNING")

    def terminate(self):
        if self._mqtt:
            try:
                self._mqtt.publish(self.mqtt_avail, "offline", qos=1, retain=True)
                self._mqtt.loop_stop()
                self._mqtt.disconnect()
            except Exception:  # noqa: BLE001
                pass
