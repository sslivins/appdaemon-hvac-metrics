# appdaemon-hvac-metrics

Read-only HVAC load-shift metrics for Black Diamond Lodge (Sun Peaks). It never
touches a thermostat, tank setpoint or compressor. It turns the data the house
already logs into daily metrics per heat pump and combined: electrical and
thermal kWh, thermal-weighted COP, compressor run-hours and starts, mode-split
hours, and kWh / run-minutes binned by hour of day and by outdoor temperature.
It also records per-zone indoor min/avg/max and electric-backup run-hours.

Sources: the `arctic_logger` SQLite DBs (opened read-only) and Home Assistant
history. Results go to a local `metrics.db` and the daily scalars are published
to Home Assistant via MQTT discovery so they get long-term statistics.

- Config: `hvac_metrics.yaml` (MQTT password via `!secret arctic_mqtt_password`)
- Runtime state: `metrics.db`, `metrics_snap.db` (gitignored)
- Optional dependency: `paho-mqtt`
- Logging: `log: arctic_logger_log`, reusing the rotating log target that
  `appdaemon-arctic-logger` installs into `appdaemon.yaml`. That app must stay
  installed (even if disabled) or this app loses its log target.

Installed on appdaemon.bdl under `~/docker/appdaemon/conf/apps/hvac_metrics/`
