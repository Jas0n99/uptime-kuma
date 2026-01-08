-- patch-ntp-monitor.sql
-- Add NTP-specific fields to the monitor table

BEGIN TRANSACTION;

-- Columns to store last NTP query results
ALTER TABLE monitor ADD COLUMN ntp_last_stratum INTEGER DEFAULT NULL;
ALTER TABLE monitor ADD COLUMN ntp_last_offset REAL DEFAULT NULL;
ALTER TABLE monitor ADD COLUMN ntp_last_dispersion REAL DEFAULT NULL;
ALTER TABLE monitor ADD COLUMN ntp_last_refid TEXT DEFAULT NULL;
ALTER TABLE monitor ADD COLUMN ntp_last_delay REAL DEFAULT NULL;

-- Configuration thresholds
ALTER TABLE monitor ADD COLUMN ntp_stratum_threshold INTEGER DEFAULT 5;
ALTER TABLE monitor ADD COLUMN ntp_time_offset_threshold INTEGER DEFAULT 1000;
ALTER TABLE monitor ADD COLUMN ntp_root_dispersion_threshold INTEGER DEFAULT 500;
ALTER TABLE monitor ADD COLUMN ntp_alert_refid_change BOOLEAN DEFAULT 0;

COMMIT;
