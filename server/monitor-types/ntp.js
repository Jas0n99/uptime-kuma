const { MonitorType } = require("./monitor-type");
const { log, UP, DOWN, PENDING } = require("../../src/util");
const dayjs = require("dayjs");
const dgram = require("dgram");
const { R } = require("redbean-node");

/**
 * NTP Monitor Type
 * Monitors NTP servers for availability, time accuracy, and quality metrics
 */
class NTPMonitorType extends MonitorType {
    
    name = "ntp";

    /**
     * @inheritdoc
     */
    async check(monitor, heartbeat, server) {
        const startTime = dayjs().valueOf();
        
        try {
            // Validate configuration
            if (!monitor.hostname) {
                throw new Error("Hostname is required");
            }

            const port = monitor.port || 123;
            const timeout = monitor.timeout || 10000;

            // Perform NTP query
            const ntpResult = await this.queryNTP(monitor.hostname, port, timeout);

            // Calculate response time
            // heartbeat.ping = dayjs().valueOf() - startTime;

            // Parse NTP response
            const {
                stratum,
                offset,
                rootDispersion,
                refid,
                roundTripDelay,
                leapIndicator
            } = ntpResult;

            // Use root dispersion for graphing (shows server clock quality, not network conditions)
            heartbeat.ping = rootDispersion;

            // Build message with refid change notification if applicable
            let refidNote = "";
            if (monitor.ntp_last_refid && refid !== monitor.ntp_last_refid) {
                refidNote = ` (RefID changed: ${monitor.ntp_last_refid} → ${refid})`;
            }

            // Store values for display and comparison
            heartbeat.msg = `Stratum: ${stratum}, RefID: ${refid}${refidNote}, Offset: ${offset.toFixed(3)}ms, Delay: ${roundTripDelay.toFixed(3)}ms, Dispersion: ${rootDispersion.toFixed(3)}ms`;

            // Check for stratum 16 (unsynchronized) - this is DOWN
            if (stratum === 16) {
                throw new Error(`NTP server is unsynchronized (stratum 16)`);
            }

            // Initialize status as UP
            heartbeat.status = UP;
            let warnings = [];

            // Check time offset thresholds
            const offsetError = monitor.ntp_time_offset_error || 1000;
            const absOffset = Math.abs(offset);

            if (absOffset >= offsetError) {
                throw new Error(`Time offset ${offset.toFixed(3)}ms exceeds error threshold ${offsetError}ms`);
            }

            // Check root dispersion thresholds
            const dispersionError = monitor.ntp_root_dispersion_error || 500;

            if (rootDispersion >= dispersionError) {
                throw new Error(`Root dispersion ${rootDispersion.toFixed(3)}ms exceeds error threshold ${dispersionError}ms`);
            }

            // Check stratum threshold (DOWN if >= threshold)
            const stratumThreshold = monitor.ntp_stratum_threshold || 5;

            if (stratum >= stratumThreshold) {
                throw new Error(`Stratum ${stratum} exceeds threshold ${stratumThreshold}`);
            }

            // Update stored values for next check
            await this.updateNTPMetrics(monitor.id, {
                stratum,
                offset,
                rootDispersion,
                refid,
                roundTripDelay
            });

        } catch (error) {
		// Monitor is DOWN
		throw error;  // or throw new Error(error.message);
        }
    }

    /**
     * Query an NTP server
     * @param {string} hostname - NTP server hostname or IP
     * @param {number} port - NTP server port (usually 123)
     * @param {number} timeout - Timeout in milliseconds
     * @returns {Promise<Object>} NTP response data
     */
    queryNTP(hostname, port, timeout) {
        return new Promise((resolve, reject) => {
            const client = dgram.createSocket(hostname.includes(":") ? "udp6" : "udp4");
            const ntpPacket = this.createNTPPacket();
            const t1 = Date.now() + 2208988800000; // NTP timestamp (milliseconds since 1900)

            let timeoutHandle = setTimeout(() => {
                client.close();
                reject(new Error("NTP request timeout"));
            }, timeout);

            client.on("error", (err) => {
                clearTimeout(timeoutHandle);
                client.close();
                reject(new Error(`UDP socket error: ${err.message}`));
            });

            client.on("message", (msg) => {
                clearTimeout(timeoutHandle);
                const t4 = Date.now() + 2208988800000; // Receive timestamp
                
                try {
                    const result = this.parseNTPPacket(msg, t1, t4);
                    client.close();
                    resolve(result);
                } catch (err) {
                    client.close();
                    reject(err);
                }
            });

            // Send NTP request
            client.send(ntpPacket, 0, ntpPacket.length, port, hostname, (err) => {
                if (err) {
                    clearTimeout(timeoutHandle);
                    client.close();
                    reject(new Error(`Failed to send NTP request: ${err.message}`));
                }
            });
        });
    }

    /**
     * Create an NTP client request packet (48 bytes)
     * @returns {Buffer} NTP packet
     */
    createNTPPacket() {
        const packet = Buffer.alloc(48);
        
        // Byte 0: LI (0), Version (3), Mode (3 = client)
        // 00 011 011 = 0x1B
        packet[0] = 0x1B;
        
        // Rest of packet is zeros (client request)
        return packet;
    }

    /**
     * Parse NTP response packet
     * @param {Buffer} msg - NTP response packet
     * @param {number} t1 - Client transmit timestamp (NTP format, milliseconds)
     * @param {number} t4 - Client receive timestamp (NTP format, milliseconds)
     * @returns {Object} Parsed NTP data
     */
    parseNTPPacket(msg, t1, t4) {
        if (msg.length < 48) {
            throw new Error("Invalid NTP packet: too short");
        }

        // Parse header
        const leapIndicator = (msg[0] >> 6) & 0x03;
        const version = (msg[0] >> 3) & 0x07;
        const mode = msg[0] & 0x07;
        const stratum = msg[1];
        const poll = msg[2];
        const precision = msg[3];

        // Parse root delay (32-bit signed fixed-point, seconds)
        const rootDelayRaw = msg.readInt32BE(4);
        const rootDelay = (rootDelayRaw / 65536) * 1000; // Convert to milliseconds

        // Parse root dispersion (32-bit unsigned fixed-point, seconds)
        const rootDispersionRaw = msg.readUInt32BE(8);
        const rootDispersion = (rootDispersionRaw / 65536) * 1000; // Convert to milliseconds

        // Parse reference ID
        let refid;
        if (stratum === 0 || stratum === 1) {
            // For stratum 0 or 1, refid is ASCII
            refid = msg.toString("ascii", 12, 16).replace(/\0/g, "").trim();
        } else {
            // For stratum 2+, refid is an IPv4 address
            refid = `${msg[12]}.${msg[13]}.${msg[14]}.${msg[15]}`;
        }

        // Parse timestamps (64-bit: 32-bit seconds + 32-bit fractional seconds since 1900)
        const t2 = this.parseNTPTimestamp(msg, 32); // Server receive
        const t3 = this.parseNTPTimestamp(msg, 40); // Server transmit

        // Calculate offset and delay
        // offset = ((T2 - T1) + (T3 - T4)) / 2
        // delay = (T4 - T1) - (T3 - T2)
        const offset = ((t2 - t1) + (t3 - t4)) / 2;
        const roundTripDelay = (t4 - t1) - (t3 - t2);

        return {
            leapIndicator,
            version,
            mode,
            stratum,
            poll,
            precision,
            rootDelay,
            rootDispersion,
            refid,
            offset, // Time offset in milliseconds
            roundTripDelay, // Round-trip delay in milliseconds
            t1,
            t2,
            t3,
            t4
        };
    }

    /**
     * Parse NTP timestamp from packet
     * @param {Buffer} msg - NTP packet
     * @param {number} offset - Offset in packet
     * @returns {number} Timestamp in milliseconds since 1900
     */
    parseNTPTimestamp(msg, offset) {
        const seconds = msg.readUInt32BE(offset);
        const fraction = msg.readUInt32BE(offset + 4);
        
        // Convert to milliseconds
        // Seconds since 1900 + fractional seconds
        return (seconds * 1000) + ((fraction * 1000) / 0x100000000);
    }

/**
 * Update NTP-specific metrics in database
 * @param {number} monitorId - Monitor ID
 * @param {Object} metrics - NTP metrics
 */
async updateNTPMetrics(monitorId, metrics) {
    const { stratum, offset, rootDispersion, refid, roundTripDelay } = metrics;
    
    await R.exec(
        "UPDATE `monitor` SET ntp_last_stratum = ?, ntp_last_offset = ?, ntp_last_dispersion = ?, ntp_last_refid = ?, ntp_last_delay = ? WHERE id = ?",
        [ stratum, offset, rootDispersion, refid, roundTripDelay, monitorId ]
    );
}

}

module.exports = {
    NTPMonitorType,
};

