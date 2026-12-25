import crypto from 'node:crypto';
import { isSafeUrl } from '@tak-ps/node-safeurl';

/**
 * FlightHub 2 web socket client
 *
 * The FlightHub 2 web UI receives live device telemetry over a socket at
 * `/duplex/web` on the OpenAPI host. It is not documented by DJI - the protocol
 * was derived from the web application and may change without notice:
 *
 * 1. Authenticate with the Organization Key as the `x-user-token` query parameter
 * 2. Send a `biz_scope` subscription naming the Organization (mandatory - the
 *    server closes with code 4003 without it), an optional Project and the biz
 *    codes of interest. The server acknowledges with `biz_scope` & `ack_reply`
 * 3. `device_osd` messages arrive at ~2 Hz per online device with the Cloud API
 *    OSD object of the device in `data.host`
 * 4. `ping` text frames are answered with `pong`, messages flagged `need_reply`
 *    expect an `ack_reply` carrying their `msg_trace_id`
 */

export const DefaultCodes = ['device_osd', 'device_state', 'device_online', 'device_offline', 'device_update_topo'];

export type Telemetry = {
    sn: string;
    host: Record<string, unknown>;
    /** Organization & Project UUIDs the message was addressed to */
    to: string[];
};

export type DJISocketOptions = {
    /** OpenAPI base URL - the socket lives on the same host */
    url: string;
    key: string;
    organization: string;
    /** Skip the SSRF check of the socket host - local development only */
    unsafe?: boolean;
    project?: string;
    codes?: string[];
    /** Seconds between keepalive pings */
    ping?: number;
};

export type StreamOptions = {
    /** Closes the socket */
    signal: AbortSignal;
    onOpen?: () => void;
    onTelemetry: (telemetry: Telemetry) => void;
    /** Called every `interval` seconds while the socket is open */
    interval?: number;
    onInterval?: () => Promise<void> | void;
    onClose?: (code: number, received: number) => void;
};

function isObject(value: unknown): value is Record<string, unknown> {
    return typeof value === 'object' && value !== null;
}

export class DJISocket {
    readonly opts: DJISocketOptions;

    constructor(opts: DJISocketOptions) {
        this.opts = opts;
    }

    static url(base: string, key: string): URL {
        const url = new URL('/duplex/web', base);
        url.protocol = url.protocol === 'http:' ? 'ws:' : 'wss:';
        url.searchParams.set('x-user-token', key);
        return url;
    }

    /**
     * Subscribe & deliver telemetry until the signal aborts or the socket is closed or stops responding. Resolves with the number of telemetry messages received
     */
    async stream(opts: StreamOptions): Promise<number> {
        if (opts.signal.aborted) return 0;

        if (!this.opts.unsafe) {
            const { safe, reason } = await isSafeUrl(new URL('/duplex/web', this.opts.url).toString());
            if (!safe) throw new Error(`Blocked URL: ${reason ?? 'unsafe'}`);
        }

        const ws = new WebSocket(DJISocket.url(this.opts.url, this.opts.key));

        let received = 0;
        let heard = Date.now();

        const send = (message: Record<string, unknown>) => {
            if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
        };

        await new Promise<void>((resolve) => {
            const timers: NodeJS.Timeout[] = [];
            let finished = false;

            const finish = () => {
                if (finished) return;
                finished = true;
                for (const timer of timers) clearInterval(timer);
                opts.signal.removeEventListener('abort', finish);
                try {
                    ws.close();
                } catch {
                    // already closed
                }
                resolve();
            };

            opts.signal.addEventListener('abort', finish);

            const ping = (this.opts.ping ?? 15) * 1000;

            // Every ping is answered, so silence means that the connection was lost
            timers.push(setInterval(() => {
                if (Date.now() - heard < ping * 3) return;
                console.error('not ok - websocket stopped responding');
                finish();
            }, ping));

            ws.addEventListener('open', () => {
                send({
                    biz_code: 'biz_scope',
                    version: '1.0',
                    timestamp: Date.now(),
                    msg_trace_id: crypto.randomUUID(),
                    data: {
                        codes: this.opts.codes ?? DefaultCodes,
                        project: this.opts.project || '',
                        organization: this.opts.organization
                    }
                });

                if (finished) return;
                if (opts.onOpen) opts.onOpen();

                timers.push(setInterval(() => {
                    if (ws.readyState === WebSocket.OPEN) ws.send('ping');
                }, ping));

                if (opts.onInterval && opts.interval !== undefined && opts.interval > 0) {
                    const onInterval = opts.onInterval;
                    timers.push(setInterval(() => {
                        Promise.resolve(onInterval()).catch((err: unknown) => {
                            console.error('not ok - websocket interval:', err);
                        });
                    }, opts.interval * 1000));
                }
            });

            ws.addEventListener('message', (event) => {
                heard = Date.now();

                let message: unknown;

                try {
                    message = JSON.parse(String(event.data));
                } catch {
                    return;
                }

                if (!isObject(message)) return;

                if (Boolean(message.need_reply) && Boolean(message.msg_trace_id)) {
                    send({ biz_code: 'ack_reply', timestamp: Date.now(), data: { msg_trace_id: message.msg_trace_id } });
                }

                const data = message.data;
                if (message.biz_code !== 'device_osd' || !isObject(data) || typeof data.sn !== 'string') return;
                if (!isObject(data.host)) return;

                received++;

                opts.onTelemetry({
                    sn: data.sn,
                    host: data.host,
                    to: Array.isArray(message.to) ? message.to.map(String) : []
                });
            });

            ws.addEventListener('error', () => {
                console.error('not ok - websocket error');
            });

            ws.addEventListener('close', (event) => {
                if (opts.onClose) opts.onClose(event.code, received);
                finish();
            });
        });

        return received;
    }
}
