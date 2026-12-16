import { Type } from '@sinclair/typebox';
import type { Static } from '@sinclair/typebox';
import type { DJIApi, DeviceState, StreamConverter } from './dji-api.js';
import { cameraIndexes, validate } from './dji-api.js';
import type { Tracked } from './features.js';

/**
 * Live video of aircraft
 *
 * Each aircraft has a CloudTAK video lease and a FlightHub stream converter that
 * pushes its camera to the RTMP URL of the lease
 */

const Lease = Type.Object({
    id: Type.Integer(),
    path: Type.String(),
    layer: Type.Optional(Type.Union([Type.Null(), Type.Integer()])),
    channel: Type.Optional(Type.Union([Type.Null(), Type.String()])),
    source_id: Type.Optional(Type.Union([Type.Null(), Type.String()])),
    expiration: Type.Union([Type.Null(), Type.String()])
}, { additionalProperties: true });

const LeaseList = Type.Object({
    total: Type.Integer(),
    items: Type.Array(Lease)
}, { additionalProperties: true });

const ProtocolURL = Type.Optional(Type.Object({ url: Type.String() }, { additionalProperties: true }));

const LeaseResponse = Type.Object({
    lease: Lease,
    protocols: Type.Object({ rtmp: ProtocolURL, hls: ProtocolURL }, { additionalProperties: true })
}, { additionalProperties: true });

// The longest lease a Layer may request
export const LeaseDuration = 60 * 60 * 24;
export const LeaseRenewal = 60 * 60 * 2;

export type VideoStreamsOptions = {
    api: DJIApi;
    /** Authenticated CloudTAK API request */
    fetch: (url: string, opts?: { method: string, body: string, headers: Record<string, string> }) => Promise<object>;
    connection: number;
    layer: number;
};

function host(url?: string): string | undefined {
    return url && URL.canParse(url) ? new URL(url).hostname : undefined;
}

export class VideoStreams {
    readonly opts: VideoStreamsOptions;

    /** Leases of the Layer by aircraft serial number */
    readonly leases: Map<string, Static<typeof Lease>> = new Map();
    /** Stream converters of the Organization by name */
    readonly converters: Map<string, Static<typeof StreamConverter>> = new Map();
    /** Outcome per aircraft, so that a failure is attempted once per invocation */
    readonly urls: Map<string, string | undefined> = new Map();

    constructor(opts: VideoStreamsOptions) {
        this.opts = opts;
    }

    name(sn: string): string {
        return `cloudtak-${this.opts.layer}-${sn}`;
    }

    async load(): Promise<void> {
        const limit = 100;
        for (let page = 0, total = 1; page * limit < total; page++) {
            const body = await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease?limit=${limit}&page=${page}`);
            const list = validate(LeaseList, body, 'CloudTAK');
            total = list.total;

            for (const lease of list.items) {
                if (lease.layer === this.opts.layer && lease.source_id) this.leases.set(lease.source_id, lease);
            }
        }

        for (const converter of await this.opts.api.streamConverters()) {
            if (converter.converter_name) this.converters.set(converter.converter_name, converter);
        }
    }

    /**
     * Delete the converters of aircraft that are no longer in the Organization. Only
     * those which push to a lease of this Layer are considered, as the same Layer ID
     * can exist in another CloudTAK deployment
     */
    async prune(listed: Set<string>, project: string): Promise<void> {
        for (const [sn, lease] of this.leases) {
            const converter = this.converters.get(this.name(sn));
            if (listed.has(sn) || !converter?.bypass_option?.url?.includes(lease.path)) continue;

            try {
                await this.opts.api.deleteStreamConverter(project, converter.converter_id);
                this.converters.delete(this.name(sn));
                console.log(`ok - deleted stream converter of ${sn}`);
            } catch (err) {
                console.error(`not ok - deleting stream converter of ${sn}:`, err instanceof Error ? err.message : err);
            }
        }
    }

    /**
     * Keep the lease of every aircraft with a converter alive, including those that are
     * offline, as FlightHub can start pushing before the next invocation
     */
    async renew(devices: Tracked[]): Promise<void> {
        for (const { device } of devices) {
            const lease = this.leases.get(device.sn);
            if (!lease || !this.expiring(lease) || !this.converters.has(this.name(device.sn))) continue;

            try {
                await this.extend(device.sn, lease);
            } catch (err) {
                console.error(`not ok - renewing video lease of ${device.sn}:`, err instanceof Error ? err.message : err);
            }
        }
    }

    expiring(lease: Static<typeof Lease>): boolean {
        if (lease.expiration === null) return false;

        const remaining = new Date(lease.expiration).getTime() - Date.now();
        return Number.isNaN(remaining) || remaining < LeaseRenewal * 1000;
    }

    async extend(sn: string, lease: Static<typeof Lease>): Promise<Static<typeof LeaseResponse>> {
        // The API clears the channel of a lease when it is omitted
        const res = await this.send('PATCH', `/${lease.id}`, {
            duration: LeaseDuration,
            channel: lease.channel ?? undefined
        });

        this.leases.set(sn, res.lease);
        return res;
    }

    async send(method: string, path: string, body: Record<string, unknown>): Promise<Static<typeof LeaseResponse>> {
        return validate(LeaseResponse, await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease${path}`, {
            method,
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body)
        }), 'CloudTAK');
    }

    async lease({ device }: Tracked): Promise<Static<typeof LeaseResponse>> {
        const lease = this.leases.get(device.sn);

        if (!lease) {
            const model = device.device_model?.name;

            return this.send('POST', '', {
                name: device.callsign || `${model || 'DJI'} ${device.sn}`,
                duration: LeaseDuration,
                source_id: device.sn,
                source_type: 'uas-rotor',
                source_model: `DJI ${model || ''}`.trim()
            });
        }

        if (this.expiring(lease)) return this.extend(device.sn, lease);

        return validate(
            LeaseResponse,
            await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease/${lease.id}`),
            'CloudTAK'
        );
    }

    /**
     * HLS URL of an online aircraft, creating its lease & converter if required.
     * Undefined until the payload index of a camera has been reported
     */
    async url(tracked: Tracked, state: Static<typeof DeviceState>): Promise<string | undefined> {
        const { device, device_class, project } = tracked;

        if (device_class !== 'drone' || !project.uuid) return undefined;
        if (this.urls.has(device.sn)) return this.urls.get(device.sn);

        const current = this.converters.get(this.name(device.sn))?.camera;
        const cameras = cameraIndexes(state);
        const camera = current && (cameras.length === 0 || cameras.includes(current)) ? current : cameras.at(0);
        if (!camera) return undefined;

        let url: string | undefined;
        try {
            url = await this.provision(tracked, camera);
        } catch (err) {
            console.error(`not ok - video of ${device.sn}:`, err instanceof Error ? err.message : err);
        }

        this.urls.set(device.sn, url);
        return url;
    }

    async provision(tracked: Tracked, camera: string): Promise<string> {
        const { device, project } = tracked;
        const { protocols } = await this.lease(tracked);

        const rtmp = protocols.rtmp?.url;
        const hls = protocols.hls?.url;
        if (!rtmp || !hls) throw new Error('Media Server must support RTMP & HLS');
        // CloudTAK only returns placeholders for the credentials of a secure lease
        if (rtmp.includes('{{')) throw new Error('Video lease must not be secure');

        const name = this.name(device.sn);
        const converter = this.converters.get(name);

        if (converter) {
            const target = converter.bypass_option?.url;

            if (target === rtmp && converter.camera === camera) {
                if (converter.auto_push_stream === false) {
                    await this.opts.api.enableStreamConverter(project.uuid, converter.converter_id);
                }

                return hls;
            }

            if (host(target) !== host(rtmp)) {
                throw new Error(`Stream converter ${name} pushes to another Media Server`);
            }

            await this.opts.api.deleteStreamConverter(project.uuid, converter.converter_id);
            this.converters.delete(name);
        }

        await this.opts.api.createStreamConverter(project.uuid, { name, sn: device.sn, camera, url: rtmp });
        console.log(`ok - created stream converter ${name} for camera ${camera}`);

        return hls;
    }
}
