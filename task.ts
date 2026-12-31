import type { Static, TSchema } from '@sinclair/typebox';
import { Type } from '@sinclair/typebox';
import type { Event } from '@tak-ps/etl';
import ETL, { SchemaType, handler as internal, local, fetch, Feature, DataFlowType, InvocationType } from '@tak-ps/etl';
import { DJIApi, DeviceState, deviceClass, stripNulls, validate } from './lib/dji-api.js';
import type { DevicePair, Project } from './lib/dji-api.js';
import { markers, markerToFeature } from './lib/dji-api-markers.js';
import { DJISocket } from './lib/dji-socket.js';
import type { Telemetry } from './lib/dji-socket.js';
import { OutputSchema, inferTracked, stateToFeatures } from './lib/features.js';
import type { Tracked } from './lib/features.js';
import { Ownership } from './lib/ownership.js';
import { every, sleep, within } from './lib/timers.js';
import { VideoStreams } from './lib/video.js';

/**
 * The Input Schema contains the environment object that will be requested via the CloudTAK UI
 * It should be a valid TypeBox object - https://github.com/sinclairzx81/typebox
 */
const InputSchema = Type.Object({
    'DJI_ORG_KEY': Type.String({
        description: 'FlightHub 2 Organization Key - My Organization > Organization Settings > FlightHub Sync (OpenAPI) > Organization Key'
    }),
    'DJI_API_URL': Type.String({
        default: 'https://es-flight-api-us.djigate.com',
        description: 'FlightHub 2 OpenAPI Base URL - Region specific, an Organization Key is only accepted by the region that issued it'
    }),
    'DJI_API_VERSION': Type.String({
        default: 'v2.0',
        enum: ['v2.0', 'v0.1'],
        description: 'FlightHub 2 OpenAPI Version - v0.1 is the path prefix of the OpenAPI V1.0 documentation'
    }),
    'DJI_PROJECTS': Type.Array(Type.Object({
        ProjectUUID: Type.String({ description: 'FlightHub 2 Project UUID' })
    }, {
        description: 'Limit to specific FlightHub 2 Projects - If empty all Projects in the Organization are used',
        display: 'table'
    }), {
        default: []
    }),
    'DJI_PROJECT_NAME': Type.String({
        default: '',
        description: 'Limit to FlightHub 2 Projects with this text in their name - Any text can be used & case is ignored, ie Current matches Current SAR Incident. If empty Projects are not limited by name'
    }),
    'INCLUDE_DOCKS': Type.Boolean({
        default: true,
        description: 'Submit DJI Dock locations'
    }),
    'INCLUDE_CONTROLLERS': Type.Boolean({
        default: true,
        description: 'Submit Remote Controller (Pilot) locations'
    }),
    'INCLUDE_OFFLINE': Type.Boolean({
        default: false,
        description: 'Request the last known state of devices that FlightHub 2 reports as offline'
    }),
    'INCLUDE_PINS': Type.Boolean({
        default: true,
        description: 'Submit the map pins, lines & polygons of each Project - including those dropped on a Remote Controller'
    }),
    'PINS_DISTRIBUTED_ONLY': Type.Boolean({
        default: false,
        description: 'Only submit pins from element groups that are distributed to Remote Controllers (App Shared & dji_app), skipping the Default group'
    }),
    'INCLUDE_VIDEO': Type.Boolean({
        default: true,
        description: 'Forward the live video of online aircraft to the CloudTAK Media Server & attach it to the aircraft - uses a FlightHub 2 stream converter per aircraft and may consume the livestream minutes of the plan'
    }),
    'DJI_WEBSOCKET': Type.Boolean({
        default: true,
        description: 'After the Thing Model snapshot, hold the FlightHub 2 web socket open until shortly before the Layer timeout and submit live telemetry as it arrives'
    }),
    'STREAM_INTERVAL': Type.Integer({
        default: 2,
        minimum: 1,
        description: 'Seconds between live telemetry submissions'
    }),
    'DEBUG': Type.Boolean({
        default: false,
        description: 'Print results in logs'
    })
});

type Env = Static<typeof InputSchema>;
type InputFeature = Static<typeof Feature.InputFeature>;

/**
 * The part of the Layer that is read repeatedly while streaming
 */
const LiveLayer = Type.Object({
    connection: Type.Union([Type.Null(), Type.Integer()]),
    enabled: Type.Boolean(),
    task: Type.String(),
    permissions: Type.Array(Type.String()),
    incoming: Type.Object({
        environment: Type.Unknown(),
        config: Type.Optional(Type.Unknown()),
        ephemeral: Type.Unknown()
    }, { additionalProperties: true })
}, { additionalProperties: true });

/**
 * What is known about the Organization, refreshed while streaming
 */
type Session = {
    projects: Static<typeof Project>[];
    known: Map<string, Tracked>;
    /** Every serial number in the Organization, if it could be determined */
    listed: Set<string> | undefined;
    /** When each device last sent telemetry */
    heard: Map<string, number>;
};

export default class Task extends ETL {
    static name = 'etl-dji-flight-hub'
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule ];
    static invocationDefaults = {
        schedule: { enabled: true, cron: 'rate(10 seconds)' }
    };

    /** Epoch milliseconds at which the invocation is terminated, derived from the Layer timeout if not set */
    end?: number;

    /** Milliseconds */
    timing = {
        settle: 1000,
        stale: 30 * 1000,
        heartbeat: 10 * 1000,
        // Heartbeat while waiting to be replaced
        handoff: 2 * 1000,
        // Reserved before the end to finish cleanly & before that to be replaced
        margin: 30 * 1000,
        refresh: 60 * 1000,
        video: 15 * 1000,
        stuck: 2 * 60 * 1000,
        reconnect: 1000,
        submit: 20 * 1000
    };

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow !== DataFlowType.Incoming) return Type.Object({});
        if (type === SchemaType.Input) return InputSchema;

        return OutputSchema;
    }

    dji(env: Env): DJIApi {
        return new DJIApi({
            url: env.DJI_API_URL,
            version: env.DJI_API_VERSION,
            key: env.DJI_ORG_KEY,
            unsafe: Boolean(process.env.DJI_UNSAFE_URLS)
        });
    }

    /**
     * Projects to track - every Project of the Organization unless limited by DJI_PROJECTS or DJI_PROJECT_NAME
     */
    async projects(env: Env, api: DJIApi): Promise<Static<typeof Project>[]> {
        const name = env.DJI_PROJECT_NAME.trim().toLowerCase();
        const projects = await api.projects();
        const named = projects.filter((project) => !name || project.name?.toLowerCase().includes(name));

        const limit = new Set(env.DJI_PROJECTS.map((project) => project.ProjectUUID.trim()));
        if (limit.size === 0) return named;
        if (name) return named.filter((project) => limit.has(project.uuid));

        return Array.from(limit).map((uuid) => {
            return projects.find((project) => project.uuid === uuid) ?? { uuid };
        });
    }

    included(env: Env, entry: Tracked): boolean {
        if (entry.device_class === 'dock' && !env.INCLUDE_DOCKS) return false;
        if (entry.device_class === 'controller' && !env.INCLUDE_CONTROLLERS) return false;
        return true;
    }

    /**
     * Every device of the tracked Projects, from the Project device lists and the
     * Organization device list which is the only source of aircraft flown from a
     * Remote Controller
     *
     * `listed` is every serial number returned by FlightHub, whether or not it is
     * tracked, or undefined if any of the lists could not be retrieved
     */
    async devices(
        env: Env,
        api: DJIApi,
        projects: Static<typeof Project>[]
    ): Promise<{ devices: Tracked[], listed: Set<string> | undefined }> {
        const tracked: Map<string, Tracked> = new Map();
        const listed: Set<string> = new Set();
        let complete = true;

        const list = (pair: Static<typeof DevicePair>) => {
            if (pair.gateway) listed.add(pair.gateway.sn);
            if (pair.drone) listed.add(pair.drone.sn);
        };
        const seen: Set<string> = new Set();

        const track = (pair: Static<typeof DevicePair>, project: Static<typeof Project>) => {
            let gateway = pair.gateway;

            // Aircraft flown from a Remote Controller are listed in the gateway slot
            if (gateway && deviceClass(gateway, 'dock') === 'drone') {
                if (!seen.has(gateway.sn)) {
                    seen.add(gateway.sn);
                    tracked.set(gateway.sn, { device_class: 'drone', device: gateway, project });
                }
                gateway = undefined;
            } else if (gateway && !seen.has(gateway.sn)) {
                seen.add(gateway.sn);
                const entry = { device_class: deviceClass(gateway, 'dock'), device: gateway, project };
                if (this.included(env, entry)) tracked.set(gateway.sn, entry);
            }

            if (pair.drone && !seen.has(pair.drone.sn)) {
                seen.add(pair.drone.sn);
                tracked.set(pair.drone.sn, {
                    device_class: 'drone',
                    device: pair.drone,
                    gateway,
                    project
                });
            }
        };

        for (const project of projects) {
            try {
                for (const pair of await api.projectDevices(project.uuid)) {
                    list(pair);
                    track(pair, project);
                }
            } catch (err) {
                complete = false;
                console.error(`not ok - project ${project.name || project.uuid}:`, err instanceof Error ? err.message : err);
            }
        }

        const pending: Static<typeof DevicePair>[] = [];
        for (const device_model_class of ['drone', 'airport'] as const) {
            try {
                for (const pair of await api.organizationDevices(device_model_class)) {
                    list(pair);

                    const sn = pair.gateway?.sn || pair.drone?.sn;
                    if (!sn || seen.has(sn)) continue;

                    seen.add(sn);
                    pending.push(pair);
                }
            } catch (err) {
                complete = false;
                console.error(`not ok - organization ${device_model_class} devices:`, err instanceof Error ? err.message : err);
            }
        }

        for (const pair of pending) {
            const sn = String(pair.gateway?.sn || pair.drone?.sn);
            const project = await api.deviceProject(sn, projects);

            if (project) {
                if (pair.gateway) seen.delete(pair.gateway.sn);
                if (pair.drone) seen.delete(pair.drone.sn);
                track(pair, project);
            } else if (env.DEBUG) {
                console.log(`ok - ${sn} is not in a tracked project`);
            }
        }

        return { devices: Array.from(tracked.values()), listed: complete ? listed : undefined };
    }

    /**
     * Thing Model of each device
     */
    async snapshot(env: Env, api: DJIApi, tracked: Tracked[]): Promise<Array<{ entry: Tracked, state: Static<typeof DeviceState> }>> {
        const states: Array<{ entry: Tracked, state: Static<typeof DeviceState> }> = [];

        const concurrency = 5;
        for (let i = 0; i < tracked.length; i += concurrency) {
            await Promise.all(tracked.slice(i, i + concurrency).map(async (entry) => {
                try {
                    const state = await api.deviceState(entry.device.sn, entry.project.uuid);

                    if (state) {
                        states.push({ entry, state });
                    } else if (env.DEBUG) {
                        console.log(`ok - ${entry.device.sn} did not report its state`);
                    }
                } catch (err) {
                    console.error(`not ok - device ${entry.device.sn}:`, err instanceof Error ? err.message : err);
                }
            }));
        }

        return states;
    }

    /**
     * Whether an HLS stream is being served, undefined if it could not be determined
     */
    async playable(hls: string): Promise<boolean | undefined> {
        try {
            const res = await within(10000, 'stream', fetch(hls, { method: 'GET' }));
            await res.text();

            if (res.ok) return true;
            return res.status === 404 ? false : undefined;
        } catch {
            return undefined;
        }
    }

    /**
     * Live video of aircraft, undefined if the Layer is not permitted to manage it
     */
    async video(api: DJIApi, ownership: Ownership): Promise<VideoStreams | undefined> {
        const layer = await this.fetchLayer();
        if (layer.connection === null) return undefined;

        for (const scope of ['video:read', 'video:create', 'video:update']) {
            if (await this.hasPermission(scope)) continue;
            console.log(`ok - skipping video, the Layer does not have the ${scope} permission`);
            return undefined;
        }

        return new VideoStreams({
            api,
            fetch: async (url, opts) => this.fetch(url, opts),
            playable: async (hls) => this.playable(hls),
            connection: layer.connection,
            layer: layer.id,
            state: ownership.video,
            stuckAfter: this.timing.stuck
        });
    }

    /**
     * Update the leases & stream converters, unless another invocation may be doing so
     */
    async reconcile(session: Session, ownership: Ownership, video: VideoStreams): Promise<void> {
        if (ownership.active) await video.reconcile(session.listed, session.projects.at(0)?.uuid);
    }

    /**
     * Map pins, lines & polygons of each Project
     */
    async pins(env: Env, api: DJIApi, projects: Static<typeof Project>[]): Promise<InputFeature[]> {
        const features: InputFeature[] = [];

        for (const project of projects) {
            try {
                for (const marker of await markers(api, project, { distributedOnly: env.PINS_DISTRIBUTED_ONLY })) {
                    const feat = markerToFeature(marker);

                    if (feat) {
                        features.push(feat);
                    } else if (env.DEBUG) {
                        console.log(`ok - element ${marker.element.id} has no usable geometry`);
                    }
                }
            } catch (err) {
                console.error(`not ok - pins for project ${project.name || project.uuid}:`, err instanceof Error ? err.message : err);
            }
        }

        return features;
    }

    /**
     * Submit live telemetry as it arrives until aborted, reconnecting if the socket is lost
     */
    async stream(
        env: Env,
        api: DJIApi,
        session: Session,
        ownership: Ownership,
        signal: AbortSignal,
        video?: VideoStreams
    ): Promise<void> {
        const latest: Map<string, Static<typeof DeviceState>> = new Map();
        const projectOf: Map<string, Static<typeof Project>> = new Map();
        const dirty: Set<string> = new Set();
        const limited = env.DJI_PROJECTS.length > 0 || env.DJI_PROJECT_NAME.trim() !== '';
        let flushing = false;

        const identify = (sn: string, state: Static<typeof DeviceState>): Tracked => {
            return session.known.get(sn) ?? inferTracked(sn, state, projectOf.get(sn));
        };

        const onTelemetry = (telemetry: Telemetry) => {
            const { sn } = telemetry;

            // The socket delivers the devices of every Project in the Organization
            if (limited && !session.projects.some((project) => telemetry.to.includes(project.uuid))) return;

            let state: Static<typeof DeviceState>;

            try {
                // Messages are partial, but those from before an absence no longer apply
                const recent = Date.now() - (session.heard.get(sn) ?? 0) < this.timing.refresh;
                state = validate(DeviceState, { ...recent ? latest.get(sn) : undefined, ...stripNulls(telemetry.host) });
            } catch (err) {
                if (env.DEBUG) console.log(`ok - ${sn} telemetry rejected:`, err instanceof Error ? err.message : err);
                return;
            }

            latest.set(sn, state);

            for (const uuid of telemetry.to) {
                const project = session.projects.find((entry) => entry.uuid === uuid);
                if (project) projectOf.set(sn, project);
            }

            session.heard.set(sn, Date.now());
            dirty.add(sn);
            video?.observe(identify(sn, state), state);
        };

        const flush = async () => {
            if (flushing || dirty.size === 0) return;
            flushing = true;

            try {
                const features: InputFeature[] = [];

                for (const sn of dirty) {
                    const state = latest.get(sn);
                    if (!state) continue;

                    const tracked = identify(sn, state);
                    if (this.included(env, tracked)) features.push(...stateToFeatures(tracked, state, true, video?.url(sn)));
                }

                dirty.clear();

                if (features.length > 0) await within(this.timing.submit, 'submission', this.submitFeatures(env, features));
            } catch (err) {
                console.error('not ok - stream submit:', err instanceof Error ? err.message : err);
            } finally {
                flushing = false;
            }
        };

        const socket = new DJISocket({
            url: api.url,
            key: api.key,
            organization: api.organization(session.projects),
            unsafe: api.unsafe
        });

        let wait = this.timing.reconnect;
        while (!signal.aborted) {
            const received = await socket.stream({
                interval: env.STREAM_INTERVAL,
                signal,
                onOpen: () => {
                    ownership.connected = true;
                    ownership.beat().catch((err: unknown) => {
                        console.error('not ok - heartbeat:', err instanceof Error ? err.message : err);
                    });
                },
                onTelemetry,
                onInterval: flush,
                onClose: (code, count) => {
                    console.log(`ok - websocket closed (${code}) after ${count} telemetry messages`);
                }
            });

            if (signal.aborted) break;

            wait = received > 0 ? this.timing.reconnect : Math.min(wait * 2, 30 * 1000);
            console.log(`ok - reconnecting websocket in ${wait}ms`);
            await sleep(wait, signal);
        }

        await flush();
    }

    async submitFeatures(env: Env, features: InputFeature[]): Promise<void> {
        const fc: Static<typeof Feature.InputFeatureCollection> = {
            type: 'FeatureCollection',
            features
        };

        if (env.DEBUG) console.log(JSON.stringify(fc));

        await this.submit(fc);
    }

    /**
     * Update the Projects & devices and submit everything that is not on the telemetry stream
     */
    async refresh(env: Env, api: DJIApi, session: Session, ownership: Ownership, video?: VideoStreams): Promise<void> {
        const first = session.projects.length === 0;

        session.projects = await this.projects(env, api);
        console.log(`ok - found ${session.projects.length} projects`);

        const { devices, listed } = await this.devices(env, api, session.projects);
        session.known = new Map(devices.map((entry) => [entry.device.sn, entry]));
        session.listed = listed;

        // The Thing Model has less detail than the telemetry of a device that is streaming
        const polled = devices.filter((entry) => {
            return (env.INCLUDE_OFFLINE || entry.device.device_online_status)
                && Date.now() - (session.heard.get(entry.device.sn) ?? 0) >= this.timing.refresh / 2;
        });
        console.log(`ok - found ${devices.length} devices (${polled.length} polled)`);

        const states = await this.snapshot(env, api, polled);

        for (const { entry, state } of states) {
            if (entry.device.device_online_status) video?.observe(entry, state);
        }

        // Video that is already live must be known before the first submission or it would be removed from the aircraft
        if (first && video) await this.reconcile(session, ownership, video);

        const features = states.flatMap(({ entry, state }) => {
            return stateToFeatures(entry, state, false, entry.device.device_online_status ? video?.url(entry.device.sn) : undefined);
        });

        if (env.INCLUDE_PINS) {
            const pins = await this.pins(env, api, session.projects);
            console.log(`ok - found ${pins.length} map elements`);
            features.push(...pins);
        }

        if (features.length > 0) await this.submitFeatures(env, features);
    }

    async track(env: Env, ownership: Ownership, changed: () => boolean, end: number): Promise<void> {
        const margin = Math.min(this.timing.margin, (end - Date.now()) / 4);
        const deadline = end - margin;
        const handoff = deadline - margin;

        const api = this.dji(env);
        const session: Session = { projects: [], known: new Map(), listed: undefined, heard: new Map() };
        const controller = new AbortController();
        const timer = setTimeout(() => { controller.abort(); }, deadline - Date.now());

        const stop = [every(() => {
            if (ownership.lost || ownership.handoff) return this.timing.handoff;
            if (!env.DJI_WEBSOCKET) return this.timing.heartbeat;
            return Math.min(this.timing.heartbeat, Math.max(handoff - Date.now(), 0));
        }, 'heartbeat', async () => {
            // Being replaced while streaming leaves no gap in the locations
            const request = env.DJI_WEBSOCKET && !ownership.handoff && Date.now() >= handoff;
            if (request) {
                ownership.handoff = true;
                console.log('ok - ready to be replaced');
            }

            await within(this.timing.heartbeat, 'update', ownership.beat());

            if (ownership.replaced) console.log('ok - replaced by another invocation');
            if (changed()) console.log('ok - the Layer was changed, finishing');
            if (ownership.replaced || changed()) controller.abort();
        })];

        try {
            const video = env.INCLUDE_VIDEO ? await this.video(api, ownership) : undefined;

            await this.refresh(env, api, session, ownership, video);

            if (!env.DJI_WEBSOCKET) return;

            stop.push(every(() => this.timing.refresh, 'refresh', async () => {
                if (ownership.active) await this.refresh(env, api, session, ownership, video);
            }));

            if (video) {
                stop.push(every(() => this.timing.video, 'video', async () => {
                    await this.reconcile(session, ownership, video);
                }));
            }

            await this.stream(env, api, session, ownership, controller.signal, video);
        } finally {
            clearTimeout(timer);
            await Promise.all(stop.map(async (fn) => fn()));
        }
    }

    async control(): Promise<void> {
        const env = await this.env(InputSchema);
        const layer = await this.fetchLayer();
        const end = this.end ?? Date.now() + layer.timeout * 1000;

        let original: string | undefined;
        let latest: string | undefined;

        const ownership = new Ownership({
            settle: this.timing.settle,
            stale: this.timing.stale,
            read: async () => {
                const { enabled, task, permissions, connection, incoming } = validate(LiveLayer, await this.fetch(`/api/layer/${layer.id}`), 'CloudTAK');

                latest = JSON.stringify([enabled, task, permissions, connection, incoming.environment, incoming.config]);
                original ??= latest;

                return incoming.ephemeral;
            },
            write: async (lock) => this.setEphemeral(lock)
        });

        if (!await ownership.claim()) {
            console.log('ok - another invocation is streaming');
            return;
        }

        try {
            await this.track(env, ownership, () => latest !== original, end);
        } finally {
            try {
                await ownership.release();
            } catch (err) {
                console.error('not ok - release:', err instanceof Error ? err.message : err);
            }
        }
    }
}

type LambdaContext = { getRemainingTimeInMillis: () => number };

await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}, context?: LambdaContext): ReturnType<typeof internal> {
    const task = new Task(import.meta.url);
    if (context) task.end = Date.now() + context.getRemainingTimeInMillis();

    return internal(task, event, context);
}
