import test from 'node:test';
import assert from 'node:assert';
import http from 'node:http';
import { WebSocketServer } from 'ws';
import type { AddressInfo } from 'node:net';
import type { Static } from '@sinclair/typebox';
import type { Feature } from '@tak-ps/etl';

process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';
process.env.DJI_UNSAFE_URLS = 'true';

const { default: Task } = await import('../task.js');

type FeatureCollection = Static<typeof Feature.InputFeatureCollection>;

type Mock = {
    base: string;
    requests: Array<{ url: string; project: string | undefined; request_id: string | undefined }>;
    states: Record<string, unknown>;
    osd: Array<Record<string, unknown>>;
    sockets: Array<{ token: string | null; sent: unknown[] }>;
    converters: Array<Record<string, unknown>>;
    /** Stream converter methods refused as if the plan did not include them */
    refused: string[];
    /** Store the converter but fail its creation, as FlightHub does if it cannot be started */
    broken: boolean;
    /** Do not answer pings */
    silent: boolean;
    writes: Array<{ method: string; url: string; project: string | undefined; body: unknown }>;
    /** Terminate every web socket */
    disconnect: () => void;
    close: () => Promise<void>;
};

const RC_SN = '9N9CN3G001313A';

const RC_OSD = {
    app_version: '', capacity_percent: 80, drc_state: 0, height: 0,
    latitude: 39.078575, longitude: -108.5374171,
    wireless_link: { '4g_quality': 65535, link_workmode: 1, sdr_quality: 0 }
};

const DRONE_OSD = {
    latitude: 39.0791, longitude: -108.5381, height: 1450.5, elevation: 48,
    attitude_head: 120, horizontal_speed: 4.2, vertical_speed: 0.5, home_distance: 95,
    mode_code: 3,
    battery: { capacity_percent: 61, remain_flight_time: 900, batteries: null },
    position_state: { gps_number: 14, rtk_number: 0, is_fixed: 0, quality: 5 },
    cameras: [{ payload_index: '88-0-0', camera_mode: 0, zoom_factor: 7, photo_state: 0 }],
    '88-0-0': {
        payload_index: '88-0-0', zoom_factor: 0.57,
        gimbal_yaw: 95, gimbal_pitch: -30, gimbal_roll: 0,
        measure_target_latitude: 39.0802, measure_target_longitude: -108.5363,
        measure_target_altitude: 1398.2, measure_target_distance: 213.7, measure_target_error_state: 0
    }
};

const PROJECT_A = '93df839d-ae74-4f04-842e-2f1f81c89a66';
const PROJECT_B = '03504ad1-3868-4fe2-b715-36ef6e16f549';

const DOCK = {
    sn: '7CTDM3D00BZNVZ',
    callsign: 'Test Dock',
    device_model: { key: '3-2-0', domain: '3', type: '2', sub_type: '0', name: 'DJI Dock 2', class: 'airport' },
    device_online_status: true,
    mode_code: 4,
    camera_list: null
};

const DOCK_DRONE = {
    sn: '1581F6Q8D242100CPWEK',
    callsign: '',
    device_model: { key: '0-91-1', domain: '0', type: '91', sub_type: '1', name: 'M3TD', class: 'drone' },
    device_online_status: true,
    mode_code: 5,
    camera_list: null
};

const CONTROLLER = {
    sn: '5YSZL260021E9A',
    callsign: 'Pilot 1',
    device_model: { key: '2-174-0', domain: '2', type: '174', sub_type: '0', name: 'DJI RC Plus 2', class: 'rc' },
    device_online_status: true
};

const OFFLINE_DRONE = {
    sn: '1581F8HGX253S00A05MQ',
    callsign: 'Matrice 4T',
    device_model: { key: '0-99-1', domain: '0', type: '99', sub_type: '1', name: 'M4T', class: 'drone' },
    device_online_status: false,
    mode_code: 14
};

const RC_DRONE = {
    sn: '1581F7FVC253H00D9BPW',
    callsign: 'Matrice 4E',
    device_model: { key: '0-99-0', domain: '0', type: '99', sub_type: '0', name: 'Matrice 4E', class: 'drone' },
    device_online_status: true,
    mode_code: 0,
    camera_list: null
};

const STATES: Record<string, unknown> = {
    [DOCK.sn]: {
        latitude: 22.793216926533837,
        longitude: 114.35782881713465,
        height: 49.58319854736328,
        heading: 112.0,
        mode_code: 'in_operation',
        drone_in_dock: 'outside',
        firmware_version: '10.01.3205',
        position_state: { gps_number: 9, rtk_number: 44, quality: 'gear_5' },
        sub_device: { device_sn: DOCK_DRONE.sn, device_online_status: 'power_on' }
    },
    [DOCK_DRONE.sn]: {
        latitude: 22.7951,
        longitude: 114.3601,
        height: 169.5,
        elevation: 120,
        attitude_head: -90,
        horizontal_speed: 12.5,
        vertical_speed: 0,
        home_distance: 310.2,
        mode_code: 'wayline_flight',
        battery: { capacity_percent: 76, remain_flight_time: 1500, batteries: null },
        position_state: { gps_number: 18, rtk_number: 30 },
        '81-0-0': { gimbal_pitch: -45, gimbal_roll: 0, gimbal_yaw: -170, payload_index: '81-0-0', zoom_factor: 2 }
    },
    [CONTROLLER.sn]: {
        latitude: 22.79,
        longitude: 114.35,
        height: 40,
        capacity_percent: 55
    },
    [OFFLINE_DRONE.sn]: {
        latitude: 0,
        longitude: 0,
        height: 0,
        mode_code: 'not_connected'
    },
    [RC_DRONE.sn]: {
        latitude: 39.07856625186832,
        longitude: -108.53742546323147,
        height: 1402.2998046875,
        elevation: 0,
        attitude_head: 50,
        horizontal_speed: 0,
        vertical_speed: 0,
        home_distance: 1.9255199432373047,
        mode_code: 'standby',
        battery: { capacity_percent: 46, remain_flight_time: 0, batteries: null },
        position_state: { gps_number: 13, rtk_number: 9, is_fixed: 'not_started', quality: '0' },
        drone_in_dock: null
    }
};

const MEDIA = 'media.example.com';

function converter(props: Record<string, unknown>) {
    return { state: 'initialized', code: 0, video: 'normal-0', schema: 'rtmp', auto_push_stream: true, ...props };
}

type TestLease = { id: number; path: string; layer: number; channel: string | null; source_id: string; expiration: string | null };

class Leases {
    items: TestLease[];
    requests: Array<{ method: string; url: string; body?: Record<string, unknown> }> = [];
    secure = false;
    /** Paths that the Media Server is receiving */
    live: Set<string> = new Set();

    constructor(items: TestLease[] = []) {
        this.items = items;
    }

    fetch = async (url: string | URL, opts: { method?: string; body?: unknown } = {}): Promise<object> => {
        const method = opts.method || 'GET';
        const body = typeof opts.body === 'string' ? JSON.parse(opts.body) as Record<string, unknown> : undefined;
        this.requests.push({ method, url: String(url), body });

        if (String(url).includes('?')) return { total: this.items.length, items: this.items };

        const expiration = new Date(Date.now() + 86400 * 1000).toISOString();
        let lease: TestLease;
        if (method === 'POST') {
            lease = { id: 100, path: 'new-path', layer: 1, channel: null, source_id: String(body?.source_id), expiration };
            this.items.push(lease);
        } else {
            lease = this.items.find((item) => item.id === Number(String(url).split('/').pop()))!;
            if (method === 'PATCH') lease.expiration = expiration;
        }

        return {
            lease,
            protocols: {
                rtmp: { name: 'RTMP', url: `rtmp://${MEDIA}:1935/${lease.path}${this.secure ? '?user={{username}}&pass={{password}}' : ''}` },
                hls: { name: 'HLS', url: `https://${MEDIA}:9997/stream/${lease.path}/index.m3u8` }
            }
        };
    };
}

function testLease(id: number, source_id: string, hours: number, channel: string | null = null): TestLease {
    return { id, path: `path-${id}`, layer: 1, channel, source_id, expiration: new Date(Date.now() + hours * 3600 * 1000).toISOString() };
}

async function mock(): Promise<Mock> {
    const state: Mock = {
        base: '',
        requests: [],
        states: structuredClone(STATES),
        osd: [
            { sn: RC_SN, host: RC_OSD, to: ['org', PROJECT_B] },
            { sn: '1581F7FVC253H00D9BPW', host: DRONE_OSD, to: ['org', PROJECT_B] },
            { sn: '1581F7FVC253H00D9BPW', host: { latitude: 39.0792, longitude: -108.5382, '88-0-0': { payload_index: '88-0-0', gimbal_yaw: 100, measure_target_error_state: 3, measure_target_latitude: 39.0802, measure_target_longitude: -108.5363 } }, to: ['org', PROJECT_B], delay: 1300 }
        ],
        sockets: [],
        converters: [],
        refused: [],
        broken: false,
        silent: false,
        writes: [],
        disconnect: () => {},
        close: async () => {}
    };

    const server = http.createServer((req, res) => {
        const url = new URL(req.url || '/', 'http://localhost');
        const header = (name: string): string | undefined => {
            const value = req.headers[name];
            return Array.isArray(value) ? value.join(',') : value || undefined;
        };

        const project = header('x-project-uuid');

        const json = (code: number, body: unknown) => {
            res.writeHead(code, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(body));
        };

        if (req.method !== 'GET') {
            let raw = '';
            req.on('data', (chunk: Buffer) => { raw += chunk.toString(); });
            req.on('end', () => {
                const body = raw ? JSON.parse(raw) as Record<string, unknown> : undefined;
                state.writes.push({ method: req.method || '', url: req.url || '', project, body });

                if (state.refused.includes(req.method || '')) {
                    json(200, { code: 200403, message: 'Forbidden' });
                    return;
                }

                const id = url.pathname.split('/').pop();
                const created = `created-${state.writes.length}`;
                if (req.method === 'POST' && body) {
                    state.converters.push(converter({
                        converter_id: created, converter_name: body.converter_name, sn: body.sn,
                        camera: body.camera_index, bypass_option: body.schema_option
                    }));
                } else if (req.method === 'DELETE') {
                    state.converters = state.converters.filter((c) => c.converter_id !== id);
                }

                if (req.method === 'POST' && state.broken) {
                    json(200, { code: 213025, message: 'createBaseVolcConverter fail: ' });
                    return;
                }

                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify(req.method === 'POST'
                    ? { code: 0, message: '', data: { converter_id: created } }
                    : { code: 0, message: '' }));
            });
            return;
        }

        state.requests.push({
            url: req.url || '',
            project,
            request_id: header('x-request-id')
        });

        if (!header('x-user-token')) {
            json(200, { code: 200401, message: 'X-User-Token not found or empty' });
            return;
        } else if (header('x-user-token') !== 'org-key') {
            json(200, { code: 200401, message: 'X-User-Token is invalid' });
            return;
        }

        const groups = url.pathname.match(/^\/map\/api\/v1\/workspaces\/([^/]+)\/element-groups$/);
        if (groups) {
            if (groups[1] !== PROJECT_A) {
                json(200, { code: 0, message: 'success', data: null });
                return;
            }

            const distributed = url.searchParams.get('is_distributed') === 'true';

            json(200, {
                code: 0,
                message: 'success',
                data: [
                    { id: 'g-app', name: 'dji_app', type: 7, is_distributed: true, elements: [] },
                    ...(distributed ? [] : [{
                        id: 'g-default', name: 'default', type: 1, is_distributed: false,
                        elements: [{
                            id: 'el-line', name: 'Route A', desc: '', source: 0, status: 1, display: 1,
                            resource: {
                                type: 1, user_name: 'Nicholas Ingalls', user_id: '1', remark: '',
                                content: { type: 'Feature', properties: { color: '#19BE6B', clampToGround: true }, geometry: { type: 'LineString', coordinates: [[-108.5376, 39.0784, 1393], [-108.5370, 39.0788, 1393]] } }
                            },
                            create_time: 1792442800000, update_time: 1792442900000
                        }]
                    }]),
                    {
                        id: 'g-share', name: 'share', type: 2, is_distributed: true,
                        elements: [{
                            id: '22cfe1ec-748c-4c6a-9ef1-58b263f53b9b', name: 'Nicholas Ingalls 4', desc: 'Staging area', source: 0, status: 1, display: 1,
                            resource: {
                                type: 0, user_name: 'Nicholas Ingalls', user_id: '1', remark: '',
                                content: { type: 'Feature', properties: { IsTransparent: false, clampToGround: false, color: '#2D8CF0', icon: 0, is3d: false }, geometry: { type: 'Point', coordinates: [-108.53760088936559, 39.078463577137946, 1393.2000732421875], breadCrumbs: null } }
                            },
                            create_time: 1792442846530, update_time: 1792442846530, elevation_load_status: 0, notify: false
                        }, {
                            id: 'el-poly', name: 'Search Area', desc: '', source: 0, status: 1, display: 1,
                            resource: {
                                type: 2, user_name: 'Nicholas Ingalls', user_id: '1', remark: '',
                                content: { type: 'Feature', properties: { color: '#E23C39' }, geometry: { type: 'Polygon', coordinates: [[-108.538, 39.078], [-108.537, 39.078], [-108.537, 39.079]] } }
                            },
                            create_time: 1792442850000, update_time: 1792442850000
                        }, {
                            id: 'el-bad', name: 'No fix', resource: { type: 0, content: { geometry: { type: 'Point', coordinates: [0, 0, 0] } } }
                        }]
                    }
                ]
            });
            return;
        }

        const path = url.pathname.replace(/^\/openapi\/(v2\.0|v0\.1)/, '');
        if (path === url.pathname) {
            json(404, { code: 404, message: 'not found' });
            return;
        }

        if (path === '/stream-converters') {
            if (state.refused.includes('GET')) {
                json(403, { code: 200403, message: 'Forbidden' });
                return;
            }

            json(200, {
                code: 0,
                message: 'OK',
                data: {
                    pagination: { page: 0, page_size: 0, total: state.converters.length },
                    list: state.converters.length > 0 ? state.converters : null
                }
            });
            return;
        }

        if (path === '/project') {
            if (url.searchParams.get('page') !== '1') {
                json(200, { code: 0, message: 'OK', data: { list: null } });
                return;
            }

            json(200, {
                code: 0,
                message: 'OK',
                data: {
                    list: [
                        { name: 'Project A', introduction: '', uuid: PROJECT_A, org_uuid: 'org' },
                        { name: 'Project B', introduction: '', uuid: PROJECT_B, org_uuid: 'org' }
                    ]
                }
            });
            return;
        }

        if (path === '/project/device') {
            if (project === PROJECT_A) {
                json(200, {
                    code: 0,
                    message: 'OK',
                    data: {
                        list: [
                            { gateway: DOCK, drone: DOCK_DRONE },
                            { gateway: CONTROLLER, drone: OFFLINE_DRONE }
                        ]
                    }
                });
                return;
            } else if (project === PROJECT_B) {
                json(200, { code: 0, message: 'OK', data: { list: null } });
                return;
            }

            json(200, { code: 200403, message: 'No permission for the project' });
            return;
        }

        if (path === '/device') {
            const device_model_class = url.searchParams.get('device_model_class');

            if (device_model_class === 'drone') {
                json(200, {
                    code: 0,
                    message: '',
                    data: { list: [{ gateway: RC_DRONE, drone: null }, { gateway: DOCK, drone: DOCK_DRONE }] }
                });
                return;
            } else if (device_model_class === 'airport') {
                json(200, { code: 0, message: '', data: { list: [{ gateway: DOCK, drone: DOCK_DRONE }] } });
                return;
            }

            json(200, { code: 210070, message: 'Bad Request' });
            return;
        }

        const details = path.match(/^\/project\/device\/([^/]+)$/);
        if (details) {
            if (project !== PROJECT_B || decodeURIComponent(details[1]) !== RC_DRONE.sn) {
                json(200, { code: 200400, message: 'Bad Request' });
                return;
            }

            json(200, {
                code: 0,
                message: 'OK',
                data: { device_sn: RC_DRONE.sn, device_model: RC_DRONE.device_model, is_org_device: true }
            });
            return;
        }

        const device = path.match(/^\/device\/([^/]+)\/state$/);
        if (device) {
            const device_state = state.states[decodeURIComponent(device[1])];
            if (device_state === undefined) {
                json(200, { code: 212015, message: 'Device is offline.' });
                return;
            }
            if (device[1] === RC_DRONE.sn && project !== PROJECT_B) {
                json(200, { code: 200403, message: 'Forbidden', data: { path: 'device-management/team-view-device' } });
                return;
            }

            json(200, {
                code: 0,
                message: '',
                data: { device_sn: device[1], device_state }
            });
            return;
        }

        json(404, { code: 404, message: 'not found' });
    });

    const wss = new WebSocketServer({ server, path: '/duplex/web' });

    wss.on('connection', (socket, req) => {
        const token = new URL(req.url || '/', 'http://localhost').searchParams.get('x-user-token');
        const record = { token, sent: [] as unknown[] };
        state.sockets.push(record);

        if (token !== 'org-key') {
            socket.close(4001, 'unauthorized');
            return;
        }

        socket.on('message', (raw) => {
            const text = Buffer.isBuffer(raw) ? raw.toString() : '';
            if (text === 'ping') {
                if (!state.silent) socket.send('pong');
                return;
            }

            const msg = JSON.parse(text) as { biz_code?: string; msg_trace_id?: string; data?: { organization?: string } };
            record.sent.push(msg);

            if (msg.biz_code !== 'biz_scope') return;

            if (!msg.data?.organization) {
                socket.close(4003);
                return;
            }

            socket.send(JSON.stringify({ biz_code: 'biz_scope', conn_id: 'conn', conn_platform: 'web', msg_trace_id: msg.msg_trace_id }));
            socket.send(JSON.stringify({
                biz_code: 'manage_member_status', msg_trace_id: 'needs-ack', need_reply: true,
                to: [PROJECT_B], data: { project_uuid: PROJECT_B, online_status: true }
            }));

            state.osd.forEach((osd, i) => {
                setTimeout(() => {
                    if (socket.readyState !== socket.OPEN) return;
                    socket.send(JSON.stringify({
                        version: '', sub_biz_code: '', to_category: 'org_or_prj', biz_code: 'device_osd',
                        msg_trace_id: `osd-${i}`, to: osd.to, data: { host: osd.host, sn: osd.sn },
                        timestamp: Date.now(), need_reply: false
                    }));
                }, typeof osd.delay === 'number' ? osd.delay : 50 + i * 100);
            });
        });
    });

    await new Promise<void>((resolve) => { server.listen(0, '127.0.0.1', resolve); });
    state.base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    state.disconnect = () => { for (const client of wss.clients) client.terminate(); };
    state.close = () => new Promise((resolve) => { wss.close(); server.close(() => { resolve(); }); });

    return state;
}

type Store = { ephemeral: Record<string, unknown>; environment?: Record<string, unknown>; writes: Array<Record<string, unknown>> };

type Options = {
    store?: Store;
    /** Milliseconds until the invocation is terminated */
    lifetime?: number;
    timing?: Partial<InstanceType<typeof Task>['timing']>;
};

async function run(
    api: Mock,
    environment: Record<string, unknown>,
    leases = new Leases(),
    permissions = ['video:*'],
    opts: Options = {}
) {
    const task = new Task(import.meta.url);
    const store = opts.store ?? { ephemeral: {}, writes: [] };

    task.end = Date.now() + (opts.lifetime ?? 2200);
    Object.assign(task.timing, { settle: 5, margin: 100, heartbeat: 100, handoff: 50, ...opts.timing });

    store.environment ??= {
        DJI_ORG_KEY: 'org-key',
        DJI_API_URL: api.base,
        DJI_WEBSOCKET: false,
        INCLUDE_PINS: false,
        INCLUDE_VIDEO: false,
        ...environment
    };

    const layer = () => structuredClone({
        id: 1,
        connection: 1,
        enabled: true,
        timeout: 900,
        task: 'etl-dji-flight-hub-v1.0.0',
        permissions,
        incoming: { environment: store.environment, ephemeral: store.ephemeral }
    });

    const own = layer();
    // @ts-expect-error partial layer for testing
    task.fetchLayer = async () => own;
    // @ts-expect-error private in base
    task.layer = own;
    task.setEphemeral = async (value) => {
        store.ephemeral = structuredClone(value);
        store.writes.push(store.ephemeral);
    };
    task.fetch = async (url, init) => {
        if (String(url) === '/api/layer/1') return layer();
        return leases.fetch(url, init);
    };
    task.playable = async (hls) => leases.live.has(hls.split('/').at(-2)!);

    const submitted: FeatureCollection[] = [];
    const times: number[] = [];
    task.submit = async (fc: FeatureCollection) => {
        submitted.push(structuredClone(fc));
        times.push(Date.now());
        return true;
    };

    await task.control();

    return { submitted, times, store };
}

function find(fc: FeatureCollection, sn: string) {
    const feat = fc.features.find((f) => f.id === `dji-${sn}`);
    assert.ok(feat, `expected a feature for ${sn}`);
    return feat as typeof feat & { properties: NonNullable<typeof feat.properties> & { metadata: Record<string, unknown> } };
}

test('control - submits aircraft, docks & controllers', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, {});

        assert.deepEqual(api.requests.map((r) => `${r.url} ${r.project}`).sort(), [
            `/openapi/v2.0/device/${DOCK_DRONE.sn}/state ${PROJECT_A}`,
            `/openapi/v2.0/device/${CONTROLLER.sn}/state ${PROJECT_A}`,
            `/openapi/v2.0/device/${DOCK.sn}/state ${PROJECT_A}`,
            `/openapi/v2.0/device/${RC_DRONE.sn}/state ${PROJECT_B}`,
            `/openapi/v2.0/project/device ${PROJECT_A}`,
            `/openapi/v2.0/project/device ${PROJECT_B}`,
            `/openapi/v2.0/project/device/${RC_DRONE.sn} ${PROJECT_A}`,
            `/openapi/v2.0/project/device/${RC_DRONE.sn} ${PROJECT_B}`,
            '/openapi/v2.0/device?device_model_class=drone undefined',
            '/openapi/v2.0/device?device_model_class=airport undefined',
            '/openapi/v2.0/project?page=1&page_size=100 undefined'
        ].sort());

        for (const req of api.requests) {
            assert.match(String(req.request_id), /^[0-9a-f-]{36}$/);
        }

        assert.equal(submitted.length, 1);
        assert.equal(submitted[0].features.length, 4);

        const rc = find(submitted[0], RC_DRONE.sn);
        assert.equal(rc.properties.type, 'a-f-A-M-H-Q');
        assert.equal(rc.properties.callsign, 'Matrice 4E');
        assert.equal(rc.properties.course, 50);
        assert.equal(rc.properties.sensor, undefined);
        assert.deepEqual(rc.geometry.coordinates, [-108.53742546323147, 39.07856625186832, 1402.2998046875]);
        assert.equal(rc.properties.metadata.airborne, false);
        assert.equal(rc.properties.metadata.gateway_serial, undefined);
        assert.equal(rc.properties.metadata.project, 'Project B');
        assert.equal(rc.properties.metadata.project_uuid, PROJECT_B);
        assert.equal(rc.properties.metadata.gps_satellites, 13);
        assert.match(String(rc.properties.remarks), /Battery: 46%/);
        assert.doesNotMatch(String(rc.properties.remarks), /Controller:|Dock:/);

        const drone = find(submitted[0], DOCK_DRONE.sn);
        assert.equal(drone.properties.type, 'a-f-A-M-H-Q');
        assert.equal(drone.properties.callsign, 'Test Dock M3TD');
        assert.equal(drone.properties.course, 270);
        assert.equal(drone.properties.speed, 12.5);
        assert.deepEqual(drone.properties.sensor, { azimuth: 190, elevation: -45, fov: 39.6, vfov: 30.3, range: 100 });
        assert.deepEqual(drone.geometry.coordinates, [114.3601, 22.7951, 169.5]);
        assert.match(String(drone.properties.remarks), /Status: Wayline Flight/);
        assert.match(String(drone.properties.remarks), /Battery: 76%/);
        assert.match(String(drone.properties.remarks), /Dock: Test Dock/);
        assert.match(String(drone.properties.remarks), /Project: Project A/);
        assert.equal(drone.properties.metadata.airborne, true);
        assert.equal(drone.properties.metadata.status, 'wayline_flight');
        assert.equal(drone.properties.metadata.gateway_serial, DOCK.sn);
        assert.equal(drone.properties.metadata.project_uuid, PROJECT_A);

        const dock = find(submitted[0], DOCK.sn);
        assert.equal(dock.properties.type, 'a-f-G-I-B-A');
        assert.equal(dock.properties.callsign, 'Test Dock');
        assert.equal(dock.properties.course, undefined);
        assert.equal(dock.properties.metadata.status, 'in_operation');
        assert.equal(dock.properties.metadata.drone_in_dock, false);
        assert.equal(dock.properties.metadata.rtk_satellites, 44);

        const controller = find(submitted[0], CONTROLLER.sn);
        assert.equal(controller.properties.type, 'a-f-G-U-C-V-U-R');
        assert.equal(controller.properties.callsign, 'Pilot 1');
        assert.equal(controller.properties.metadata.battery, 55);
        assert.equal(controller.properties.metadata.status, undefined);
    } finally {
        await api.close();
    }
});

test('control - honours device class & project filters on the v0.1 prefix', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, {
            DJI_API_VERSION: 'v0.1',
            DJI_PROJECTS: [{ ProjectUUID: PROJECT_A }],
            INCLUDE_DOCKS: false,
            INCLUDE_CONTROLLERS: false
        });

        assert.deepEqual(api.requests.map((r) => r.url), [
            '/openapi/v0.1/project?page=1&page_size=100',
            '/openapi/v0.1/project/device',
            '/openapi/v0.1/device?device_model_class=drone',
            '/openapi/v0.1/device?device_model_class=airport',
            `/openapi/v0.1/project/device/${RC_DRONE.sn}`,
            `/openapi/v0.1/device/${DOCK_DRONE.sn}/state`
        ]);

        assert.equal(submitted.length, 1);
        assert.deepEqual(submitted[0].features.map((f) => f.id), [`dji-${DOCK_DRONE.sn}`]);
    } finally {
        await api.close();
    }
});

test('control - integer mode codes, missing fixes & device failures', async () => {
    const api = await mock();

    api.states[DOCK_DRONE.sn] = {
        latitude: 22.7951,
        longitude: 114.3601,
        height: 52,
        attitude_head: 45,
        mode_code: 0,
        battery: null
    };
    delete api.states[CONTROLLER.sn];

    try {
        const { submitted } = await run(api, { INCLUDE_OFFLINE: true });

        // The offline aircraft is requested but reports 0,0 & the controller request fails
        assert.equal(api.requests.filter((r) => r.url.endsWith('/state')).length, 5);

        assert.equal(submitted.length, 1);
        assert.deepEqual(submitted[0].features.map((f) => f.id).sort(), [
            `dji-${DOCK_DRONE.sn}`,
            `dji-${DOCK.sn}`,
            `dji-${RC_DRONE.sn}`
        ].sort());

        const drone = find(submitted[0], DOCK_DRONE.sn);
        assert.equal(drone.properties.metadata.status, 'standby');
        assert.equal(drone.properties.metadata.airborne, false);
        assert.equal(drone.properties.metadata.battery, undefined);
        assert.equal(drone.properties.sensor, undefined);
    } finally {
        await api.close();
    }
});

test('control - does not submit when no device reports a location', async () => {
    const api = await mock();

    api.states = { [OFFLINE_DRONE.sn]: STATES[OFFLINE_DRONE.sn], [RC_DRONE.sn]: STATES[OFFLINE_DRONE.sn] };

    try {
        const { submitted } = await run(api, { INCLUDE_OFFLINE: true });

        assert.equal(submitted.length, 0);
    } finally {
        await api.close();
    }
});

test('control - business errors fail the invocation', async () => {
    const api = await mock();

    try {
        await assert.rejects(run(api, {
            DJI_ORG_KEY: 'wrong-key'
        }), /FlightHub GET \/project\?page=1&page_size=100 failed \(200\): 200401 X-User-Token is invalid/);
    } finally {
        await api.close();
    }
});

test('control - streams live telemetry over the web socket', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, { DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 });

        assert.equal(api.sockets.length, 1);
        assert.equal(api.sockets[0].token, 'org-key');

        const subscribe = api.sockets[0].sent.find((m) => (m as { biz_code: string }).biz_code === 'biz_scope') as Record<string, unknown> | undefined;
        assert.ok(subscribe);
        assert.equal(subscribe.version, '1.0');
        assert.match(String(subscribe.msg_trace_id), /^[0-9a-f-]{36}$/);
        assert.deepEqual(subscribe.data, {
            codes: ['device_osd', 'device_state', 'device_online', 'device_offline', 'device_update_topo'],
            project: '',
            organization: 'org'
        });

        const ack = api.sockets[0].sent.find((m) => (m as { biz_code: string }).biz_code === 'ack_reply') as Record<string, unknown>;
        assert.deepEqual(ack?.data, { msg_trace_id: 'needs-ack' });

        // The Thing Model snapshot is submitted first, then the stream
        assert.ok(submitted.length >= 2, `expected a snapshot and a stream submission, got ${submitted.length}`);
        assert.equal(submitted[0].features.length, 4);

        const live = submitted.slice(1).flatMap((fc) => fc.features);
        const ids = live.map((f) => f.id);
        assert.ok(ids.includes(`dji-${RC_SN}`), `controller missing from ${ids.join(',')}`);
        assert.ok(ids.includes('dji-1581F7FVC253H00D9BPW'), `aircraft missing from ${ids.join(',')}`);
        assert.ok(ids.includes('dji-1581F7FVC253H00D9BPW-rng'), `laser target missing from ${ids.join(',')}`);

        const rc = live.find((f) => f.id === `dji-${RC_SN}`)!;
        assert.equal(rc.properties.type, 'a-f-G-U-C-V-U-R');
        assert.equal(rc.properties.callsign, `DJI ${RC_SN}`);
        assert.deepEqual(rc.geometry.coordinates, [-108.5374171, 39.078575, 0]);
        assert.equal((rc.properties.metadata as Record<string, unknown>).project_uuid, PROJECT_B);
        assert.equal((rc.properties.metadata as Record<string, unknown>).live, true);

        // The second OSD merges over the first, the laser then reports no signal
        const drones = live.filter((f) => f.id === 'dji-1581F7FVC253H00D9BPW');
        assert.equal(drones.length, 2);
        const [drone, after] = drones;
        const meta = drone.properties.metadata as Record<string, unknown>;
        assert.equal(drone.properties.type, 'a-f-A-M-H-Q');
        assert.equal(drone.properties.callsign, 'Matrice 4E');
        assert.equal(drone.properties.course, 120);
        assert.equal(drone.properties.speed, 4.2);
        assert.deepEqual(drone.properties.sensor, { azimuth: 95, elevation: -30, fov: 11.7, vfov: 8.8, range: 213.7 });
        assert.equal(meta.status, 'manual_flight');
        assert.equal(meta.airborne, true);
        assert.equal(meta.battery, 61);
        assert.equal(meta.project, 'Project B');
        assert.equal(meta.laser_distance, 213.7);
        assert.match(String(drone.properties.remarks), /Laser Range: 214m/);

        assert.deepEqual(after.geometry.coordinates, [-108.5382, 39.0792, 1450.5]);
        assert.deepEqual(after.properties.sensor, { azimuth: 100, elevation: 0, fov: 11.7, vfov: 8.8, range: 100 });
        assert.equal((after.properties.metadata as Record<string, unknown>).laser_state, undefined);
        assert.equal(ids.filter((id) => id === 'dji-1581F7FVC253H00D9BPW-rng').length, 1);

        const first = live.find((f) => f.id === 'dji-1581F7FVC253H00D9BPW-rng')!;
        assert.equal(first.properties.type, 'b-m-p-s-p-i');
        assert.equal(first.properties.callsign, 'Matrice 4E RNG');
        assert.deepEqual(first.geometry.coordinates, [-108.5363, 39.0802, 1398.2]);
        const laser = first.properties.metadata as Record<string, unknown>;
        assert.equal(laser.device_class, 'laser');
        assert.equal(laser.laser_distance, 213.7);
        assert.equal(laser.laser_state, 'normal');
        assert.equal(laser.project_uuid, PROJECT_B);
    } finally {
        await api.close();
    }
});

test('control - streaming honours device class filters', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, {
            DJI_WEBSOCKET: true, STREAM_INTERVAL: 1,
            INCLUDE_CONTROLLERS: false, INCLUDE_DOCKS: false
        });

        const live = new Set(submitted.slice(1).flatMap((fc) => fc.features).map((f) => f.id));
        assert.ok(!live.has(`dji-${RC_SN}`));
        assert.ok(live.has('dji-1581F7FVC253H00D9BPW'));
    } finally {
        await api.close();
    }
});

test('control - submits map pins, lines & polygons', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, { INCLUDE_PINS: true });

        assert.deepEqual(api.requests.filter((r) => r.url.includes('/map/')).map((r) => `${r.url} ${r.project}`), [
            `/map/api/v1/workspaces/${PROJECT_A}/element-groups ${PROJECT_A}`,
            `/map/api/v1/workspaces/${PROJECT_B}/element-groups ${PROJECT_B}`
        ]);

        assert.equal(submitted.length, 1);
        const ids = new Set(submitted[0].features.map((f) => f.id));
        assert.ok(ids.has('dji-pin-22cfe1ec-748c-4c6a-9ef1-58b263f53b9b'));
        assert.ok(ids.has('dji-pin-el-line'));
        assert.ok(ids.has('dji-pin-el-poly'));
        assert.ok(!ids.has('dji-pin-el-bad'));
        assert.equal(submitted[0].features.length, 7);

        const pin = submitted[0].features.find((f) => f.id === 'dji-pin-22cfe1ec-748c-4c6a-9ef1-58b263f53b9b')!;
        assert.equal(pin.properties.type, 'u-d-p');
        assert.equal(pin.properties.callsign, 'Nicholas Ingalls 4');
        assert.equal(pin.properties['marker-color'], '#2D8CF0');
        assert.equal(pin.properties.time, undefined);
        assert.deepEqual(pin.geometry.coordinates, [-108.53760088936559, 39.078463577137946, 1393.2000732421875]);
        assert.match(String(pin.properties.remarks), /Staging area/);
        assert.match(String(pin.properties.remarks), /Created by: Nicholas Ingalls/);
        assert.match(String(pin.properties.remarks), /Layer: share/);
        const meta = pin.properties.metadata as Record<string, unknown>;
        assert.equal(meta.device_class, 'pin');
        assert.equal(meta.element_type, 'point');
        assert.equal(meta.group_type, 'app_shared');
        assert.equal(meta.author, 'Nicholas Ingalls');
        assert.equal(meta.created, '2026-10-19T20:47:26.530Z');
        assert.equal(meta.project_uuid, PROJECT_A);

        const line = submitted[0].features.find((f) => f.id === 'dji-pin-el-line')!;
        assert.equal(line.properties.type, 'u-d-f');
        assert.equal(line.properties.stroke, '#19BE6B');
        assert.equal(line.properties.fill, undefined);
        assert.equal(line.geometry.type, 'LineString');
        assert.equal((line.properties.metadata as Record<string, unknown>).group_type, 'default');

        const poly = submitted[0].features.find((f) => f.id === 'dji-pin-el-poly')!;
        assert.equal(poly.properties.type, 'u-d-f');
        assert.equal(poly.properties.fill, '#E23C39');
        assert.equal(poly.properties['fill-opacity'], 0.2);
        assert.deepEqual(poly.geometry.coordinates, [[[-108.538, 39.078], [-108.537, 39.078], [-108.537, 39.079], [-108.538, 39.078]]]);
    } finally {
        await api.close();
    }
});

test('control - distributed pins only', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, { INCLUDE_PINS: true, PINS_DISTRIBUTED_ONLY: true });

        assert.ok(api.requests.some((r) => r.url === `/map/api/v1/workspaces/${PROJECT_A}/element-groups?is_distributed=true`));
        const ids = new Set(submitted[0].features.map((f) => f.id));
        assert.ok(ids.has('dji-pin-el-poly'));
        assert.ok(!ids.has('dji-pin-el-line'));
    } finally {
        await api.close();
    }
});

test('control - limits every feature to projects matching a name', async () => {
    const api = await mock();

    try {
        const env = { INCLUDE_PINS: true, DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 };
        const projects = (submitted: FeatureCollection[]) => new Set(submitted.flatMap((fc) => fc.features)
            .map((f) => (f.properties.metadata as Record<string, unknown>).project_uuid));

        // Telemetry is only streamed for devices of Project B
        const { submitted: a } = await run(api, { ...env, DJI_PROJECT_NAME: ' project a ' });
        assert.deepEqual(projects(a), new Set([PROJECT_A]));
        assert.ok(a[0].features.some((f) => String(f.id).startsWith('dji-pin-')));

        const { submitted: b } = await run(api, { ...env, DJI_PROJECT_NAME: 'Project B' });
        assert.deepEqual(projects(b), new Set([PROJECT_B]));
        assert.ok(b.slice(1).flatMap((fc) => fc.features).some((f) => f.id === `dji-${RC_SN}`));
    } finally {
        await api.close();
    }
});

test('control - streaming honours the project list', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, {
            DJI_WEBSOCKET: true, STREAM_INTERVAL: 1,
            DJI_PROJECTS: [{ ProjectUUID: PROJECT_A }]
        });

        assert.ok(!submitted.flatMap((fc) => fc.features).some((f) => f.id === `dji-${RC_SN}`));
    } finally {
        await api.close();
    }
});

const VIDEO = { INCLUDE_VIDEO: true, INCLUDE_DOCKS: false, INCLUDE_CONTROLLERS: false };

test('video - enabled by default', async () => {
    const schema = await (await Task.init()).schema();
    assert.equal((schema.properties as Record<string, { default?: unknown }>).INCLUDE_VIDEO.default, true);
});

test('video - disabled', async () => {
    const api = await mock();
    const leases = new Leases();

    try {
        const { submitted } = await run(api, {}, leases);

        assert.equal(leases.requests.length, 0);
        assert.equal(api.writes.length, 0);
        assert.ok(!api.requests.some((r) => r.url.includes('stream-converters')));
        assert.equal(find(submitted[0], DOCK_DRONE.sn).properties.video, undefined);
    } finally {
        await api.close();
    }
});

const name = (sn: string) => `cloudtak-1-${sn}`;
const hls = (path: string) => ({ url: `https://${MEDIA}:9997/stream/${path}/index.m3u8` });
const summary = (api: Mock) => api.writes.map((w) => `${w.method} ${w.url.replace('/openapi/v2.0', '')}`);

function pushing(converter_id: string, sn: string, camera: string, path: string, props: Record<string, unknown> = {}) {
    return converter({ converter_id, converter_name: name(sn), sn, camera, bypass_option: { url: `rtmp://${MEDIA}:1935/${path}` }, ...props });
}

test('video - creates & enables a converter, attaching it once the stream plays', async () => {
    const api = await mock();
    const leases = new Leases();

    try {
        const first = await run(api, VIDEO, leases);

        assert.deepEqual(leases.requests.filter((r) => r.method !== 'GET'), [{
            method: 'POST',
            url: '/api/connection/1/video/lease',
            body: { name: `M3TD ${DOCK_DRONE.sn}`, duration: 86400, source_id: DOCK_DRONE.sn, source_type: 'uas-rotor', source_model: 'DJI M3TD' }
        }]);

        assert.deepEqual(api.writes, [{
            method: 'POST',
            url: '/openapi/v2.0/live-stream/converter',
            project: PROJECT_A,
            body: {
                converter_name: name(DOCK_DRONE.sn), sn: DOCK_DRONE.sn, camera_index: '81-0-0',
                schema: 'rtmp', schema_option: { url: `rtmp://${MEDIA}:1935/new-path` }
            }
        }, {
            method: 'PUT', url: '/openapi/v2.0/live-stream/converter/created-1', project: PROJECT_A, body: { auto_push_stream: true }
        }]);

        assert.equal(find(first.submitted[0], DOCK_DRONE.sn).properties.video, undefined);

        // The next owner of the Layer continues without repeating any of it
        leases.live.add('new-path');
        const second = await run(api, VIDEO, leases, undefined, { store: first.store });

        assert.deepEqual(find(second.submitted[0], DOCK_DRONE.sn).properties.video, hls('new-path'));
        // The Thing Model of an aircraft flown from a Remote Controller has no payload index
        assert.equal(find(second.submitted[0], RC_DRONE.sn).properties.video, undefined);
        assert.equal(api.writes.length, 2);
        assert.equal(leases.items.length, 1);
    } finally {
        await api.close();
    }
});

test('video - provisions from the telemetry stream', async () => {
    const api = await mock();
    const leases = new Leases([testLease(1, DOCK_DRONE.sn, 20)]);
    leases.live = new Set(['path-1', 'new-path']);
    api.converters = [pushing('dock', DOCK_DRONE.sn, '81-0-0', 'path-1')];

    try {
        const { submitted } = await run(api, { ...VIDEO, DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 }, leases, undefined, { timing: { video: 100 } });

        assert.deepEqual(api.writes.map((w) => [w.method, w.project]), [['POST', PROJECT_B], ['PUT', PROJECT_B]]);
        assert.equal((api.writes[0].body as Record<string, unknown>).camera_index, '88-0-0');

        const live = submitted.slice(1).flatMap((fc) => fc.features);
        const drones = live.filter((f) => f.id === `dji-${RC_DRONE.sn}`);
        assert.deepEqual(drones.at(-1)?.properties.video, hls('new-path'));
        assert.equal(live.find((f) => f.id === `dji-${RC_DRONE.sn}-rng`)?.properties.video, undefined);
    } finally {
        await api.close();
    }
});

test('video - a stream that plays is never modified', async () => {
    const api = await mock();
    // Duplicate leases, the converter pushing to the one that is not preferred, & a camera that is no longer reported
    const leases = new Leases([testLease(1, DOCK_DRONE.sn, 20), testLease(2, DOCK_DRONE.sn, 20), testLease(3, RC_DRONE.sn, 20)]);
    leases.live = new Set(['path-2', 'path-3']);
    api.converters = [
        pushing('dock', DOCK_DRONE.sn, '99-0-0', 'path-2', { state: 'initialized' }),
        pushing('rc', RC_DRONE.sn, '88-0-0', 'path-3', { auto_push_stream: false })
    ];

    try {
        const { submitted } = await run(api, { ...VIDEO, DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 }, leases, undefined, { timing: { video: 50, stuck: 1 } });

        assert.equal(api.writes.length, 0);
        assert.ok(leases.requests.every((r) => r.method === 'GET'));
        assert.deepEqual(find(submitted[0], DOCK_DRONE.sn).properties.video, hls('path-2'));
        assert.deepEqual(find(submitted[0], RC_DRONE.sn).properties.video, hls('path-3'));
    } finally {
        await api.close();
    }
});

test('video - falls back to the converter state if the stream cannot be checked', async () => {
    const api = await mock();
    const leases = new Leases([testLease(1, DOCK_DRONE.sn, 20)]);
    const { VideoStreams } = await import('../lib/video.js');
    const { DJIApi } = await import('../lib/dji-api.js');

    try {
        for (const state of ['running', 'initialized']) {
            api.converters = [pushing('dock', DOCK_DRONE.sn, '81-0-0', 'path-1', { state })];

            const video = new VideoStreams({
                api: new DJIApi({ url: api.base, version: 'v2.0', key: 'org-key', unsafe: true }),
                fetch: leases.fetch, playable: async () => undefined, connection: 1, layer: 1, state: {}
            });
            video.observe({ device_class: 'drone', device: { ...DOCK_DRONE, camera_list: undefined }, project: { uuid: PROJECT_A } }, {});
            await video.reconcile(undefined, undefined);

            assert.equal(video.url(DOCK_DRONE.sn), state === 'running' ? hls('path-1').url : undefined);
        }
    } finally {
        await api.close();
    }
});

test('video - recovers a converter that FlightHub failed to start, backing off', async () => {
    const api = await mock();
    api.broken = true;
    const leases = new Leases();

    try {
        const { submitted, store } = await run(
            api, { ...VIDEO, DJI_PROJECTS: [{ ProjectUUID: PROJECT_A }], DJI_WEBSOCKET: true }, leases, undefined,
            { timing: { video: 20, stuck: 300 } }
        );

        // Created, adopted & enabled, then replaced after 300ms, 300ms and 600ms
        const calls = summary(api);
        assert.deepEqual(calls.slice(0, 4), [
            'POST /live-stream/converter',
            'PUT /live-stream/converter/created-1',
            'DELETE /stream-converters/created-1',
            'POST /live-stream/converter'
        ]);
        const creates = calls.filter((call) => call.startsWith('POST')).length;
        assert.ok(creates >= 2 && creates <= 4, `expected creation to back off, got ${creates}`);
        assert.equal(leases.items.length, 1);

        const video = (store.ephemeral.video as Record<string, { attempts: number }>)[DOCK_DRONE.sn];
        assert.equal(video.attempts, creates);
        assert.ok(submitted.flatMap((fc) => fc.features).every((f) => f.properties.video === undefined));
    } finally {
        await api.close();
    }
});

test('video - renews expiring leases of offline aircraft & keeps their channel', async () => {
    const api = await mock();
    const leases = new Leases([testLease(1, OFFLINE_DRONE.sn, 1, 'Blue')]);
    api.converters = [pushing('off', OFFLINE_DRONE.sn, '89-0-0', 'path-1')];

    try {
        await run(api, VIDEO, leases);

        assert.deepEqual(leases.requests.filter((r) => r.method === 'PATCH'), [{
            method: 'PATCH', url: '/api/connection/1/video/lease/1', body: { duration: 86400, channel: 'Blue' }
        }]);
    } finally {
        await api.close();
    }
});

test('video - replaces outdated converters, deletes those of removed aircraft & leaves others', async () => {
    const api = await mock();
    const leases = new Leases([testLease(1, DOCK_DRONE.sn, 20), testLease(2, 'REMOVED', 20)]);
    const other = converter({ converter_id: 'other', converter_name: 'cloudtak-1-ELSEWHERE', sn: 'ELSEWHERE', camera: '88-0-0', bypass_option: { url: 'rtmp://other.example.com/x' } });
    api.converters = [
        pushing('old', DOCK_DRONE.sn, '81-0-0', 'deleted-lease'),
        pushing('removed', 'REMOVED', '88-0-0', 'path-2'),
        other
    ];

    try {
        const { store } = await run(api, VIDEO, leases);
        assert.deepEqual(summary(api), ['DELETE /stream-converters/removed', 'DELETE /stream-converters/old']);

        await run(api, VIDEO, leases, undefined, { store });
        assert.deepEqual(summary(api).slice(2), ['POST /live-stream/converter', 'PUT /live-stream/converter/created-3']);
        assert.ok(api.converters.includes(other));
    } finally {
        await api.close();
    }
});

test('video - a failure still submits the aircraft', async () => {
    const api = await mock();

    try {
        // Converter of the same Layer ID in another deployment
        api.converters = [pushing('prod', DOCK_DRONE.sn, '81-0-0', 'x', { bypass_option: { url: 'rtmp://other.example.com/x' } })];
        const conflict = await run(api, VIDEO);
        assert.equal(find(conflict.submitted[0], DOCK_DRONE.sn).properties.video, undefined);

        api.converters = [];
        const secure = new Leases();
        secure.secure = true;
        const secured = await run(api, VIDEO, secure);
        assert.equal(find(secured.submitted[0], DOCK_DRONE.sn).properties.video, undefined);

        const denied = new Leases();
        denied.fetch = async () => { throw new Error('Forbidden'); };
        const forbidden = await run(api, VIDEO, denied);
        assert.equal(find(forbidden.submitted[0], DOCK_DRONE.sn).properties.video, undefined);

        assert.equal(api.writes.length, 0);
    } finally {
        await api.close();
    }
});

test('video - an account without stream converters still submits every device', async () => {
    const api = await mock();

    try {
        for (const refused of [['GET'], ['POST']]) {
            api.refused = refused;
            const leases = new Leases();
            const { submitted } = await run(
                api, { INCLUDE_VIDEO: true, DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 }, leases, undefined, { timing: { video: 50 } }
            );

            assert.equal(submitted[0].features.length, 4);
            assert.ok(submitted.slice(1).flatMap((fc) => fc.features).some((f) => f.id === `dji-${RC_DRONE.sn}`));
            assert.ok(submitted.flatMap((fc) => fc.features).every((f) => f.properties.video === undefined));

            // No lease is created when the converters cannot be listed
            if (refused.includes('GET')) assert.equal(leases.requests.length, 0);
        }

        assert.equal(api.requests.filter((r) => r.url.endsWith('/stream-converters')).length > 2, true);
        // A refusal is not repeated on every pass
        assert.deepEqual(api.writes.map((w) => (w.body as Record<string, unknown>).sn), [DOCK_DRONE.sn, RC_DRONE.sn]);
    } finally {
        await api.close();
    }
});

test('video - skipped without the video permission', async () => {
    const api = await mock();
    const leases = new Leases();

    try {
        const { submitted } = await run(api, { INCLUDE_VIDEO: true }, leases, ['feature:*']);

        assert.equal(submitted[0].features.length, 4);
        assert.equal(leases.requests.length, 0);
        assert.equal(api.writes.length, 0);
    } finally {
        await api.close();
    }
});

const STREAM = { DJI_WEBSOCKET: true, STREAM_INTERVAL: 1 };

function lock(props: Record<string, unknown>) {
    return { owner: 'other', heartbeat: Date.now(), handoff: false, connected: true, video: {}, ...props };
}

test('ownership - exits while another invocation is streaming', async () => {
    const api = await mock();

    try {
        const store: Store = { ephemeral: lock({}), writes: [] };
        const { submitted } = await run(api, STREAM, undefined, undefined, { store });

        assert.equal(submitted.length, 0);
        assert.equal(api.requests.length, 0);
        assert.equal(api.sockets.length, 0);
        assert.equal(store.writes.length, 0);
    } finally {
        await api.close();
    }
});

test('ownership - replaces an owner that died, released or left an unknown store', async () => {
    const api = await mock();

    try {
        for (const ephemeral of [lock({ heartbeat: Date.now() - 31000 }), lock({ owner: '' }), lock({ handoff: true }), { unrelated: true }]) {
            const store: Store = { ephemeral, writes: [] };
            const { submitted } = await run(api, {}, undefined, undefined, { store });

            assert.equal(submitted.length, 1);
            assert.equal(store.ephemeral.owner, '');
        }
    } finally {
        await api.close();
    }
});

test('ownership - one of several simultaneous invocations streams', async () => {
    const api = await mock();

    try {
        const store: Store = { ephemeral: {}, writes: [] };
        const runs = await Promise.all([1, 2, 3, 4, 5].map(async () => run(api, STREAM, undefined, undefined, { store, timing: { settle: 100 } })));

        assert.equal(runs.filter((r) => r.submitted.length > 0).length, 1);
        assert.equal(api.sockets.length, 1);
    } finally {
        await api.close();
    }
});

test('ownership - hands over without a gap & leaves video to the successor', async () => {
    const api = await mock();
    // Telemetry every 100ms
    api.osd = Array.from({ length: 60 }, (_, i) => ({ sn: RC_DRONE.sn, host: DRONE_OSD, to: ['org', PROJECT_B], delay: 50 + i * 100 }));
    const leases = new Leases([testLease(1, RC_DRONE.sn, 20)]);
    leases.live.add('path-1');
    api.converters = [pushing('rc', RC_DRONE.sn, '88-0-0', 'path-1')];

    try {
        const store: Store = { ephemeral: {}, writes: [] };
        const started = Date.now();
        const invoke = async () => run(api, { ...STREAM, ...VIDEO, DJI_PROJECTS: [{ ProjectUUID: PROJECT_B }] }, leases, undefined, { store, lifetime: 4000, timing: { margin: 1000, video: 100, stuck: 1 } });

        const runs = [invoke()];
        for (let i = 0; i < 12; i++) {
            await new Promise((resolve) => { setTimeout(resolve, 250); });
            runs.push(invoke());
        }

        const owners = (await Promise.all(runs)).filter((r) => r.submitted.length > 0);
        assert.equal(owners.length, 2);
        assert.equal(api.sockets.length, 2);

        // The first finished because it was replaced, before its deadline 3s after it started
        assert.ok(Math.max(...owners[0].times) - started < 3000);

        const times = owners.flatMap((r) => r.times);
        times.sort((a, b) => a - b);
        const gap = Math.max(...times.slice(1).map((time, i) => time - times[i]));
        assert.ok(gap < 1500, `expected no gap in submissions, got ${gap}ms`);

        const drones = owners.flatMap((r) => r.submitted).flatMap((fc) => fc.features).filter((f) => f.id === `dji-${RC_DRONE.sn}`);
        assert.ok(drones.length > 3);
        for (const drone of drones) assert.deepEqual(drone.properties.video, hls('path-1'));
        assert.equal(api.writes.length, 0);
    } finally {
        await api.close();
    }
});

test('ownership - finishes when the Layer is changed', async () => {
    const api = await mock();

    try {
        const store: Store = { ephemeral: {}, writes: [] };
        const started = Date.now();
        const running = run(api, STREAM, undefined, undefined, { store, lifetime: 10000 });

        await new Promise((resolve) => { setTimeout(resolve, 500); });
        store.environment = { ...store.environment, DEBUG: true };
        await running;

        assert.ok(Date.now() - started < 3000);
        assert.equal(store.ephemeral.owner, '');
    } finally {
        await api.close();
    }
});

test('stream - reconnects when the socket is closed', async () => {
    const api = await mock();

    try {
        const running = run(api, STREAM, undefined, undefined, { lifetime: 4000, timing: { reconnect: 50 } });

        await new Promise((resolve) => { setTimeout(resolve, 1000); });
        assert.equal(api.sockets.length, 1);
        api.disconnect();

        const { submitted } = await running;
        assert.equal(api.sockets.length, 2);
        assert.ok(submitted.length > 2);
    } finally {
        await api.close();
    }
});

test('stream - refreshes the devices while streaming', async () => {
    const api = await mock();

    try {
        const { submitted } = await run(api, STREAM, undefined, undefined, { timing: { refresh: 600 } });

        assert.ok(api.requests.filter((r) => r.url.includes('/project?')).length >= 3);
        assert.ok(submitted.filter((fc) => fc.features.some((f) => f.id === `dji-${DOCK.sn}`)).length >= 3);
        assert.equal(api.sockets.length, 1);
    } finally {
        await api.close();
    }
});

test('stream - gives up on a socket that stops responding', async () => {
    const api = await mock();
    api.silent = true;
    api.osd = [];
    const { DJISocket } = await import('../lib/dji-socket.js');

    try {
        const started = Date.now();
        const socket = new DJISocket({ url: api.base, key: 'org-key', organization: 'org', ping: 0.1, unsafe: true });
        await socket.stream({ signal: new AbortController().signal, onTelemetry: () => {} });

        assert.ok(Date.now() - started < 2000);
    } finally {
        await api.close();
    }
});
