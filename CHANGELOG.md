# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

- :tada: Add `DJI_PROJECT_NAME` to limit the ETL to Projects with the given text in their name
- :bug: Fix live telemetry being submitted for devices outside of the Projects listed in `DJI_PROJECTS`

### v1.13.0 - 2026-12-25

- :bug: The telemetry web socket connected to its configured host without the SSRF check the REST API calls already had
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v1.12.0

- :tada: A single invocation owns the Layer at a time and streams until shortly before the Layer timeout, handing over to the next without a gap. Existing Layers should set their timeout to 900 seconds
- :tada: Reconnect the web socket if it is closed or stops responding, and refresh Projects, devices & pins every minute while streaming
- :rocket: Default to a 10 second schedule & 900 second timeout - invocations exit immediately while another is streaming
- :rocket: Remove `STREAM_DURATION`, the stream lasts as long as the Layer timeout allows
- :rocket: Only attach video to an aircraft while its stream can be played
- :bug: Fix overlapping invocations creating duplicate video leases and replacing the stream converter of each other
- :bug: Fix a stream converter that FlightHub 2 stored but failed to start being treated as working - it is enabled, then replaced with an increasing delay
- :bug: Enable stream converters after creating them, as documented by DJI
- :white_check_mark: Add tests for ownership, handover, reconnection & video recovery

### v1.11.0

- :tada: Add `INCLUDE_VIDEO` (enabled by default) to attach the live video of online aircraft via a FlightHub 2 stream converter & CloudTAK video lease
- :white_check_mark: Add tests for video leases & stream converters

### v1.10.0

- :arrow_up: Update Core Dependencies

### v1.9.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v1.8.1

- :rocket: Improve FOV calculation

### v1.8.0

- :rocket: Split the task into `lib/dji-api.ts` (OpenAPI client & data model), `lib/dji-api-markers.ts` (map elements), `lib/dji-socket.ts` (web socket client) and `lib/features.ts` (CoT mapping), leaving `task.ts` as the control flow

### v1.7.0

- :tada: Submit the map pins, lines & polygons of each Project - including those dropped in Pilot 2 on a Remote Controller - from the Cloud API `GET /map/api/v1/workspaces/{project_uuid}/element-groups` route, which accepts the Organization Key
- :tada: `INCLUDE_PINS` & `PINS_DISTRIBUTED_ONLY` inputs
- :pencil2: Document the map element groups, element record & CoT mapping; writes via `POST`/`PUT`/`DELETE /openapi/v2.0/map/element` are documented but not implemented
- :white_check_mark: Mock the element group route in the control tests

### v1.6.1

- :bug: Read the gimbal & Laser Range Finder from the payload index keyed OSD object (`88-0-0`), the `cameras` array only carries camera settings

### v1.6.0

- :rocket: Version Sync

### v1.5.0

- :tada: Stream live telemetry from the FlightHub 2 web socket for the remainder of each invocation
- :tada: Submit the Laser Range Finder target as a Sensor Point of Interest and use its distance as the sensor range
- :rocket: Read gimbal angles from the Cloud API `cameras` telemetry
- :rocket: Default schedule is now `rate(1 minute)` to pair with a 50 second stream
- :white_check_mark: Mock the web socket in the control tests

### v1.4.0

- :rocket: Version Sync

### v1.3.0

- :bug: Consult the Organization device list, as aircraft flown from a Remote Controller are omitted from the Project device list
- :bug: Treat aircraft returned in the gateway slot of a device pair as aircraft
- :rocket: Resolve the Project of Organization devices before requesting their Thing Model
- :pencil2: Document the Project membership required of the Organization Key user

### v1.2.0

- :arrow_up: Update Core Dependencies

### v1.1.0

- :rocket: Use CloudTAK based invocation instead of internal poll

### v1.0.0

- :tada: Aircraft, Dock & Remote Controller locations from the DJI FlightHub 2 OpenAPI (Schedule invocation)
- :tada: Default schedule of `rate(10 seconds)`
- :tada: Gimbal orientation submitted as a Sensor FoV
- :tada: Add `capabilities.json`
- :white_check_mark: Tests against a mock FlightHub 2 API
- :rocket: Initial Approach

