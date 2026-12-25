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

### v5.17.0 - 2026-12-25

- :rocket: Make requests through the `@tak-ps/etl` `fetch`, which checks every redirect and applies a request timeout
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v5.16.1 - 2026-12-10

- :bug: Fix pagination against the COTrip API, which now returns the `next-offset` cursor wrapped as a Python bytes literal (`b'...'`) and responds with a 500 when it is passed back verbatim
- :rocket: Request pages of 1000 features & surface non-2xx COTrip responses as errors instead of a JSON parse failure

### v5.16.0

- :arrow_up: Update Core Dependencies

### v5.15.0 - 2026-11-17

- :rocket: Explicitly submit LineString & Polygon incidents as `u-d-f` shapes - an `a-f-G` type on a shape is otherwise delivered by CloudTAK as a marker with a companion polyline
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v5.14.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14

### v5.13.0

- :arrow_up: Update Core Dependencies

### v5.12.0

- :arrow_up: Update Core Dependencies

### v5.11.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v5.10.0

- :arrow_up: Update Core Dependencies

### v5.9.0

- :arrow_up: Update Core Dependencies

### v5.8.0

- :arrow_up: Update Core Dependencies

### v5.7.0

- :arrow_up: Update Core Dependencies

### v5.6.0

- :arrow_up: Update Core Dependencies

### v5.5.0

- :arrow_up: Update Core Dependencies

### v5.4.0

- :arrow_up: Update Core Dependencies

### v5.3.0

- :arrow_up: Update Core Deps

### v5.2.0

- :arrow_up: Update Core Deps

### v5.1.1

- :rocket: Update init fn

### v5.1.0

- :arrow_up: Update Core Deps

### v5.0.0

- :tada: Update to `CloudTAK@v6`

### v4.3.0

- :tada: Add Capabilities

### v4.2.1

- :bug: Fix InputFeature types

### v4.2.0

- :rocket: Include additional fields

### v4.1.0

- :arrow_up: Update ETL

### v4.0.0

- :bug: Add TSConfig File

### v2.5.0

- :rocket: Use metadata

### v2.4.0

- :rocket: Add travelerInformationMessage

### v2.3.0

- :rocket: Add denver timezone & add explicit fields

### v2.2.0

- :bug: remove status property

### v2.1.0

- :rocket: Add new incidents geometry filter & schema

### v2.0.1

- :bug: Flip Defaults in schema

### v2.0.0

- :rocket: Update to latest ETL

### v1.4.1

- :rocket: Update environment location

### v1.4.0

- :rocket: Update to use @tak-ps/etl base

### v1.3.2

- :rocket: Update to OIDC based ECR Creds

### v1.3.1

- :tada: Adjust Environment Name

### v1.3.0

- :tada: Add Schema Environment Support

### v1.2.0

- :tada: The ETL server currently doesn't support Multi Geometries so process them into single geoms

### v1.1.0

- :rocket: Throw a hard error if a POST to the ETL server fails

### v1.0.2

- :bug: Fix handler call from Docker

### v1.0.1

- :bug: Pull from incidents API

### v1.0.0

- :tada: Initial Commit
