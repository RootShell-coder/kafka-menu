# Frontend Stack

This document fixes the frontend direction before the large Fyne-to-web screen
migration.

## Decision

Use a lightweight TypeScript SPA with native browser APIs and small focused
helpers. Do not introduce React, Vue or another component framework for the
initial migration.

The current plain JavaScript shell stays as the working prototype until it is
converted to TypeScript source modules.

Current migration status:

- `web/src` contains the TypeScript SPA source tree;
- `web/assets/static` contains the built embedded output used by the Go server;
- `package-lock.json` is committed for reproducible frontend installs;
- the Docker image builds frontend assets in a Node build phase before compiling the
  Go server.

## Target Layout

```text
web/
  src/
    api/          typed HTTP bridge and later gRPC-Web clients
    app/          app bootstrap, routing, resource lifecycle
    components/   small UI building blocks
    screens/      Kafka operation screens
    state/        screen state, cancellation and watcher state
    styles/       CSS modules split by base/layout/components/screens
  assets/static/  built assets embedded by the Go server
```

`web/assets/static` remains the server-embedded output directory. Source code
must move to `web/src` when the shell is converted to TypeScript.

## Build Tooling

Use Vite with TypeScript for local frontend development and production asset
builds. Keep the runtime dependency footprint minimal:

- no large UI framework in the initial migration;
- no state-management framework until repeated screen patterns require it;
- no generated gRPC-Web client until the protobuf generation flow is wired;
- no frontend token storage; OIDC and root sessions use server-side HttpOnly
  cookies.

The Go server remains responsible for serving the built SPA assets. Docker
builds run the frontend build before compiling the Go server.

Planned commands:

```powershell
cd web
npm ci
npm run build
```

## API Access

Use the existing HTTP/JSON bridge for the first TypeScript API client:

- `/api/v1/bootstrap`;
- metadata read APIs;
- cluster management APIs that do not expose secrets;
- watcher SSE endpoints.

The cluster screen keeps list rendering separate from the editor workflow. The
editor supports create/update/delete plus JSON import/export, gates actions on
granular cluster lifecycle capabilities, requires confirmation for delete/import, and never accepts or
renders stored secret material.

Application startup resolves session status before requesting bootstrap or Kafka
resources. The identity area offers Keycloak and local-root login independently.
Protected API data stays unloaded until root is authenticated or the OIDC
principal has a local Kafka Menu group assignment.

Keep the client API typed at the frontend boundary. gRPC-Web can replace or
augment the HTTP bridge after protobuf generation, Traefik routing and browser
streaming behavior are verified.

For local frontend development, Vite proxies `/api` and `/auth` to
`KAFKAMENU_API_PROXY`. The default target is `http://127.0.0.1:8080`; set the
variable when the Go development server listens on another port.

## Operational Shell

- On desktop, keep stable navigation, workspace and details tracks so loading,
  selection and filter changes do not move the main layout.
- Below 900 px, navigation becomes a drawer and details becomes an overlay over
  the full-width data workspace. Details has explicit shown/hidden states; the
  choice is persisted and exposed to assistive technology. It never reserves an
  empty mobile column.
- Show overview metrics only on the Overview screen. Other screens use the
  available height for their primary table or editor.
- Render cluster identity, endpoint, readonly policy and effective write access
  as separate fields instead of one unstructured status sentence.
- Keep implementation forecasts and internal API notes out of the operator UI;
  architecture decisions belong in documentation.
- The top command bar is screen-specific. Cluster and group mutations live in
  that bar; a single icon refreshes only the current resource. Do not restore a
  global full-application Refresh or a navigation-only `Change cluster` action.
- Each table has exactly one pagination surface. Cursor-backed resources use
  the shared row count, page-size selector and previous/next arrows; never add
  a second Previous/Next pair to the screen action bar.
- Screen, cluster and filter transitions cancel outstanding fetches before
  starting replacements. Shell/bootstrap and broker detail requests also
  verify their request lifecycle before applying a response, so stale results
  cannot overwrite the current cluster, screen or broker subview.
- Messages rows show metadata and payload byte sizes. Selecting a row performs
  a separate bounded exact partition/offset read and opens its details. JSON
  details use safe DOM token rendering with separate colors for keys, strings,
  numbers, booleans and null; message content is never assigned as HTML.
- The Clusters command bar exposes `Select` only for an enabled, inactive
  selection. Selection requires confirmation and reloads only the caller's
  shell so Kafka, Schema Registry, ksqlDB and metadata watchers use that
  session's new cluster together.

Metadata and audit EventSource connections understand
`session_context_invalidated`. The metadata watcher maps its reason to an
operator-facing status and reloads the complete shell context; both streams are
closed first so the browser does not report an expected selection change as a
generic network failure.

- Navigation uses stable `#/screen` routes so reload and browser history retain
  the current screen without adding a frontend router dependency.
- Governance, platform and system resources load when their screen is opened;
  startup must not eagerly query every backend integration.
- Watcher scheduling, the session resource cache and bounded client diagnostics
  are specified in [performance.md](performance.md).

## Browser Smoke

Run the authenticated navigation/dialog smoke test against a built container:

```powershell
cd web
$env:KAFKAMENU_WEBUI_URL = "http://127.0.0.1:18080"
$env:KAFKAMENU_ROOT_PASSWORD = "<local root password>"
npm run smoke:webui
```

Run the focused visual-structure audit after changing shared layout, screens or
dialogs. It checks every navigation screen and the static/dynamic modal set for
duplicate IDs, nested forms, accessible names, viewport bounds, horizontal
overflow, clipped controls and shared header/action geometry:

```powershell
npm run smoke:ui-consistency
```

For a mobile pass, additionally set `KAFKAMENU_VIEWPORT_WIDTH=390` and
`KAFKAMENU_VIEWPORT_HEIGHT=844`. Reports and screenshots are written under
`web/test-results/webui-smoke` and are intentionally ignored by Git.

## UI Rules

- Keep the first screen an operational Kafka shell, not a landing page.
- Preserve the current Fyne-like structure: left navigation, top context/action
  area, dense data table, details pane and bottom status line.
- Split frontend files by logical responsibility; do not grow monolithic
  modules.
- All resource tables use shared client-side paging, filtering and sortable
  columns. High-cardinality APIs must move to server-side cursor pagination;
  add virtualization later only when measured page sizes require it.
- Watcher-backed screens must show stale-data and reconnect states.
- Dangerous actions stay visually distinct and use the shared confirmation
  dialog pattern. Confirmation is a UX guard only; server-side capability,
  readonly and audit checks remain mandatory.
- The shared API client sends `X-KafkaMenu-CSRF` for unsafe methods using the
  signed CSRF cookie issued by safe API responses.
- Saved secrets, message values and token values must never be rendered by
  shared shell/bootstrap code.
