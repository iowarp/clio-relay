# Relay's Compute page

This catalog holds the components relay's Compute page draws with. It has the
part of the Basic catalog it uses (`Text`, `Row`, `Column`, `Card`, `Tabs`,
`Divider`, `Button`, `Icon`, `TextField`, `CheckBox` and `ChoicePicker`, each
as CLIO draws it) and three of CLIO's own components:

- `clio.choice-table.v1`, the endpoint list. It lays the person's endpoints
  out like CLIO's Tools settings: column headers (Endpoint, Protocol, Security,
  Spending, Status), then one row per endpoint with its pickers, its status and
  a menu of Connect, Test, Edit and Remove. The headers show even with no rows.
  A row's `options` limits a column to the protocols that endpoint has, and
  `inherited` marks values that follow the defaults. The table's `defaults`
  row, below the endpoints, holds the values new endpoints start with; the
  person changes them in place.
- `clio.dialog.v1`, a dialog frame. Its trigger sits in the page and opens it.
  The Add endpoint dialog is wide, with three tabs (Catalog, Saved, Your own),
  a step rail (Site, Protocol, Test, Save), a status line for the test and a
  footer with Test, Cancel or Back, and Save endpoint. Save stays off until a
  test of the same choices passes. Edit and Sign in open in dialogs too.
- `clio.picker.v1`, a searchable list, a compact select, or a sortable table
  of items, each with a title, a subtitle and chips. The dialog picks a site, a
  protocol or a saved computer with it. The Saved tab uses the table: columns
  for user, address, protocol and key, a filter per column, and two groups,
  computers saved in CLIO and, closed until a search matches inside it, the
  hosts in `~/.ssh/config`. A client on an older catalog gets the list.

`TextField` is clio-workspace/v1's: it has no `validationRegexp`, and it can
be shaded with `enabled`, computed with the `includes` function. The spending
limit is active only once the person picks the option that asks above a limit.
The three CLIO components keep clio-workspace/v1's length limits, and the
table's `rows` may be a binding to a data-model array.

Spending decides when relay asks the person before it submits a job there:
every time, above a node-hour threshold, or never (Always allow). A client that
does not list this catalog gets the same page as Basic cards.

Relay's MCP server writes these surfaces itself. It sends the page when CLIO
reads `a2ui://clio-relay/compute`, and it redraws the page in the result of
each action. An action's result can carry a toast in `_meta` under
`io.iowarp/toast` (`message`, `tone` and an optional `undo` action), which the
client shows briefly with an Undo button. An agent does not author surfaces with
this catalog. To show a person their endpoints, run relay's `describe` tool or
point them to the Compute page.

The page speaks the language the host sends in a request's `_meta` under
`io.iowarp/locale` (English, Spanish, Japanese or Greek), and English otherwise.

Each control calls one of relay's app-only `compute_*` tools with a
single-use token the surface carries. Relay refuses a call without a fresh
token, so an agent cannot act on the page for the person. The page changes
the same site store as the `clio-relay site` commands.
