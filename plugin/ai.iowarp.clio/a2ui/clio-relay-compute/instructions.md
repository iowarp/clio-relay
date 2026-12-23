# Relay's Compute page

This catalog holds the components relay's Compute page draws with. It has the
part of the Basic catalog it uses (`Text`, `Row`, `Column`, `Card`, `Tabs`,
`Divider`, `Button`, `Icon`, `TextField`, `CheckBox` and `ChoicePicker`, each
as CLIO draws it) and six of CLIO's own components:

- `clio.choice-table.v1`, a table of choices with column headers, inline
  pickers and row actions. The sites list itself is drawn with Basic
  components: one card per computer (merging entries that reach the same host
  across protocols), its name first as a heading, then its connection facts as
  quiet captions that explain themselves on hover (address, protocols,
  scheduler and "tested 1 hour ago", with the exact time in the tooltip; each
  tooltip is the Text's `accessibility.description`), then labelled Test,
  Edit and Details actions and a Remove icon with a tooltip. Removing a site
  opens a confirmation pop-up dialog rather than an inline row.
- `clio.dialog.v1`, a dialog frame. Used for Add site (4-step wizard: Computer,
  Connection protocol, Test, Save), Edit site (saved state only, real protocol
  switching), Remove confirmation (`alert: true`, destructive confirm), Site
  details, Site skill pop-up, Resource graph pop-up, and Sign in.
- `clio.picker.v1`, a searchable list, a compact select (with option subtexts
  and checkmarks), or a sortable table. Used for the collapsed Facility catalog
  on Add site step 1, the unified Allocation picker, and the "Found on this
  computer" section below the connected sites list: the computers in the
  person's SSH settings that are not sites yet, in a table sorted by clicking
  a column header, under one heading led by a chevron that shows or hides the
  whole section.
- `clio.step-list.v1`, ordered numbered steps for a live connection test, with
  inline host-key trust and authentication prompts (verbatim SSH prompt with
  answer box, or browser sign-in button) and an icon-only Stop button.
- `clio.markdown.v1`, read-only Markdown view for the Site skill pop-up.
- `clio.fact-groups.v1`, grouped plain-language facts (plain name first,
  technical term second, plain provenance sources, and "Not measured yet" gaps)
  for the Resource graph pop-up.

Relay's MCP server writes these surfaces itself when CLIO reads
`a2ui://clio-relay/compute`, and redraws them in the result of each action.
The page speaks the language the host sends in `_meta["io.iowarp/locale"]`
(English, Spanish, Japanese or Greek), and English otherwise.

Each control calls one of relay's app-only `compute_*` tools with a
single-use token the surface carries. Relay refuses a call without a fresh
token, so an agent cannot act on the page for the person. The page changes
the same site store as the `clio-relay site` commands.
