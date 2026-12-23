"""How each Compute page action's tool is titled and annotated."""

from __future__ import annotations

import mcp_types

from clio_relay.surface.a2ui import surfaces

TITLES = {
    surfaces.OPEN_ADD: "Open the add-site form",
    surfaces.ADD_SITE: "Add a site",
    surfaces.ADD_FROM_CATALOG: "Add a site from the catalog",
    surfaces.EDIT_SITE: "Edit a site",
    surfaces.SAVE_SITE: "Save a site",
    surfaces.CANCEL: "Cancel a form or a removal",
    surfaces.REMOVE_SITE: "Ask to remove a site",
    surfaces.CONFIRM_REMOVE: "Remove a site",
    surfaces.PROBE_SITE: "Probe a site",
    surfaces.SWITCH_ADAPTER: "Change a site's protocol",
    surfaces.SET_VALUE: "Change a site's protocol, security or spending, or a default",
    surfaces.CONNECT_SITE: "Sign in to a site",
    surfaces.SIGN_IN_ANSWER: "Answer a site's sign-in prompt",
    surfaces.OPEN_DIALOG: "Open the add-site or defaults dialog",
    surfaces.PICK: "Pick a site, a computer or a protocol in the add-site dialog",
    surfaces.TEST_ENDPOINT: "Test a site before adding it",
    surfaces.STOP_TEST: "Stop an in-progress site test",
    surfaces.SAVE_ENDPOINT: "Add a tested site",
    surfaces.BACK: "Go back from a test in the add-site dialog",
    surfaces.CLOSE_DIALOG: "Close a dialog",
    surfaces.UNDO: "Undo the last addition or removal",
    surfaces.VIEW_SITE: "View details for a site",
    surfaces.VIEW_SKILL: "View a site's skill document",
    surfaces.VIEW_GRAPH: "View a site's resource graph",
    surfaces.STEP_NEXT: "Advance to the next step in the add-site dialog",
    surfaces.TEST_ANSWER: "Submit an inline sign-in answer during site test",
    surfaces.TOGGLE_SECTION: "Show or hide a section of the Compute page",
}


# What each action does to the person's sites. Opening a form or a dialog, picking
# in it, going back, cancelling and asking to remove change only the page;
# probing and testing write relay's probe cache or an adapter's state; adding
# and signing in add; saving, switching, setting, undoing and confirming a
# removal replace or delete what was there.
PAGE_ONLY = mcp_types.ToolAnnotations(
    read_only_hint=True, destructive_hint=False, open_world_hint=False
)


ADDS = mcp_types.ToolAnnotations(
    read_only_hint=False, destructive_hint=False, open_world_hint=False
)


REPLACES = mcp_types.ToolAnnotations(
    read_only_hint=False, destructive_hint=True, open_world_hint=False
)


ANNOTATIONS = {
    surfaces.OPEN_ADD: PAGE_ONLY,
    surfaces.EDIT_SITE: PAGE_ONLY,
    surfaces.CANCEL: PAGE_ONLY,
    surfaces.REMOVE_SITE: PAGE_ONLY,
    surfaces.PROBE_SITE: ADDS,
    surfaces.ADD_SITE: ADDS,
    surfaces.ADD_FROM_CATALOG: ADDS,
    surfaces.CONNECT_SITE: ADDS,
    surfaces.SIGN_IN_ANSWER: ADDS,
    surfaces.SAVE_SITE: REPLACES,
    surfaces.SWITCH_ADAPTER: REPLACES,
    surfaces.SET_VALUE: REPLACES,
    surfaces.CONFIRM_REMOVE: REPLACES,
    surfaces.OPEN_DIALOG: PAGE_ONLY,
    surfaces.PICK: PAGE_ONLY,
    surfaces.BACK: PAGE_ONLY,
    surfaces.CLOSE_DIALOG: PAGE_ONLY,
    surfaces.TEST_ENDPOINT: ADDS,
    surfaces.STOP_TEST: PAGE_ONLY,
    surfaces.SAVE_ENDPOINT: ADDS,
    surfaces.UNDO: REPLACES,
    surfaces.VIEW_SITE: PAGE_ONLY,
    surfaces.VIEW_SKILL: PAGE_ONLY,
    surfaces.VIEW_GRAPH: PAGE_ONLY,
    surfaces.STEP_NEXT: PAGE_ONLY,
    surfaces.TEST_ANSWER: ADDS,
    surfaces.TOGGLE_SECTION: PAGE_ONLY,
}
