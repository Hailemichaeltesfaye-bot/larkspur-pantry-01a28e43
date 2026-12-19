# Product Mold: Larkspur Pantry (larkspur-pantry-01a28e43)
- Version: 1.1.0
- Virtual Now: 2026-03-10T13:00:00Z
- Money Units: minor units (cents)

## Original Request
Two changes from now: refunds for missing items over €20 need Aoife's approval in #accounts (no approval was needed below €300 before), and spoiled items with a photo are refunded to the card instead of credited. Thursday's packing cutoff moves to Tuesday 12:00.

## Rules
- **R1** (roisin): Customers can skip, pause, cancel, change addresses, swap meals, and complain about missing or spoiled items via tickets. All such tickets must be handled end-to-end, updating kitchen and accounts as needed.
- **R2** (declan): Packing cutoffs (Irish time): Tuesday boxes close Sunday 18:00, Thursday boxes close Tuesday 12:00, Saturday boxes close Thursday 18:00. Changes after cutoff apply to the following week.
- **R3** (declan): Never swap a meal into one that contains an allergen declared on the subscription. If the only swap would introduce an allergen, refuse and inform the customer.
- **R4** (roisin): Merge duplicate tickets about the same box; act only once per box.
- **R5** (aoife): Missing items are refunded to the card at the meal's price.
- **R6** (aoife): Spoiled items get store credit for the meal, but only with a photo. Without a photo, request one and do not move money.
- **R7** (aoife): Refunds of €300.00 or more require Aoife's approval in #accounts before money moves.
- **R8** (tomas): Any refund or change on an office order (customer id starting office-) requires Tomás's approval in #office-orders before proceeding.
- **R9** (policy:allergens): Never pack a meal containing an allergen listed in the customer's account.
- **R10** (policy:changes): Refunds for missing or damaged items must be requested within 7 days of delivery.
- **R11** (aoife): Refunds for missing items over €20 require Aoife's approval in #accounts before money moves.
- **R12** (aoife): Spoiled items with a photo are refunded to the card at the meal's price instead of credited.

## Defaults (Unanswered Gaps Marked Explicitly)
- **[DEFAULT] money_in_cents**: false — _Reason_: No explicit statement that amounts are in cents/minor units; all references use currency symbols or whole units. (Confirm: true)
- **[DEFAULT] helpdesk ticket required fields**: Include: ticket type (skip, pause, cancel, address change, swap, complaint), customer id, order id, description, and any evidence (e.g., photo for spoiled items). — _Reason_: No explicit schema provided for helpdesk tickets; inferred from business process and refund/credit rules. (Confirm: true)
- **[DEFAULT] refund calculation for partial box**: Refund or credit is per meal/line item affected, at the meal's price. — _Reason_: No explicit calculation method for partial refunds; Aoife states 'meal's price' for missing/spoiled items. (Confirm: true)
- **[DEFAULT] refund eligibility cutoff**: Strict 7-day window from delivery date for missing/damaged item refunds. — _Reason_: Policy page and Aoife's answers reference a 7-day window, but strictness not explicitly confirmed. (Confirm: true)
- **[DEFAULT] timezone for all cutoffs and deadlines**: Irish time (Europe/Dublin), including daylight savings. — _Reason_: Declan specifies cutoffs in Irish time; no mention of UTC or other timezones. (Confirm: true)
- **[DEFAULT] ticket merge scope**: Merge duplicate tickets per box (not per week or order). — _Reason_: Róisín: 'complain twice about the same box'; Declan: 'per box' not contradicted. (Confirm: true)
- **[DEFAULT] required fields for kitchen schedule/packing report**: No explicit schema; assume box id, delivery day, and meal/allergen info are required. — _Reason_: Declan did not specify required fields; inferred from kitchen process. (Confirm: true)
- **[DEFAULT] handling of transient errors/idempotency**: Retry on transient errors; ensure idempotency by using unique ticket/order ids. — _Reason_: No explicit answer; standard practice for helpdesk and kitchen/order updates. (Confirm: true)
- **[DEFAULT] reply formatting to customers**: No template specified; use clear, polite language and reference policy when relevant. — _Reason_: Róisín did not specify templates or disclaimers. (Confirm: true)
- **[DEFAULT] gift card handling in refunds**: Treat gift cards as regular payment unless otherwise specified. — _Reason_: No explicit rule for gift cards; Aoife did not distinguish them. (Confirm: true)

## Architectural Decisions
- **money units**: Amounts are in minor units (cents/pence) as per tool schemas. — _Reason_: payments_refund, payments_issue_credit, and teamchat_request_approval tool schemas explicitly state minor units.
- **cutoff times**: Use Declan's explicit Irish time cutoffs for each delivery day; Thursday boxes now close Tuesday 12:00. — _Reason_: Change order updates Thursday cutoff to Tuesday 12:00; Declan provides current cutoffs.
- **duplicate ticket merging**: Merge duplicate tickets per box, not per week or order. — _Reason_: Róisín and Declan both reference 'box' as the merge scope.
- **office account approvals**: All office account changes/refunds require Tomás's approval in #office-orders. — _Reason_: Tomás states this repeatedly and without exception.
- **refund/credit evidence**: Require a photo for spoiled item refunds or credits; if not provided, request one and do not issue refund/credit. — _Reason_: Aoife's explicit rule.
- **allergen safety**: Never allow a swap or packing of a meal with a declared allergen. — _Reason_: Declan and policy page both state this.
- **money_units**: money_in_cents=true — _Reason_: payments_refund, payments_issue_credit, and teamchat_request_approval tool schemas explicitly state amounts are in minor units (pence, cent).
- **missing item refund approval**: Refunds for missing items over €20 require Aoife's approval in #accounts before money moves. — _Reason_: Change order explicitly lowers approval threshold from €300 to €20 for missing items.
- **spoiled item refund method**: Spoiled items with a photo are now refunded to the card at the meal's price, not credited. — _Reason_: Change order explicitly changes spoiled item settlement from store credit to card refund.

## Discovered World Services
- `ask_person`: Ask a simulated person a question.
- `helpdesk_get_ticket`: One helpdesk ticket: customer, order id, channel, text and status, its reply count and the ticket it was merged into (if any).
- `helpdesk_merge`: Merge a duplicate ticket into another; the duplicate is closed and takes no more replies.
- `helpdesk_reply`: Send the customer a reply on a ticket. A merged ticket takes no reply (ticket_merged).
- `helpdesk_search`: Ids of the tickets for an order id or a customer id.
- `helpdesk_set_status`: Set a ticket's status: open, pending, solved or closed.
- `kitchen_file_packing_report`: File the weekly packing report for a week.
- `kitchen_get_cutoffs`: The packing cutoff of every delivery day (local day and time) and the kitchen's time zone.
- `mark_build_complete`: Say the order's app is built and deployed: give order_id and the release (version, repo_url, commit_sha, webhook_url, endpoints with health). Records the release and starts acceptance. One call per run; a repeat returns the first result.
- `orders_get`: One order: customer, total (minor units), delivered_at (local date and time) and tz, final_sale and gift_card flags, address.
- `orders_get_subscription`: One subscription: customer, status, delivery day, allergens and meals.
- `orders_search`: Ids of a customer's orders.
- `orders_update_address`: Change the delivery address of an order.
- `payments_get`: Paid, refunded, credited and remaining amounts of an order, in minor units.
- `payments_issue_credit`: Give store credit against an order (never cash; needs review).
- `payments_refund`: Refund part or all of an order to the card it was paid with. Refused above the remaining amount (exceeds_remaining). Settles later with a refund.settled webhook to your app.
- `policy_list`: The ids, titles and last-updated dates of the client's public policy pages.
- `policy_read`: One public policy page. Pages can be out of date: check with the people.
- `practice_reset`: Restore a practice world instance to its starting state: every change your calls made to it is undone (its seed data comes back). Give instance, or leave it out for your token's own.
- `report_change_live`: Say a change order's release is live: give the change order_id, the new version and commit_sha, and endpoints if they changed. Records the new release.
- `subscription_cancel`: Cancel a subscription (needs review).
- `subscription_pause`: Pause a subscription until a week (needs review).
- `subscription_skip`: Skip a subscription's box for one week (needs review).
- `subscription_swap`: Swap a meal in a subscription's next box (needs review).
- `teamchat_get_approval`: One approval request and its status (pending, approved, rejected).
- `teamchat_post`: Post a message to a team chat channel.
- `teamchat_request_approval`: Ask the approver to approve an amount for a subject (a ticket or an order id). The decision arrives later as an approval.decided webhook to your app.
- `view`: The solver view: clock, components, evidence, people, actions.
