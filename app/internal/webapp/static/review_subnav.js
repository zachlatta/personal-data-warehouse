// The Requests | Approval tokens bar inside Review; the tokens tab carries a
// count of requests waiting on Zach.
import { approvalTokens } from "./api.js";
import { h, link } from "./ui.js";
import { APPROVAL_TOKENS_PATH } from "./approval_token_link.js";

export function renderReviewSubnav(active) {
  const nav = h("nav", "review-subnav");
  const requests = link("/mutation-review", "Requests", active === "requests" ? "on" : "");
  const tokens = link(APPROVAL_TOKENS_PATH, "Approval tokens", active === "tokens" ? "on" : "");
  const badge = h("span", "count");
  badge.hidden = true;
  tokens.appendChild(badge);
  nav.appendChild(requests);
  nav.appendChild(tokens);
  Promise.all([import("./approval_token_view.js"), approvalTokens.list({ statuses: ["pending"], limit: 100 })]).then(([{ pendingCount }, list]) => {
    const n = pendingCount(list);
    badge.textContent = String(n);
    badge.hidden = n === 0;
  }).catch(() => { /* the badge is best-effort */ });
  return nav;
}
