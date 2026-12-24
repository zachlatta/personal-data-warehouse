// Naming and linking to a temporary approval token from anywhere in Review.
// Apart from approval_token_view.js so a mutation request does not wait for
// the approval token pages' code. No DOM here, so node --test covers it.

export const APPROVAL_TOKENS_PATH = "/approval-tokens";
const APPROVAL_TOKEN_ACTOR_PREFIX = "approval-token:";

function str(value) { return value === null || value === undefined ? "" : String(value); }

export function approvalTokenPath(id) { return APPROVAL_TOKENS_PATH + "/" + encodeURIComponent(str(id)); }
export function shortTokenId(id) { return str(id).slice(0, 8); }

// --- delegated approvals on a mutation request --------------------------------

function isApprovalTokenActor(approvedBy) { return str(approvedBy).startsWith(APPROVAL_TOKEN_ACTOR_PREFIX); }

// approvalTokenBadge is what marks a request a temporary token approved
// (approved_by "approval-token:<id>"), so a delegated approval never reads
// like Zach's own or a policy's. Null for every other approver.
export function approvalTokenBadge(request) {
  const approvedBy = str(request && request.approved_by).trim();
  if (!isApprovalTokenActor(approvedBy)) return null;
  const id = approvedBy.slice(APPROVAL_TOKEN_ACTOR_PREFIX.length).trim();
  if (!id) return null;
  return { id, shortId: shortTokenId(id), label: "Approved by temporary token " + shortTokenId(id), href: approvalTokenPath(id) };
}
