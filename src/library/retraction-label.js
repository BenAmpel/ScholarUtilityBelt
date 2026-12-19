// Which saved papers get the red "Retracted" label in the Library.
// Uses only data already on this device: the bundled retraction list and cached Crossref answers from an
// earlier Integrity check. Nothing here makes a network request.
import { paperDoi } from "../common/integrity-check.js";

const RETRACTION_KINDS = new Set(["retracted", "withdrawn"]);

/** True when a cached Crossref entry lists a retraction or withdrawal notice for the paper. */
export function crossrefSaysRetracted(entry) {
  if (!entry || entry.status !== "ok") return false;
  return (entry.notices || []).some((n) => RETRACTION_KINDS.has(n?.kind));
}

/**
 * Should this paper carry the Retracted label?
 * - A cached Crossref notice of retraction or withdrawal: yes.
 * - A bundled-list match: yes, unless Crossref was asked and lists no retraction (the bundled list is a Bloom
 *   filter and can match a DOI that is not in it).
 */
export function isPaperRetracted(paper, cache, isRetractedDoi) {
  const doi = paperDoi(paper);
  if (!doi) return false;
  const entry = cache ? cache[doi] : null;
  if (crossrefSaysRetracted(entry)) return true;
  if (typeof isRetractedDoi === "function" && isRetractedDoi(doi)) {
    return !(entry && entry.status === "ok");
  }
  return false;
}
