// "Portals needing review" for one harvester page. Usage:
//   <section id="portal-review" data-source="arcgis"></section>
//   <script src="/static/portal-review.js"></script>
// The page can call window.loadPortalReview() to refresh the list after a harvest.
(() => {
  const section = document.getElementById("portal-review");
  const source = section.dataset.source;
  section.classList.add("portal-review");
  section.innerHTML = `
    <h2>Portals needing review</h2>
    <p class="portal-muted">These portals stopped responding, returned far fewer records than before, or are missing from the harvest list. Their missing records stay published until you decide.</p>
    <p id="portal-review-message" role="status" aria-live="polite">Loading portals…</p>
    <details id="portal-needs-review">
      <summary id="portal-needs-review-summary">Needs a decision</summary>
      <div id="portal-review-list"></div>
    </details>
    <details id="portal-waiting">
      <summary id="portal-waiting-summary">Not reached, no action needed yet</summary>
      <div id="portal-waiting-list"></div>
    </details>
    <details id="portal-decided">
      <summary id="portal-decided-summary">Decisions recorded</summary>
      <div id="portal-decided-list"></div>
    </details>
    <details>
      <summary>Mark another portal as moved or retired</summary>
      <p><label for="portal-picker">Portal</label> <select id="portal-picker"></select></p>
      <div id="portal-picked"></div>
    </details>`;

  document.getElementById("portal-picker").addEventListener("change", showPickedPortal);
  section.addEventListener("click", (event) => {
    const button = event.target.closest("button[data-choice]");
    if (!button) return;
    const index = Number(button.dataset.portal);
    if (button.dataset.choice === "undo") {
      undoPortalDecision(index);
    } else {
      decidePortal(index, button.dataset.choice);
    }
  });

  let reviewPortals = [];
  const decisionLabels = {
    temporary: "Remind me in 30 days",
    moved: "Moved",
    retired: "Retired",
    accept_drop: "Drop is correct",
  };

  async function loadPortalReview(message = "") {
    const status = document.getElementById("portal-review-message");
    try {
      const response = await fetch(`/portal-review/${source}`);
      const data = await response.json();
      if (!response.ok) {
        throw new Error(data.detail || "The portal list is unavailable.");
      }
      reviewPortals = data.portals;
      const review = reviewPortals.filter((portal) => portal.needs_review);
      const decided = reviewPortals.filter((portal) => portal.decision && !portal.needs_review);
      const waiting = reviewPortals.filter((portal) => portal.problem && !portal.needs_review && !portal.decision);

      status.dataset.state = "success";
      status.textContent = message || (review.length ? "" : "Nothing to review.");
      renderPortals("portal-review-list", review);
      renderPortals("portal-waiting-list", waiting);
      renderPortals("portal-decided-list", decided);
      document.getElementById("portal-needs-review-summary").textContent = `Needs a decision (${review.length})`;
      document.getElementById("portal-needs-review").hidden = !review.length;
      document.getElementById("portal-waiting-summary").textContent = `Not reached, no action needed yet (${waiting.length})`;
      document.getElementById("portal-decided-summary").textContent = `Decisions recorded (${decided.length})`;
      document.getElementById("portal-waiting").hidden = !waiting.length;
      document.getElementById("portal-decided").hidden = !decided.length;

      const picker = document.getElementById("portal-picker");
      picker.replaceChildren(new Option("Choose a portal", ""));
      reviewPortals.forEach((portal, index) => {
        picker.add(new Option(`${portalName(portal)} (${portal.code})`, index));
      });
      document.getElementById("portal-picked").replaceChildren();
    } catch (error) {
      status.dataset.state = "error";
      status.textContent = error.message;
    }
  }

  function portalName(portal) {
    return String(portal.title || portal.code).replace(/^Harvest record for /, "");
  }

  function renderPortals(containerId, portals) {
    const rows = portals.map((portal) => {
      const index = reviewPortals.indexOf(portal);
      const name = escapeHtml(portalName(portal));
      const link = /^https?:/i.test(portal.site_url)
        ? `<a href="${escapeHtml(portal.site_url)}" target="_blank" rel="noreferrer">${name}</a>`
        : name;
      const problem = portal.problem === "large drop"
        ? `Found ${portal.found} of ${portal.records} records`
        : portal.problem === "not listed"
          ? "Not in the harvest list"
        : portal.problem
          ? `Not reached ${portal.failures} time${portal.failures === 1 ? "" : "s"} in a row, since ${portal.failing_since}`
          : portal.untried
            ? "New address not tried yet"
            : "Working";
      const decision = portal.decision
        ? `<div>${decisionLabels[portal.decision]}, ${escapeHtml(portal.decided_on)}</div>`
        : "";
      const choices = ["temporary", "moved", "retired"];
      if (!portal.problem) choices.shift();
      // There is no harvest record to correct when the portal is not listed.
      if (portal.problem === "not listed") choices.splice(1, 1);
      if (portal.problem === "large drop") choices.unshift("accept_drop");
      const buttons = choices
        .filter((choice) => choice === "moved" || choice !== portal.decision || portal.needs_review)
        .map((choice) => `<button type="button" data-portal="${index}" data-choice="${choice}">${decisionLabels[choice]}</button>`);
      if (portal.decision) {
        buttons.push(`<button type="button" data-portal="${index}" data-choice="undo">Undo</button>`);
      }
      return `
        <tr>
          <td data-label="Portal">${link}<div class="portal-error">${escapeHtml(portal.code)}</div></td>
          <td data-label="Problem">${problem}${decision}<div class="portal-error">${escapeHtml(portal.error)}</div></td>
          <td data-label="Last worked" class="portal-date">${escapeHtml(portal.last_worked || "Never in the saved reports")}</td>
          <td data-label="Records">${portal.records}</td>
          <td data-label="Decision"><div class="portal-choices">${buttons.join("")}</div></td>
        </tr>`;
    }).join("");
    document.getElementById(containerId).innerHTML = rows
      ? `<table class="portal-table"><thead><tr><th>Portal</th><th>Problem</th><th>Last worked</th><th>Records</th><th>Decision</th></tr></thead><tbody>${rows}</tbody></table>`
      : "";
  }

  function showPickedPortal() {
    const index = document.getElementById("portal-picker").value;
    renderPortals("portal-picked", index === "" ? [] : [reviewPortals[Number(index)]]);
  }

  async function decidePortal(index, decision) {
    const portal = reviewPortals[index];
    const name = portalName(portal);
    let newUrl = "";
    if (decision === "moved") {
      newUrl = window.prompt(`New Endpoint URL for ${name}:`, portal.endpoint_url);
      if (!newUrl) return;
    } else if (decision === "retired") {
      if (!window.confirm(`Unpublish all ${portal.records} records from ${name} at the next harvest?`)) return;
    } else if (decision === "accept_drop") {
      const missing = portal.records - portal.found;
      if (!window.confirm(`Unpublish the ${missing} missing records from ${name} at the next harvest?`)) return;
    }
    await sendPortalRequest(
      "/portal-review/decisions",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          source: portal.source,
          code: portal.code,
          decision,
          new_endpoint_url: newUrl,
        }),
      },
      decision === "temporary"
        ? `${name}: hidden from review for 30 days. Its records stay published.`
        : `${name}: ${decisionLabels[decision]}. This applies at the next harvest.`
    );
  }

  async function undoPortalDecision(index) {
    const portal = reviewPortals[index];
    await sendPortalRequest(
      `/portal-review/decisions/${encodeURIComponent(portal.source)}/${encodeURIComponent(portal.code)}`,
      { method: "DELETE" },
      `${portalName(portal)}: decision removed.`
    );
  }

  async function sendPortalRequest(url, options, successMessage) {
    const status = document.getElementById("portal-review-message");
    try {
      const response = await fetch(url, options);
      const data = await response.json();
      if (!response.ok) {
        throw new Error(typeof data.detail === "string" ? data.detail : "The decision was not saved.");
      }
      await loadPortalReview(successMessage);
    } catch (error) {
      status.dataset.state = "error";
      status.textContent = error.message;
    }
  }

  function escapeHtml(value) {
    const entities = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
    return String(value ?? "").replace(/[&<>"']/g, (character) => entities[character]);
  }

  window.loadPortalReview = loadPortalReview;
  loadPortalReview();
})();
