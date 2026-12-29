// "Portals needing review" for one harvester page. Usage:
//   <section id="portal-review" data-source="arcgis"></section>
//   <script src="/static/portal-review.js"></script>
// The page can call window.loadPortalReview() to refresh the list after a harvest.
(() => {
  const section = document.getElementById("portal-review");
  const source = section.dataset.source;
  const addressExamples = {
    arcgis: "https://example.opendata.arcgis.com/api/feed/dcat-us/1.1.json",
    socrata: "https://data.example.gov/data.json",
    ckan: "https://data.example.gov/api/3/action/package_list",
  };
  section.classList.add("portal-review");
  section.innerHTML = `
    <h2>Portals needing review</h2>
    <p class="portal-muted">These portals stopped responding, returned far fewer records than before, or are missing from the harvest list. Their missing records stay published until you decide.</p>
    <p id="portal-review-message" role="status" aria-live="polite">Loading portals…</p>
    <div id="portal-retired" class="portal-notice" hidden>
      <p id="portal-retired-summary"></p>
      <button type="button" id="portal-retired-upload">Build upload for retired portals</button>
    </div>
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
      <summary>Update the address of another portal, or retire it</summary>
      <p><label for="portal-picker">Portal</label> <select id="portal-picker"></select></p>
      <div id="portal-picked"></div>
    </details>
    <dialog id="portal-address" aria-labelledby="portal-address-title">
      <form method="dialog">
        <h3 id="portal-address-title">Update Endpoint URL</h3>
        <p>For a portal that has a new address on the same platform.</p>
        <p>Current: <span id="portal-address-current" class="portal-address-url"></span></p>
        <label for="portal-address-new">New Endpoint URL</label>
        <input id="portal-address-new" type="url" required autocomplete="off" aria-describedby="portal-address-help">
        <p id="portal-address-help" class="portal-muted">Enter the data feed, not the landing page. Example:<br><span class="portal-address-url">${addressExamples[source]}</span></p>
        <p id="portal-address-error" class="portal-address-error" role="alert"></p>
        <div class="portal-choices">
          <button type="submit">Save</button>
          <button type="button" id="portal-address-cancel">Cancel</button>
        </div>
      </form>
    </dialog>`;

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

  document.getElementById("portal-retired-upload").addEventListener("click", buildRetiredUpload);
  const addressDialog = document.getElementById("portal-address");
  document.getElementById("portal-address-cancel").addEventListener("click", () => addressDialog.close());
  addressDialog.querySelector("form").addEventListener("submit", (event) => {
    event.preventDefault();
    saveNewAddress();
  });

  let addressPortal = null;
  let reviewPortals = [];
  const decisionLabels = {
    temporary: "Remind me in 30 days",
    moved: "Update Endpoint URL",
    retired: "Retired",
    accept_drop: "Drop is correct",
  };
  const addressStatus = {
    waiting: "Waiting for a harvest.",
    failed: "The last harvest could not reach this address. Check it, or enter another.",
    ready: "Ready to upload. The primary upload CSV will update GBL Admin.",
    in_list: "Already in your harvest list. Choose Undo to clear this entry.",
    unused: "Not used, because the harvest list now has a different address. Choose Undo to clear this entry.",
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

      const retired = retiredWithRecords();
      document.getElementById("portal-retired").hidden = !retired.length;
      document.getElementById("portal-retired-summary").textContent =
        `Retired, but still published: ${retired.map((portal) => `${portalName(portal)} (${portal.records} records)`).join(", ")}.`;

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

  function retiredWithRecords() {
    return reviewPortals.filter((portal) => portal.decision === "retired" && portal.records);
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
          : portal.address_status === "waiting"
            ? "New address not tried yet"
            : portal.address_status === "failed"
              ? "New address not reached"
              : "Working";
      const label = portal.decision === "moved" ? "New Endpoint URL saved" : decisionLabels[portal.decision];
      const address = portal.address_status
        ? `<div class="portal-address-url">${escapeHtml(portal.new_endpoint_url)}</div><div><strong>${addressStatus[portal.address_status]}</strong></div>`
        : "";
      const decision = portal.decision
        ? `<div>${label}, ${escapeHtml(portal.decided_on)}</div>${address}`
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
    if (decision === "moved") {
      openAddressForm(portal);
      return;
    }
    if (decision === "retired") {
      const effect = portal.records
        ? `Its ${portal.records} records stay published until you build and upload the file for retired portals, or until the next harvest and upload.`
        : "It has no records to unpublish.";
      if (!window.confirm(`Retire ${name}? The harvester will skip it. ${effect}`)) return;
    } else if (decision === "accept_drop") {
      const missing = portal.records - portal.found;
      if (!window.confirm(`Unpublish the ${missing} missing records from ${name} at the next harvest?`)) return;
    }
    const messages = {
      temporary: "hidden from review for 30 days. Its records stay published.",
      retired: portal.records
        ? "retired. Build the upload for retired portals when you have finished deciding."
        : "retired. It has no records to unpublish.",
      accept_drop: "drop accepted. The missing records are unpublished at the next harvest.",
    };
    await sendPortalRequest(
      "/portal-review/decisions",
      decisionRequest(portal, decision),
      `${name}: ${messages[decision]}`
    );
  }

  function decisionRequest(portal, decision, newUrl = "") {
    return {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        source: portal.source,
        code: portal.code,
        decision,
        new_endpoint_url: newUrl,
      }),
    };
  }

  async function buildRetiredUpload(event) {
    const button = event.currentTarget;
    const portals = retiredWithRecords();
    const total = portals.reduce((sum, portal) => sum + portal.records, 0);
    if (!window.confirm(
      `Build an upload file that unpublishes ${total} records from ${portals.map(portalName).join(", ")}? ` +
      "This also removes them from the registry. Do not do this while a harvest is running."
    )) return;
    button.disabled = true;
    await sendPortalRequest(
      `/portal-review/${source}/retired-upload`,
      { method: "POST" },
      (result) => `Created ${result.upload_csv} with ${result.retired_count} records. Upload it to GBL Admin after this harvester's earlier upload files, then commit the registry.`
    );
    button.disabled = false;
  }

  function openAddressForm(portal) {
    addressPortal = portal;
    document.getElementById("portal-address-title").textContent = `Update Endpoint URL: ${portalName(portal)}`;
    document.getElementById("portal-address-current").textContent =
      portal.endpoint_url || "Not on this computer. Run Generate Workflow Inputs first.";
    document.getElementById("portal-address-new").value = "";
    document.getElementById("portal-address-error").textContent = "";
    addressDialog.showModal();
  }

  async function saveNewAddress() {
    const saved = await sendPortalRequest(
      "/portal-review/decisions",
      decisionRequest(addressPortal, "moved", document.getElementById("portal-address-new").value.trim()),
      `${portalName(addressPortal)}: new Endpoint URL saved in this project only. Run the harvest, then upload the primary CSV to update GBL Admin.`,
      document.getElementById("portal-address-error")
    );
    if (saved) addressDialog.close();
  }

  async function undoPortalDecision(index) {
    const portal = reviewPortals[index];
    await sendPortalRequest(
      `/portal-review/decisions/${encodeURIComponent(portal.source)}/${encodeURIComponent(portal.code)}`,
      { method: "DELETE" },
      `${portalName(portal)}: decision removed.`
    );
  }

  async function sendPortalRequest(
    url,
    options,
    successMessage,
    status = document.getElementById("portal-review-message")
  ) {
    try {
      const response = await fetch(url, options);
      const data = await response.json();
      if (!response.ok) {
        throw new Error(typeof data.detail === "string" ? data.detail : "The decision was not saved.");
      }
      await loadPortalReview(typeof successMessage === "function" ? successMessage(data) : successMessage);
      return true;
    } catch (error) {
      status.dataset.state = "error";
      status.textContent = error.message;
      return false;
    }
  }

  function escapeHtml(value) {
    const entities = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
    return String(value ?? "").replace(/[&<>"']/g, (character) => entities[character]);
  }

  window.loadPortalReview = loadPortalReview;
  loadPortalReview();
})();
