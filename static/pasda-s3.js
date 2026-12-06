/* Shared PASDA XML storage workflow, used on both PASDA dashboard pages. */
(() => {
  const panel = document.getElementById("pasda-s3-workflow");
  panel.innerHTML = `
    <style>
      #pasda-s3-workflow { max-width: 1000px; margin: 2em 0; padding: 1.2em; border: 1px solid #bbb; border-radius: 6px; }
      #pasda-s3-workflow p { line-height: 1.5; }
      #pasda-s3-workflow button { padding: .5em .8em; margin: .5em .4em .5em 0; }
      #pasda-s3-workflow input[type="text"] { width: min(90%, 430px); padding: .5em; }
      #pasda-s3-workflow table { border-collapse: collapse; margin: 1em 0; width: 100%; }
      #pasda-s3-workflow th, #pasda-s3-workflow td { padding: .6em; text-align: left; border-bottom: 1px solid #ddd; }
      #pasda-s3-log { background: #f6f6f6; padding: 1em; height: 240px; overflow: auto; white-space: pre-wrap; overflow-wrap: anywhere; }
      #pasda-s3-state { font-weight: bold; }
    </style>
    <h2>Sync metadata XMLs to S3</h2>
    <p>After the <a href="/static/pasda-metadata.html">XML harvest</a> finishes:
      compare with S3, preview the selected files, upload missing XMLs, then compare again to verify.
      Identical XMLs are skipped, even after a full download.</p>
    <p id="pasda-s3-destinations"></p>
    <label for="pasda-s3-profile">AWS profile on the computer running FastAPI</label><br>
    <input id="pasda-s3-profile" type="text" placeholder="Use the server’s configured or default profile" autocomplete="off">
    <p>The profile name is remembered in this browser. If the login expires, run
      <code id="pasda-s3-login">aws sso login --profile YOUR_PROFILE</code> in a terminal on that computer, then retry.</p>
    <p><label><input id="pasda-s3-replacements" type="checkbox"> Include replacements for changed XMLs</label><br>
      Leave unchecked to upload missing XMLs only. Review the comparison CSV before including replacements.</p>
    <div>
      <button type="button" data-s3-action="compare">1. Compare with S3</button>
      <button type="button" data-s3-action="preview">2. Preview uploads</button>
      <button type="button" data-s3-action="upload" id="pasda-s3-upload">3. Upload missing XMLs</button>
      <button type="button" id="pasda-s3-refresh">Refresh reports</button>
    </div>
    <p id="pasda-s3-state" role="status" aria-live="polite">Loading reports…</p>
    <div id="pasda-s3-reports"></div>
    <p>Reports reflect their last run. After uploading, compare again for a fresh inventory.
      Keep this page open while a step runs. If the connection closes, check the results and rerun; identical files will be skipped.</p>
    <pre id="pasda-s3-log" aria-label="S3 operation log"></pre>
  `;

  const profile = panel.querySelector("#pasda-s3-profile");
  const replacements = panel.querySelector("#pasda-s3-replacements");
  const state = panel.querySelector("#pasda-s3-state");
  const output = panel.querySelector("#pasda-s3-log");
  let busy = false;
  let summaries = {};
  try { profile.value = localStorage.getItem("pasda-s3-profile") || ""; } catch (_) { /* Storage may be disabled. */ }

  function updateControls() {
    const harvesting = document.getElementById("run-button")?.disabled || false;
    panel.querySelectorAll("[data-s3-action]").forEach(button => {
      button.disabled = busy || harvesting || (button.dataset.s3Action !== "compare" && !summaries.comparison?.exists);
    });
    panel.querySelector("#pasda-s3-refresh").disabled = busy;
    profile.disabled = busy;
    replacements.disabled = busy;
    panel.querySelector("#pasda-s3-upload").textContent = replacements.checked
      ? "3. Upload missing and replace changed XMLs" : "3. Upload missing XMLs";
    // Prevent starting a harvest while an S3 operation is using its files.
    const harvest = document.getElementById("run-button");
    if (harvest) {
      if (busy && !harvest.disabled) { harvest.dataset.s3Disabled = "true"; harvest.disabled = true; }
      else if (!busy && harvest.dataset.s3Disabled) { delete harvest.dataset.s3Disabled; harvest.disabled = false; }
    }
  }

  function updateLogin() {
    const name = profile.value.trim();
    const quoted = "'" + name.replaceAll("'", "'\\''") + "'";
    panel.querySelector("#pasda-s3-login").textContent = "aws sso login" + (name ? " --profile " + quoted : "");
  }
  profile.addEventListener("input", () => {
    try { localStorage.setItem("pasda-s3-profile", profile.value); } catch (_) { /* Optional preference. */ }
    updateLogin();
  });
  replacements.addEventListener("change", updateControls);

  async function refresh() {
    const response = await fetch("/jobs/pasda/s3/summary", {cache: "no-store"});
    if (!response.ok) throw new Error("Could not load S3 reports.");
    const data = await response.json();
    summaries = data.reports;
    if (!profile.value && data.profile) { profile.value = data.profile; }
    updateLogin();
    panel.querySelector("#pasda-s3-destinations").textContent = "Destination: " + data.destinations.map(d =>
      "s3://" + d.bucket + "/" + (d.prefix || "")).join(", ");
    const container = panel.querySelector("#pasda-s3-reports");
    container.replaceChildren();
    const table = document.createElement("table");
    table.innerHTML = "<thead><tr><th>Report</th><th>Results</th><th>Updated</th></tr></thead>";
    const body = document.createElement("tbody");
    for (const [name, label] of Object.entries({comparison: "S3 comparison", preview: "Upload preview", uploads: "Upload results"})) {
      const report = summaries[name];
      const row = document.createElement("tr");
      const title = document.createElement("td");
      if (report.exists) {
        const link = document.createElement("a");
        link.href = report.url; link.textContent = label + " CSV"; title.append(link);
      } else title.textContent = label;
      const counts = document.createElement("td");
      counts.textContent = report.exists ? Object.entries(report.counts).map(([k,v]) => `${k.replaceAll("_", " ")}: ${v}`).join(" · ") : "Not run yet";
      const date = document.createElement("td");
      date.textContent = report.exists ? new Date(report.updated_at).toLocaleString() : "—";
      row.append(title, counts, date); body.append(row);
    }
    table.append(body); container.append(table); updateControls();
  }

  function log(message) { output.textContent += message + "\n"; output.scrollTop = output.scrollHeight; }

  async function run(action) {
    if (busy) return;
    busy = true; updateControls(); output.textContent = "";
    state.textContent = "Running " + action + "…";
    let completed = false;
    try {
      const response = await fetch("/jobs/pasda/s3/run", {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({action, profile: profile.value.trim() || null,
          include_changed: action !== "compare" && replacements.checked})
      });
      if (!response.ok) {
        const error = await response.json();
        throw new Error(typeof error.detail === "string" ? error.detail : JSON.stringify(error.detail));
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      while (true) {
        const {value, done} = await reader.read();
        buffer += decoder.decode(value, {stream: !done});
        let boundary;
        while ((boundary = buffer.indexOf("\n\n")) !== -1) {
          const block = buffer.slice(0, boundary); buffer = buffer.slice(boundary + 2);
          if (!block.startsWith("data: ")) continue;
          const message = JSON.parse(block.slice(6));
          if (message.type === "log") log(message.message);
          if (message.type === "complete") {
            completed = true;
            state.textContent = message.success ? "Complete" : "Failed — check the log and results";
            if (message.success && action === "upload") state.textContent += ". Compare with S3 again to verify.";
          }
        }
        if (done) break;
      }
      if (!completed) throw new Error("Connection closed before completion. Check results before retrying.");
    } catch (error) { state.textContent = "Stopped"; log(error.message); }
    finally {
      busy = false; updateControls();
      try { await refresh(); } catch (error) { log(error.message); }
    }
  }

  panel.querySelectorAll("[data-s3-action]").forEach(button => button.addEventListener("click", () => run(button.dataset.s3Action)));
  panel.querySelector("#pasda-s3-refresh").addEventListener("click", () => refresh().catch(error => { state.textContent = error.message; }));
  const harvest = document.getElementById("run-button");
  if (harvest) new MutationObserver(updateControls).observe(harvest, {attributes: true, attributeFilter: ["disabled"]});
  updateLogin(); updateControls();
  refresh().then(() => { state.textContent = "Ready"; }).catch(error => { state.textContent = error.message; });
})();
