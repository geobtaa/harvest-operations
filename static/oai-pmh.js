/* Chooses a library on the OAI-PMH page and edits its settings. run-job.js runs the steps. */
(() => {
  const byId = (id) => document.getElementById(id);
  const jobSelect = byId("job-select");
  const setSelect = byId("set-select");
  const editor = byId("yaml-editor");
  const stageForms = [...document.querySelectorAll("[data-stage]")];
  let jobs = [];
  let loaded = null; // The settings in the editor: their library, text, and checksum.
  let running = false;

  const hasChanges = () => loaded !== null && editor.value !== loaded.content;
  const selectedJob = () => jobs.find((job) => job.id === jobSelect.value);

  async function request(address, options) {
    const response = await fetch(address, options);
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      const detail = typeof data.detail === "string" ? data.detail : "";
      throw new Error(detail || `The server answered with status ${response.status}.`);
    }
    return data;
  }

  function send(address, method, body) {
    return request(address, {
      method,
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(body),
    });
  }

  function show(element, message) {
    element.textContent = message;
    element.hidden = !message;
  }

  function setPill(pill, state, message) {
    pill.dataset.state = state;
    pill.textContent = message;
    pill.hidden = false;
  }

  function updateControls() {
    const ready = Boolean(selectedJob()) && !running;
    jobSelect.disabled = running || !jobs.length;
    setSelect.disabled = !ready;
    stageForms.forEach((form) => { form.querySelector("button").disabled = !ready; });
    byId("new-job").querySelector("button").disabled = running;
    editor.disabled = running || !loaded;
    byId("save-yaml").disabled = running || !hasChanges();
    byId("reload-yaml").disabled = running || !loaded;
  }

  function showEditorState() {
    if (hasChanges()) setPill(byId("editor-status"), "running", "Not saved yet");
    else setPill(byId("editor-status"), "idle", "No changes");
    updateControls();
  }

  function fillStageFields() {
    stageForms.forEach((form) => {
      form.elements.job_id.value = jobSelect.value;
      form.elements.set_spec.value = setSelect.value;
    });
  }

  function showJob() {
    const job = selectedJob();
    setSelect.replaceChildren(new Option(`All collections (${job ? job.set_count : 0})`, "__all__"));
    // Long names would make the open list wider than the page. Codes tell repeated names apart.
    const sets = job ? job.sets : [];
    const titles = sets.map((item) => item.set_title || item.set_spec);
    sets.forEach((item, index) => {
      const title = titles[index];
      const name = title.length > 75 ? `${title.slice(0, 74).trimEnd()}…` : title;
      const repeated = titles.filter((other) => other === title).length > 1;
      const option = new Option(repeated ? `${name} (${item.set_spec})` : name, item.set_spec);
      option.title = `${title} (${item.set_spec})`;
      setSelect.add(option);
    });
    let warning = "";
    if (job && job.error) warning = `These settings have a problem: ${job.error}`;
    else if (job && !job.set_count) warning = "No collections are chosen yet. Finish the steps in Library settings below first.";
    show(byId("job-warning"), warning);

    const facts = byId("job-facts");
    facts.replaceChildren();
    if (job) {
      Object.entries({
        "Server": job.base_url,
        "Record format": [job.metadata_prefix, job.companion_metadata_prefix].filter(Boolean).join(" and "),
        "Settings file": job.config_path,
      }).forEach(([name, value]) => {
        const term = document.createElement("dt");
        const detail = document.createElement("dd");
        term.textContent = name;
        detail.textContent = value || "Not set";
        facts.append(term, detail);
      });
    }
    facts.hidden = !job;
    byId("editor-help").textContent = job
      ? `These are the settings for ${jobName(job)}. Replace anything in <angle brackets>.`
      : "Choose a library at the top of the page first.";
    fillStageFields();
    updateControls();
  }

  // A new settings file has a placeholder for the library's name.
  const jobName = (job) => (job.label.startsWith("<") ? `${job.id} (not finished)` : job.label);

  function clearRuns() {
    stageForms.forEach((form) => {
      form.querySelector(".run-log").hidden = true;
      form.querySelector(".run-results").hidden = true;
      show(form.querySelector("[data-last-error]"), "");
      setPill(form.querySelector(".run-status"), "idle", "Not run yet");
    });
  }

  // Show when each step last ran. The step that just ran keeps its own message.
  async function loadStatus(justRan = null) {
    const jobId = jobSelect.value;
    if (!jobId) return;
    const data = await request(`/jobs/oai-pmh/status?job_id=${encodeURIComponent(jobId)}`);
    if (jobId !== jobSelect.value) return;
    const stages = (data.configuration_current && data.status && data.status.stages) || {};
    stageForms.filter((form) => form !== justRan).forEach((form) => {
      const last = stages[form.dataset.stage] || {};
      const date = new Date(last.completed_at || last.failed_at || last.started_at);
      const when = date.toLocaleDateString([], {year: "numeric", month: "short", day: "numeric"});
      const scope = last.set_spec && last.set_spec !== "__all__" ? ` (${last.set_spec} only)` : "";
      const pill = form.querySelector(".run-status");
      if (last.status === "completed") setPill(pill, "success", `Completed ${when}${scope}`);
      else if (last.status === "failed") setPill(pill, "error", `Failed ${when}${scope}`);
      else if (last.status === "running" && data.running) setPill(pill, "running", "Running in another window");
      else if (last.status === "running") setPill(pill, "error", `Stopped early ${when}${scope}`);
      else setPill(pill, "idle", data.configuration_current ? "Not run yet" : "Not run since the settings changed");
      show(form.querySelector("[data-last-error]"), last.status === "failed" ? last.error || "" : "");
    });
  }

  async function loadSettings() {
    const jobId = jobSelect.value;
    loaded = null;
    editor.value = "";
    show(byId("editor-error"), "");
    if (jobId) {
      const data = await request(`/jobs/oai-pmh/yaml?job_id=${encodeURIComponent(jobId)}`);
      if (jobId !== jobSelect.value) return;
      editor.value = data.content;
      // Read it back, because the browser may change the line endings.
      loaded = {jobId, content: editor.value, sha256: data.sha256};
    }
    showEditorState();
  }

  async function loadJobs(jobId) {
    jobs = (await request("/jobs/oai-pmh/jobs")).jobs;
    jobSelect.replaceChildren(new Option(jobs.length ? "Choose a library…" : "No libraries yet", ""));
    jobs.forEach((job) => jobSelect.add(new Option(jobName(job), job.id)));
    jobSelect.value = jobs.some((job) => job.id === jobId) ? jobId : "";
    showJob();
  }

  async function openJob() {
    // Keep the choice in the address, so reloading the page returns to it.
    history.replaceState(null, "", jobSelect.value ? `#${jobSelect.value}` : location.pathname);
    clearRuns();
    showJob();
    try {
      await Promise.all([loadSettings(), loadStatus()]);
    } catch (error) {
      show(byId("job-warning"), error.message);
    }
  }

  jobSelect.addEventListener("change", () => {
    if (hasChanges() && !confirm("Discard the changes you have not saved?")) {
      jobSelect.value = loaded.jobId;
      return;
    }
    openJob();
  });
  setSelect.addEventListener("change", fillStageFields);
  editor.addEventListener("input", showEditorState);

  byId("save-yaml").addEventListener("click", async () => {
    const content = editor.value;
    const {jobId, sha256} = loaded;
    show(byId("editor-error"), "");
    try {
      const data = await send("/jobs/oai-pmh/yaml", "PUT", {job_id: jobId, content, expected_sha256: sha256});
      loaded = {jobId, content, sha256: data.sha256};
      await loadJobs(jobId);
      clearRuns();
      await loadStatus();
      showEditorState();
      if (!hasChanges()) setPill(byId("editor-status"), "success", "Saved");
    } catch (error) {
      setPill(byId("editor-status"), "error", "Not saved");
      show(byId("editor-error"), error.message);
    }
  });

  byId("reload-yaml").addEventListener("click", async () => {
    if (hasChanges() && !confirm("Discard the changes you have not saved?")) return;
    try {
      await loadSettings();
    } catch (error) {
      show(byId("editor-error"), error.message);
    }
  });

  byId("new-job").addEventListener("submit", async (event) => {
    event.preventDefault();
    const pill = byId("new-job-status");
    if (hasChanges()) {
      setPill(pill, "error", "Save or discard your changes in step 2 first");
      return;
    }
    try {
      const data = await send("/jobs/oai-pmh/jobs", "POST", {job_id: byId("new-job-id").value});
      byId("new-job-id").value = "";
      await loadJobs(data.job.id);
      await openJob();
      setPill(pill, "success", `Created ${data.job.config_path}`);
    } catch (error) {
      setPill(pill, "error", error.message);
    }
  });

  // Runs use the saved settings, so ask for changes to be saved first.
  document.addEventListener("submit", (event) => {
    if (!event.target.matches("[data-stage]") || !hasChanges()) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    byId("settings").open = true;
    show(byId("editor-error"), "Save or discard your changes before running a step.");
    editor.focus();
  }, true);
  document.addEventListener("run-started", (event) => {
    running = true;
    show(event.target.querySelector("[data-last-error]"), "");
    updateControls();
  });
  document.addEventListener("run-finished", async (event) => {
    running = false;
    updateControls();
    await loadStatus(event.target).catch(() => {});
  });
  window.addEventListener("beforeunload", (event) => {
    if (hasChanges()) event.preventDefault();
  });

  document.querySelector('a[href="#settings"]').addEventListener("click", (event) => {
    event.preventDefault();
    byId("settings").open = true;
    byId("settings").scrollIntoView({behavior: "smooth"});
  });

  loadJobs(decodeURIComponent(location.hash.slice(1)))
    .then(() => { if (jobSelect.value) openJob(); })
    .catch((error) => show(byId("job-warning"), `Could not load the libraries: ${error.message}`));
})();
